#include<rhendb/query_plan.h>

#include<rhendb/transaction.h>

#include<rhendb/mvcc_header.h>

#include<rhendb/fetched_table.h>

#include<rhendb/mvcc_hints_updater.h>

#include<tupleindexer/heap_page/heap_page.h>
#include<tupleindexer/heap_table/heap_table.h>

#include<rhendb/operator_error_codes.h>

typedef struct op_state op_state;
struct op_state
{
	// possibly index of the partition being scanned; starts at 0 and is incremented as each partition is exhausted
	// of the index in the o->desc->params.scan.partition_indices
	uint64_t partition_index_holder;

	// NULL => the current partition is not open yet; opening it creates this iterator (at the first heap page)
	// and (re)builds httd, mvcc_def and partition_tuple_def for partition_index
	heap_table_iterator* hti_p;

	// valid only while hti_p is non-NULL (i.e. for the current partition)
	heap_table_tuple_defs httd;
	tuple_def mvcc_def;
	const tuple_def* partition_tuple_def; // borrowed from ftabl for the current partition

	// NULL_PAGE => no heap page is held; a non-NULL ppage is always READ locked
	persistent_page ppage;

	// cursor within the currently held ppage; the page is done once tuple_index reaches tuple_count
	uint32_t tuple_index;
	uint32_t tuple_count;

	// params to update hints on the page
	tuple_indices_list update_hints_tuple_indices;
};

static int has_current_partition_index(operator* o)
{
	op_state* this_state = o->state;

	const fetched_table* ftabl = o->desc->params.scan.ftabl;

	if(o->desc->params.scan.partition_indices == NULL || o->desc->params.scan.partition_indices_count == 0)
		return this_state->partition_index_holder < ftabl->partitions_count;
	else
		return this_state->partition_index_holder < o->desc->params.scan.partition_indices_count;
}

static uint64_t get_current_partition_index(operator* o)
{
	op_state* this_state = o->state;

	if(o->desc->params.scan.partition_indices == NULL || o->desc->params.scan.partition_indices_count == 0)
		return this_state->partition_index_holder;
	else
		return o->desc->params.scan.partition_indices[this_state->partition_index_holder];
}

static void go_next_partition_index(operator* o)
{
	op_state* this_state = o->state;

	this_state->partition_index_holder++;
}

static void* build_output_tuple(operator* o, rage_engine* engine, tuple_pointer tptr, const void* heap_record)
{
	return project_to_scan_dml_output_tuple_def(o->self_query_plan->desc->curr_tx->rdb, o->desc->output_tuple_def, o->desc->params.scan.ftabl, get_current_partition_index(o), tptr, heap_record, o->desc->params.scan.output_flags);
}

static void* next_tuple(operator* o, int* error_code)
{
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	transaction* tx = o->self_query_plan->desc->curr_tx;
	rage_engine* engine = &(tx->rdb->persistent_acid_rage_engine);
	const fetched_table* ftabl = o->desc->params.scan.ftabl;

	while(1)
	{
		int abort_error = 0;

		// every partition scanned => done
		if(!has_current_partition_index(o))
		{
			o->destroy_state(o);
			return NULL;
		}

		// hti_p == NULL => open the current partition: (re)build its defs and create the iterator at its first page
		if(this_state->hti_p == NULL)
		{
			this_state->partition_tuple_def = &(ftabl->table_partition_tuple_defs[get_current_partition_index(o)]);
			initialize_tuple_def(&(this_state->mvcc_def), (data_type_info*)(this_state->partition_tuple_def->type_info->containees[0].al.type_info));
			init_heap_table_tuple_definitions(&(this_state->httd), &(engine->pam_p->pas), this_state->partition_tuple_def);

			this_state->hti_p = get_new_heap_table_iterator(ftabl->table_partitions_info[get_current_partition_index(o)].heap_root_page_id, 0, 0, &(this_state->httd), engine->pam_p, NULL, &abort_error);
			if(abort_error)
			{
				deinit_heap_table_tuple_definitions(&(this_state->httd));
				this_state->hti_p = NULL;
				o->destroy_state(o);
				(*error_code) = SCAN_READ_MINI_TX_ABORTED;
				return NULL;
			}
		}

		// ppage is NULL => lock the iterator's current heap page (the first page right after opening, or the one
		// the iterator was advanced to). A NULL page here means this partition is exhausted.
		if(is_persistent_page_NULL(&(this_state->ppage), engine->pam_p))
		{
			uint32_t unused_space = 0;
			int entry_needs_fixing = 0;
			this_state->ppage = lock_and_get_curr_heap_page_heap_table_iterator(this_state->hti_p, 0 /* READ_LOCK */, &unused_space, &entry_needs_fixing, NULL, &abort_error);
			if(abort_error)
			{
				o->destroy_state(o);
				(*error_code) = SCAN_READ_MINI_TX_ABORTED;
				return NULL;
			}

			// end of this partition: drop its iterator and defs, then advance to the next partition
			if(is_persistent_page_NULL(&(this_state->ppage), engine->pam_p))
			{
				delete_heap_table_iterator(this_state->hti_p, NULL, &abort_error);
				this_state->hti_p = NULL;
				deinit_heap_table_tuple_definitions(&(this_state->httd));
				go_next_partition_index(o);
				continue;
			}

			this_state->tuple_count = get_tuple_count_on_persistent_page(&(this_state->ppage), engine->pam_p->pas.page_size, &(this_state->partition_tuple_def->size_def));
			this_state->tuple_index = 0;
		}

		// scan the held page from tuple_index; return the next MVCC-visible tuple, leaving the page locked
		while(this_state->tuple_index < this_state->tuple_count)
		{
			const void* heap_record = get_nth_tuple_on_persistent_page(&(this_state->ppage), engine->pam_p->pas.page_size, &(this_state->partition_tuple_def->size_def), this_state->tuple_index);
			if(heap_record == NULL)
			{
				this_state->tuple_index++;
				continue;
			}

			// MVCC check, if not visible continue
			if(IS_MVCC_CHECKS_ENABLED(o->desc->params.scan.additional_flags))
			{
				const data_type_info* dti_temp;
				datum mvcc_hdr_datum;
				get_value_from_element_from_tuple(&mvcc_hdr_datum, &dti_temp, this_state->partition_tuple_def, STATIC_POSITION(0), heap_record);

				mvcc_header mvcchdr;
				read_mvcc_header(&mvcchdr, mvcc_hdr_datum.tuple_value, &(this_state->mvcc_def));

				int were_hints_updated = 0;
				int is_visible = is_tuple_visible_to_mvcc_snapshot(tx->snapshot, &mvcchdr, &(tx->rdb->tsg), &were_hints_updated);
				if(were_hints_updated) // if hint bits were updates push this tuple_index to the list
				{
					if(is_full_tuple_indices_list(&(this_state->update_hints_tuple_indices)))
						expand_tuple_indices_list(&(this_state->update_hints_tuple_indices));
					push_back_to_tuple_indices_list(&(this_state->update_hints_tuple_indices), &(this_state->tuple_index));
				}
				if(!is_visible)
				{
					this_state->tuple_index++;
					continue;
				}
			}

			tuple_pointer tptr = (tuple_pointer){.page_id = this_state->ppage.page_id, .tuple_index = this_state->tuple_index};
			void* output_tuple = build_output_tuple(o, engine, tptr, heap_record);
			this_state->tuple_index++;
			return output_tuple;
		}

		// page fully scanned: release its read lock (ppage back to NULL) and advance the iterator.
		// advancing past the last page lands the iterator at its end, so the lock_and_get above then returns
		// a NULL page and the partition is closed there; no end-of-scan flag is needed.
		uint64_t update_hints_page_id = this_state->ppage.page_id;
		release_lock_on_persistent_page(engine->pam_p, NULL, &(this_state->ppage), NONE_OPTION, &abort_error);
		if(abort_error)
		{
			o->destroy_state(o);
			(*error_code) = SCAN_READ_MINI_TX_ABORTED;
			return NULL;
		}
		this_state->ppage = get_NULL_persistent_page(engine->pam_p);

		// once the page lock is released, we can update hint bits on tuple_indices we collected so far
		if(!is_empty_tuple_indices_list(&(this_state->update_hints_tuple_indices)))
		{
			update_mvcc_hints_on_page(update_hints_page_id, &(this_state->update_hints_tuple_indices), this_state->partition_tuple_def, tx->rdb);
			remove_all_from_tuple_indices_list(&(this_state->update_hints_tuple_indices));
		}

		next_heap_table_iterator(this_state->hti_p, NULL, &abort_error);
		if(abort_error)
		{
			o->destroy_state(o);
			(*error_code) = SCAN_READ_MINI_TX_ABORTED;
			return NULL;
		}
	}
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		rage_engine* engine = &(o->self_query_plan->desc->curr_tx->rdb->persistent_acid_rage_engine);
		int abort_error = 0;

		if(!is_persistent_page_NULL(&(this_state->ppage), engine->pam_p))
			release_lock_on_persistent_page(engine->pam_p, NULL, &(this_state->ppage), NONE_OPTION, &abort_error);

		if(this_state->hti_p != NULL)
		{
			delete_heap_table_iterator(this_state->hti_p, NULL, &abort_error);
			deinit_heap_table_tuple_definitions(&(this_state->httd));
		}

		deinitialize_tuple_indices_list(&(this_state->update_hints_tuple_indices));

		free(this_state);
	}
	o->state = NULL;
}

void open_scan_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	rage_engine* engine = &(o->self_query_plan->desc->curr_tx->rdb->persistent_acid_rage_engine);

	this_state->partition_index_holder = 0; // scan partitions from the first in the desired list, incrementing as each is exhausted

	this_state->hti_p = NULL; // the current partition is opened lazily on the first next_tuple()

	this_state->partition_tuple_def = NULL;

	this_state->ppage = get_NULL_persistent_page(engine->pam_p); // no heap page held yet

	this_state->tuple_index = 0;
	this_state->tuple_count = 0;

	initialize_tuple_indices_list(&(this_state->update_hints_tuple_indices), 10);

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}