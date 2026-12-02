#include<rhendb/query_plan.h>

#include<rhendb/transaction.h>

#include<rhendb/mvcc_header.h>

#include<rhendb/fetched_table.h>
#include<rhendb/fetched_index.h>

#include<tupleindexer/heap_page/heap_page.h>
#include<tupleindexer/heap_table/heap_table.h>

#include<rhendb/operator_error_codes.h>

typedef struct op_state op_state;
struct op_state
{
	// possibly index of the partition being scanned; starts at 0 and is incremented as each partition is exhausted
	// of the index in the o->desc->params.btree_index_scan.partition_indices
	uint64_t partition_index_holder;

	// NULL => the current partition is not open yet; opening it creates this iterator
	bplus_tree_iterator* bpi_p;

	// materialized last_until_key
	datum* last_until_keys;
};

static int has_current_partition_index(operator* o)
{
	op_state* this_state = o->state;

	const fetched_index* findx = o->desc->params.btree_index_scan.findx;

	if(o->desc->params.btree_index_scan.partition_indices == NULL || o->desc->params.btree_index_scan.partition_indices_count == 0)
		return this_state->partition_index_holder < findx->index_fragments_count;
	else
		return this_state->partition_index_holder < o->desc->params.btree_index_scan.partition_indices_count;
}

static uint64_t get_current_partition_index(operator* o)
{
	op_state* this_state = o->state;

	if(o->desc->params.btree_index_scan.partition_indices == NULL || o->desc->params.btree_index_scan.partition_indices_count == 0)
		return this_state->partition_index_holder;
	else
		return o->desc->params.btree_index_scan.partition_indices[this_state->partition_index_holder];
}

static void go_next_partition_index(operator* o)
{
	op_state* this_state = o->state;

	this_state->partition_index_holder++;
}

static void* build_output_tuple(operator* o, rage_engine* engine, const void* index_record)
{
	return project_to_index_scan_output_tuple_def(o->self_query_plan->desc->curr_tx->rdb, o->desc->output_tuple_def, o->desc->params.btree_index_scan.findx, get_current_partition_index(o), index_record, o->desc->params.btree_index_scan.output_flags);
}

static void* next_tuple(operator* o, int* error_code)
{
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	transaction* tx = o->self_query_plan->desc->curr_tx;
	rage_engine* engine = &(tx->rdb->persistent_acid_rage_engine);
	const fetched_index* findx = o->desc->params.btree_index_scan.findx;

	/*while(1)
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
			this_state->ppage = lock_and_get_curr_heap_page_heap_table_iterator(this_state->hti_p, 0  READ_LOCK, &unused_space, &entry_needs_fixing, NULL, &abort_error);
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
			if(IS_MVCC_CHECKS_ENABLED(o->desc->params.btree_index_scan.additional_flags))
			{
				const data_type_info* dti_temp;
				datum mvcc_hdr_datum;
				get_value_from_element_from_tuple(&mvcc_hdr_datum, &dti_temp, this_state->partition_tuple_def, STATIC_POSITION(0), heap_record);

				mvcc_header mvcchdr;
				read_mvcc_header(&mvcchdr, mvcc_hdr_datum.tuple_value, &(this_state->mvcc_def));

				int were_hints_updated = 0;
				if(!is_tuple_visible_to_mvcc_snapshot(tx->snapshot, &mvcchdr, &(tx->rdb->tsg), &were_hints_updated))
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
		release_lock_on_persistent_page(engine->pam_p, NULL, &(this_state->ppage), NONE_OPTION, &abort_error);
		if(abort_error)
		{
			o->destroy_state(o);
			(*error_code) = SCAN_READ_MINI_TX_ABORTED;
			return NULL;
		}
		this_state->ppage = get_NULL_persistent_page(engine->pam_p);

		next_heap_table_iterator(this_state->hti_p, NULL, &abort_error);
		if(abort_error)
		{
			o->destroy_state(o);
			(*error_code) = SCAN_READ_MINI_TX_ABORTED;
			return NULL;
		}
	}*/

	return NULL;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		int abort_error = 0;
		if(this_state->bpi_p != NULL)
			delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);

		free(this_state->last_until_keys);

		free(this_state);
	}
	o->state = NULL;
}

void open_btree_index_scan_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->partition_index_holder = 0; // scan partitions from the first in the desired list, incrementing as each is exhausted

	this_state->bpi_p = NULL; // the current partition is opened lazily on the first next_tuple()

	this_state->last_until_keys = malloc(sizeof(datum) * o->desc->params.btree_index_scan.conditions.concerned_key_element_count);
	for(uint32_t j = 0; j < o->desc->params.btree_index_scan.conditions.concerned_key_element_count; j++)
	{
		const data_type_info* dti_temp;
		if(!get_value_from_element_from_tuple(&(this_state->last_until_keys[j]), &dti_temp, o->desc->params.btree_index_scan.findx->bpttd.key_def, STATIC_POSITION(j), o->desc->params.btree_index_scan.conditions.last_until_key))
			this_state->last_until_keys[j] = (*NULL_DATUM);
	}

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}