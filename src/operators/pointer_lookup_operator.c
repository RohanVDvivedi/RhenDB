#include<rhendb/query_plan.h>

#include<rhendb/transaction.h>

#include<rhendb/mvcc_header.h>

#include<rhendb/fetched_table.h>

#include<rhendb/mvcc_hints_updater.h>

#include<tupleindexer/heap_page/heap_page.h>
#include<tupleindexer/heap_table/heap_table.h>

#include<rhendb/operator_error_codes.h>

#include<cutlery/value_arraylist.h>

typedef struct pending_lookup pending_lookup;
struct pending_lookup
{
	uint64_t partition_id;

	tuple_pointer tptr;
};

// orders the pending_lookup-s by partition_id, then by page_id and then by tuple_index,
// this makes all the lookups to be performed on any given page contiguous in the to_be_looked_up buffer
static int compare_pending_lookups_by_partition_id_and_tuple_pointer(const void* pl1_vp, const void* pl2_vp)
{
	const pending_lookup* pl1 = pl1_vp;
	const pending_lookup* pl2 = pl2_vp;

	if(pl1->partition_id != pl2->partition_id)
		return compare_numbers(pl1->partition_id, pl2->partition_id);

	if(pl1->tptr.page_id != pl2->tptr.page_id)
		return compare_numbers(pl1->tptr.page_id, pl2->tptr.page_id);

	if(pl1->tptr.tuple_index != pl2->tptr.tuple_index)
		return compare_numbers(pl1->tptr.tuple_index, pl2->tptr.tuple_index);

	return 0;
}

data_definitions_value_arraylist(pending_lookups, pending_lookup)
declarations_value_arraylist(pending_lookups, pending_lookup, static inline)
#define EXPANSION_FACTOR 1.5
function_definitions_value_arraylist(pending_lookups, pending_lookup, static inline)

typedef struct op_state op_state;
struct op_state
{
	tuple_def mvcc_def;

	operator* input_operator;

	const tuple_def* input_tuple_def;

	// the buffer of the tuples that are yet to be looked up, it never grows beyond lookup_batch_size elements
	pending_lookups to_be_looked_up;

	// current heap_page to read tuples from, kept latched accross contiguous sorted lookups
	uint64_t curr_partition_index;
	persistent_page curr_page;

	// params to update hints on the page
	tuple_indices_list update_hints_tuple_indices;
};

static void* next_tuple(operator* o, int* error_code)
{
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	transaction* tx = o->self_query_plan->desc->curr_tx;
	rage_engine* engine = &(tx->rdb->persistent_acid_rage_engine);
	const fetched_table* ftabl = o->desc->params.pointer_lookup.ftabl;

	while(1)
	{
		// if the collection to be looked up is empty, then collect some pointers to be looked up
		if(is_empty_pending_lookups(&(this_state->to_be_looked_up)))
		{
			// reset the state
			{
				if(!is_persistent_page_NULL(&(this_state->curr_page), engine->pam_p))
				{
					int abort_error = 0;
					uint64_t update_hints_page_id = this_state->curr_page.page_id;
					release_lock_on_persistent_page(engine->pam_p, NULL, &(this_state->curr_page), NONE_OPTION, &abort_error);
					if(abort_error)
					{
						o->destroy_state(o);
						(*error_code) = SCAN_READ_MINI_TX_ABORTED;
						return NULL;
					}

					// once the page lock is released, we can update hint bits on tuple_indices we collected so far
					if(!is_empty_tuple_indices_list(&(this_state->update_hints_tuple_indices)))
					{
						update_mvcc_hints_on_page(update_hints_page_id, &(this_state->update_hints_tuple_indices), &(ftabl->table_partition_tuple_defs[this_state->curr_partition_index]), tx->rdb);
						remove_all_from_tuple_indices_list(&(this_state->update_hints_tuple_indices));
					}
				}

				this_state->curr_partition_index = 0;
			}

			// collect pending_lookups
			while(this_state->input_operator != NULL && get_element_count_pending_lookups(&(this_state->to_be_looked_up)) < o->desc->params.pointer_lookup.lookup_batch_size)
			{
				void* tuple = this_state->input_operator->next_tuple(this_state->input_operator, error_code);
				if(tuple == NULL)
				{
					if(*error_code)
					{
						o->destroy_state(o);
						return NULL;
					}
					this_state->input_operator->destroy_state(this_state->input_operator);
					this_state->input_operator = NULL;
					break;
				}

				// create pending lookup
				// fetch the partition_id and the tuple_pointer of the tuple that is to be looked up
				// if any of the pending_lookup attribute is missing, skip this tuple
				pending_lookup pl;
				{
					const data_type_info* dti_temp;

					datum partition_id_datum;
					if(!get_value_from_element_from_tuple(&partition_id_datum, &dti_temp, this_state->input_tuple_def, (*(o->desc->params.pointer_lookup.partition_id_from_source_positional_accessor)), tuple) || is_datum_NULL(&partition_id_datum))
					{
						free(tuple);
						continue;
					}

					datum tuple_pointer_datum;
					if(!get_value_from_element_from_tuple(&tuple_pointer_datum, &dti_temp, this_state->input_tuple_def, (*(o->desc->params.pointer_lookup.tuple_pointer_from_source_positional_accessor)), tuple) || is_datum_NULL(&tuple_pointer_datum))
					{
						free(tuple);
						continue;
					}

					pl = (pending_lookup){.partition_id = partition_id_datum.uint_value, .tptr = get_tuple_pointer(tuple_pointer_datum.tuple_value, &(engine->pam_p->pas))};
				}

				// insert pl into the to_be_looked_up, we sized it right so the push must succeed
				if(!push_back_to_pending_lookups(&(this_state->to_be_looked_up), &pl))
					exit(-1);

				free(tuple);
			}

			// if it is still empty, we are done here
			if(is_empty_pending_lookups(&(this_state->to_be_looked_up)))
			{
				o->destroy_state(o);
				return NULL;
			}

			// sort to_be_looked_up
			if(!merge_sort_pending_lookups(&(this_state->to_be_looked_up), 0, get_element_count_pending_lookups(&(this_state->to_be_looked_up)) - 1, &simple_comparator(compare_pending_lookups_by_partition_id_and_tuple_pointer), STD_C_mem_allocator))
				exit(-1);
		}

		// lookup tuples 1 by 1 from this_state->to_be_looked_up
		while(!is_empty_pending_lookups(&(this_state->to_be_looked_up)))
		{
			// pop 1 from the list
			pending_lookup pl = *get_front_of_pending_lookups(&(this_state->to_be_looked_up));
			pop_front_from_pending_lookups(&(this_state->to_be_looked_up));

			// increment the curr_partition_index, while we are not at the right one
			while(this_state->curr_partition_index < ftabl->partitions_count && ftabl->table_partitions_info[this_state->curr_partition_index].partition_id < pl.partition_id)
				this_state->curr_partition_index++;

			if(this_state->curr_partition_index == ftabl->partitions_count) // no-more partitions to look up to
			{
				remove_all_from_pending_lookups(&(this_state->to_be_looked_up));
				break;
			}

			// if there is no such partition as the pending_lookup we just popped, then skip this tuple
			if(ftabl->table_partitions_info[this_state->curr_partition_index].partition_id != pl.partition_id)
				continue;

			// if curr_page is not same relatch
			if(is_persistent_page_NULL(&(this_state->curr_page), engine->pam_p))
			{
				int abort_error = 0;

				this_state->curr_page = acquire_persistent_page_with_lock(engine->pam_p, NULL, pl.tptr.page_id, READ_LOCK, &abort_error);
				if(abort_error)
				{
					o->destroy_state(o);
					(*error_code) = SCAN_READ_MINI_TX_ABORTED;
					return NULL;
				}
			}
			else if(this_state->curr_page.page_id != pl.tptr.page_id)
			{
				int abort_error = 0;

				uint64_t update_hints_page_id = this_state->curr_page.page_id;
				release_lock_on_persistent_page(engine->pam_p, NULL, &(this_state->curr_page), NONE_OPTION, &abort_error);
				if(abort_error)
				{
					o->destroy_state(o);
					(*error_code) = SCAN_READ_MINI_TX_ABORTED;
					return NULL;
				}

				// once the page lock is released, we can update hint bits on tuple_indices we collected so far
				if(!is_empty_tuple_indices_list(&(this_state->update_hints_tuple_indices)))
				{
					update_mvcc_hints_on_page(update_hints_page_id, &(this_state->update_hints_tuple_indices), &(ftabl->table_partition_tuple_defs[this_state->curr_partition_index]), tx->rdb);
					remove_all_from_tuple_indices_list(&(this_state->update_hints_tuple_indices));
				}

				this_state->curr_page = acquire_persistent_page_with_lock(engine->pam_p, NULL, pl.tptr.page_id, READ_LOCK, &abort_error);
				if(abort_error)
				{
					o->destroy_state(o);
					(*error_code) = SCAN_READ_MINI_TX_ABORTED;
					return NULL;
				}
			}

			// get the partition tuple from the page
			// if the tuple for some reason does not exist skip it
			const void* heap_record = get_nth_tuple_on_persistent_page(&(this_state->curr_page), engine->pam_p->pas.page_size, &(ftabl->table_partition_tuple_defs[this_state->curr_partition_index].size_def), pl.tptr.tuple_index);
			if(heap_record == NULL)
				continue;

			// MVCC check, if not visible continue
			if(IS_MVCC_CHECKS_ENABLED(o->desc->params.pointer_lookup.additional_flags))
			{
				const data_type_info* dti_temp;
				datum mvcc_hdr_datum;
				get_value_from_element_from_tuple(&mvcc_hdr_datum, &dti_temp, &(ftabl->table_partition_tuple_defs[this_state->curr_partition_index]), STATIC_POSITION(0), heap_record);

				mvcc_header mvcchdr;
				read_mvcc_header(&mvcchdr, mvcc_hdr_datum.tuple_value, &(this_state->mvcc_def));

				int were_hints_updated = 0;
				int is_visible = is_tuple_visible_to_mvcc_snapshot(tx->snapshot, &mvcchdr, &(tx->rdb->tsg), &were_hints_updated);
				if(were_hints_updated) // if hint bits were updates push this tuple_index to the list
				{
					if(is_full_tuple_indices_list(&(this_state->update_hints_tuple_indices)))
						expand_tuple_indices_list(&(this_state->update_hints_tuple_indices));
					push_back_to_tuple_indices_list(&(this_state->update_hints_tuple_indices), &(pl.tptr.tuple_index));
				}
				if(!is_visible)
					continue;
			}

			// produce output tuple and return it
			return project_to_scan_dml_output_tuple_def(o->self_query_plan->desc->curr_tx->rdb, o->desc->output_tuple_def, ftabl, this_state->curr_partition_index, pl.tptr, heap_record, o->desc->params.pointer_lookup.output_flags);
		}

		// reset the state
		{
			if(!is_persistent_page_NULL(&(this_state->curr_page), engine->pam_p))
			{
				int abort_error = 0;
				uint64_t update_hints_page_id = this_state->curr_page.page_id;
				release_lock_on_persistent_page(engine->pam_p, NULL, &(this_state->curr_page), NONE_OPTION, &abort_error);
				if(abort_error)
				{
					o->destroy_state(o);
					(*error_code) = SCAN_READ_MINI_TX_ABORTED;
					return NULL;
				}

				// once the page lock is released, we can update hint bits on tuple_indices we collected so far
				if(!is_empty_tuple_indices_list(&(this_state->update_hints_tuple_indices)))
				{
					update_mvcc_hints_on_page(update_hints_page_id, &(this_state->update_hints_tuple_indices), &(ftabl->table_partition_tuple_defs[this_state->curr_partition_index]), tx->rdb);
					remove_all_from_tuple_indices_list(&(this_state->update_hints_tuple_indices));
				}
			}

			this_state->curr_partition_index = 0;
		}
	}

	return NULL;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		if(this_state->input_operator != NULL)
		{
			this_state->input_operator->destroy_state(this_state->input_operator);
			this_state->input_operator = NULL;
		}

		rage_engine* engine = &(o->self_query_plan->desc->curr_tx->rdb->persistent_acid_rage_engine);
		int abort_error = 0;

		deinitialize_pending_lookups(&(this_state->to_be_looked_up));

		if(!is_persistent_page_NULL(&(this_state->curr_page), engine->pam_p))
			release_lock_on_persistent_page(engine->pam_p, NULL, &(this_state->curr_page), NONE_OPTION, &abort_error);

		deinitialize_tuple_indices_list(&(this_state->update_hints_tuple_indices));

		free(this_state);
	}
	o->state = NULL;
}

void open_pointer_lookup_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	rage_engine* engine = &(o->self_query_plan->desc->curr_tx->rdb->persistent_acid_rage_engine);

	initialize_tuple_def(&(this_state->mvcc_def), o->self_query_plan->desc->curr_tx->rdb->mvcc_hdr_type_info);

	this_state->input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.pointer_lookup.input_operator_index);

	this_state->input_tuple_def = this_state->input_operator->desc->output_tuple_def;

	if(!initialize_pending_lookups(&(this_state->to_be_looked_up), o->desc->params.pointer_lookup.lookup_batch_size))
		exit(-1);

	this_state->curr_partition_index = 0;
	this_state->curr_page = get_NULL_persistent_page(engine->pam_p); // no heap page held yet

	initialize_tuple_indices_list(&(this_state->update_hints_tuple_indices), 10);

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}