#include<rhendb/query_plan.h>

#include<rhendb/transaction.h>

#include<rhendb/mvcc_header.h>

#include<rhendb/fetched_table.h>
#include<rhendb/fetched_index.h>

#include<rhendb/function_compare.h>

#include<tupleindexer/bplus_tree/bplus_tree.h>

#include<rhendb/operator_error_codes.h>

typedef struct op_state op_state;
struct op_state
{
	// possibly index of the partition being scanned; starts at 0 and is incremented as each partition is exhausted
	// of the index in the o->desc->params.btree_index_scan.partition_indices
	uint64_t partition_index_holder;

	unsigned int is_forward_running_iterator;

	// NULL => the current partition is not open yet; opening it creates this iterator
	bplus_tree_iterator* bpi_p;

	// materialized last_until_key
	datum* last_until_keys;
	const data_type_info** key_dtis;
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

	while(1)
	{
		int abort_error = 0;

		// every partition scanned => done
		if(!has_current_partition_index(o))
		{
			o->destroy_state(o);
			return NULL;
		}

		// bpi_p == NULL => open the current partition's index
		if(this_state->bpi_p == NULL)
		{
			this_state->bpi_p = find_in_bplus_tree(findx->index_fragments[get_current_partition_index(o)].root_page_id, o->desc->params.btree_index_scan.conditions.start_from_key, o->desc->params.btree_index_scan.conditions.concerned_key_element_count, o->desc->params.btree_index_scan.conditions.start_fpos, 0 /* not stacked */, READ_LOCK, &(findx->bpttd), engine->pam_p, NULL, NULL, &abort_error);
			if(abort_error)
			{
				this_state->bpi_p = NULL;
				o->destroy_state(o);
				(*error_code) = SCAN_READ_MINI_TX_ABORTED;
				return NULL;
			}
		}

		// ppage is NULL => lock the iterator's current heap page (the first page right after opening, or the one
		if(is_empty_bplus_tree(this_state->bpi_p))
		{
			delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
			this_state->bpi_p = NULL;
			go_next_partition_index(o);
			continue;
		}

		// get the current index record
		const void* curr_index_record = get_tuple_bplus_tree_iterator(this_state->bpi_p);

		// if there is no next tuple go to next partition
		if(curr_index_record == NULL)
		{
			delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
			this_state->bpi_p = NULL;
			go_next_partition_index(o);
			continue;
		}

		// if the current tuple violates the last_until_key
		if(o->desc->params.btree_index_scan.conditions.last_fpos != MIN && o->desc->params.btree_index_scan.conditions.last_fpos != MAX)
		{
			int compare_with_last_until_key = compare_tuple_with_datum_rhendb(curr_index_record, o->desc->params.btree_index_scan.findx->bpttd.record_def, o->desc->params.btree_index_scan.findx->bpttd.key_element_ids, this_state->last_until_keys, this_state->key_dtis, findx->bpttd.key_compare_direction, o->desc->params.btree_index_scan.conditions.concerned_key_element_count, tx);

			if(o->desc->params.btree_index_scan.conditions.last_fpos == GREATER_THAN_EQUALS && compare_with_last_until_key < 0)
			{
				delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
				this_state->bpi_p = NULL;
				go_next_partition_index(o);
				continue;
			}
			else if(o->desc->params.btree_index_scan.conditions.last_fpos == GREATER_THAN && compare_with_last_until_key <= 0)
			{
				delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
				this_state->bpi_p = NULL;
				go_next_partition_index(o);
				continue;
			}
			else if(o->desc->params.btree_index_scan.conditions.last_fpos == LESSER_THAN_EQUALS && compare_with_last_until_key > 0)
			{
				delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
				this_state->bpi_p = NULL;
				go_next_partition_index(o);
				continue;
			}
			else if(o->desc->params.btree_index_scan.conditions.last_fpos == LESSER_THAN && compare_with_last_until_key >= 0)
			{
				delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
				this_state->bpi_p = NULL;
				go_next_partition_index(o);
				continue;
			}
		}

		// this tuple is right to be output-ed, so build it
		void* output_tuple = build_output_tuple(o, engine, curr_index_record);

		// pick the right direction and go next
		int went_next = this_state->is_forward_running_iterator ? next_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error) : prev_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
		if(abort_error)
		{
			free(output_tuple);
			o->destroy_state(o);
			(*error_code) = SCAN_READ_MINI_TX_ABORTED;
			return NULL;
		}

		// if we could not go next on this iterator, then go to next partition
		if(!went_next)
		{
			delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
			this_state->bpi_p = NULL;
			go_next_partition_index(o);
			// we still have to produce the output_tuple, so we can not continue here
		}

		return output_tuple;
	}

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

		if(this_state->last_until_keys != NULL)
			free(this_state->last_until_keys);

		if(this_state->key_dtis != NULL)
			free(this_state->key_dtis);

		free(this_state);
	}
	o->state = NULL;
}

void open_btree_index_scan_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->partition_index_holder = 0; // scan partitions from the first in the desired list, incrementing as each is exhausted

	this_state->is_forward_running_iterator = (o->desc->params.btree_index_scan.conditions.start_fpos == MIN) || (o->desc->params.btree_index_scan.conditions.start_fpos == GREATER_THAN) || (o->desc->params.btree_index_scan.conditions.start_fpos == GREATER_THAN_EQUALS);

	this_state->bpi_p = NULL; // the current partition is opened lazily on the first next_tuple()

	this_state->last_until_keys = NULL;
	this_state->key_dtis = NULL;
	if(o->desc->params.btree_index_scan.conditions.last_fpos != MIN && o->desc->params.btree_index_scan.conditions.last_fpos != MAX)
	{
		this_state->last_until_keys = malloc(sizeof(datum) * o->desc->params.btree_index_scan.conditions.concerned_key_element_count);
		this_state->key_dtis = malloc(sizeof(data_type_info*) * o->desc->params.btree_index_scan.conditions.concerned_key_element_count);
		for(uint32_t j = 0; j < o->desc->params.btree_index_scan.conditions.concerned_key_element_count; j++)
		{
			if(!get_value_from_element_from_tuple(&(this_state->last_until_keys[j]), &(this_state->key_dtis[j]), o->desc->params.btree_index_scan.findx->bpttd.key_def, STATIC_POSITION(j), o->desc->params.btree_index_scan.conditions.last_until_key))
				this_state->last_until_keys[j] = (*NULL_DATUM);
		}
	}

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}