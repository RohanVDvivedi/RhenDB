#include<rhendb/query_plan.h>

#include<rhendb/transaction.h>
#include<rhendb/util_materialization.h>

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

	unsigned int is_forward_running_iterator:1;

	// this is the lookup key and the key_element_count to use for the lookup
	void* lookup_key;
	uint32_t lookup_key_element_count;
	find_position lookup_key_fpos;

	// NULL => the current partition is not open yet; opening it creates this iterator
	bplus_tree_iterator* bpi_p;

	// materialized start_from_key
	datum* start_from_keys;
	const data_type_info** start_from_key_dtis;

	// materialized last_until_key
	datum* last_until_keys;
	const data_type_info** last_until_key_dtis;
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

static void* build_output_tuple(operator* o, const void* index_record)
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
			this_state->bpi_p = find_in_bplus_tree(findx->index_fragments[get_current_partition_index(o)].root_page_id, this_state->lookup_key, this_state->lookup_key_element_count, this_state->lookup_key_fpos, 0 /* not stacked */, READ_LOCK, &(findx->bpttd), engine->pam_p, NULL, NULL, &abort_error);
			if(abort_error)
			{
				this_state->bpi_p = NULL;
				o->destroy_state(o);
				(*error_code) = SCAN_READ_MINI_TX_ABORTED;
				return NULL;
			}

			// if the tree is empty skip it
			if(is_empty_bplus_tree(this_state->bpi_p))
			{
				delete_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
				this_state->bpi_p = NULL;
				go_next_partition_index(o);
				continue;
			}

			// skip the first few false positives
			if(o->desc->params.btree_index_scan.conditions.start_fpos != MIN && o->desc->params.btree_index_scan.conditions.start_fpos != MAX)
			{
				while(1)
				{
					// get the current index record, if there is no such record break out of this loop
					const void* curr_index_record = get_tuple_bplus_tree_iterator(this_state->bpi_p);
					if(curr_index_record == NULL)
						break;

					// compare index_record with the start_from_key, skip if the match fails
					{
						int compare_with_start_from_key = compare_tuple_with_datum_rhendb(curr_index_record, findx->bpttd.record_def, findx->bpttd.key_element_ids, this_state->start_from_keys, this_state->start_from_key_dtis, findx->bpttd.key_compare_direction, o->desc->params.btree_index_scan.conditions.start_from_key_element_count, tx);

						// if it satisfied skip out
						if(o->desc->params.btree_index_scan.conditions.start_fpos == GREATER_THAN_EQUALS && compare_with_start_from_key >= 0)
						{
							break;
						}
						else if(o->desc->params.btree_index_scan.conditions.start_fpos == GREATER_THAN && compare_with_start_from_key > 0)
						{
							break;
						}
						else if(o->desc->params.btree_index_scan.conditions.start_fpos == LESSER_THAN_EQUALS && compare_with_start_from_key <= 0)
						{
							break;
						}
						else if(o->desc->params.btree_index_scan.conditions.start_fpos == LESSER_THAN && compare_with_start_from_key < 0)
						{
							break;
						}
					}

					// pick the right direction and go next
					int went_next = this_state->is_forward_running_iterator ? next_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error) : prev_bplus_tree_iterator(this_state->bpi_p, NULL, &abort_error);
					if(abort_error)
					{
						o->destroy_state(o);
						(*error_code) = SCAN_READ_MINI_TX_ABORTED;
						return NULL;
					}

					// if we could not go next on this iterator, then break out of this loop
					if(!went_next)
						break;
				}
			}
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

		// if the current tuple violates the last_until_key, we go to next partition
		if(o->desc->params.btree_index_scan.conditions.last_fpos != MIN && o->desc->params.btree_index_scan.conditions.last_fpos != MAX)
		{
			int compare_with_last_until_key = compare_tuple_with_datum_rhendb(curr_index_record, findx->bpttd.record_def, findx->bpttd.key_element_ids, this_state->last_until_keys, this_state->last_until_key_dtis, findx->bpttd.key_compare_direction, o->desc->params.btree_index_scan.conditions.last_until_key_element_count, tx);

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
		void* output_tuple = build_output_tuple(o, curr_index_record);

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

		if(this_state->lookup_key != NULL)
			free(this_state->lookup_key);

		if(this_state->start_from_keys != NULL)
			free(this_state->start_from_keys);

		if(this_state->start_from_key_dtis != NULL)
			free(this_state->start_from_key_dtis);

		if(this_state->last_until_keys != NULL)
			free(this_state->last_until_keys);

		if(this_state->last_until_key_dtis != NULL)
			free(this_state->last_until_key_dtis);

		free(this_state);
	}
	o->state = NULL;
}

static void* make_lookup_key(const fetched_index* findx, const void* src_tuple, const tuple_def* src_def, const positional_accessor* src_key_pos, uint32_t src_key_element_count, uint32_t* lookup_key_element_count, int* is_lookup_key_prefixed, transaction* tx)
{
	// assumed to be exact
	(*is_lookup_key_prefixed) = 0;
	(*lookup_key_element_count) = src_key_element_count;

	rage_engine* engine = &(tx->rdb->persistent_acid_rage_engine);

	tuple_def* key_def = (findx->index_info.access_method == RHENDB_BTREE) ? findx->bpttd.key_def : findx->httd.key_def;

	void* key_tuple = malloc(get_maximum_tuple_size(key_def));

	init_tuple(key_def, key_tuple);

	for(uint32_t i = 0; i < src_key_element_count; i++)
	{
		const data_type_info* src_dti;
		datum src;
		if(!get_value_from_element_from_tuple(&src, &src_dti, src_def, src_key_pos[i], src_tuple) || is_datum_NULL(&src))
			continue;

		if(is_primitive_numeral_type_info(src_dti))
		{
			if(!set_element_in_tuple_from_tuple(key_def, STATIC_POSITION(i), key_tuple, src_def, src_key_pos[i], src_tuple, UINT32_MAX))
				exit(-1); // this is not possible
		}
		else if(is_text_type_info(src_dti) || is_blob_type_info(src_dti))
		{
			if(!set_element_in_tuple(key_def, STATIC_POSITION(i), key_tuple, EMPTY_DATUM, UINT32_MAX))
			{
				(*is_lookup_key_prefixed) = 1;
				(*lookup_key_element_count) = (i);
				break;
			}
			uint32_t limit_bytes = get_max_size_increment_allowed_for_element_in_tuple(key_def, STATIC_POSITION(i), key_tuple);

			uint32_t length = 0, capacity = 0; int materialization_error = 0;
			char* bytes = materialize_tbj(src, src_dti, tx, &length, &capacity, limit_bytes + 1, &materialization_error);
			if(materialization_error)
				exit(-1); // this is not possible

			if(!set_element_in_tuple(key_def, STATIC_POSITION(i), key_tuple, &((datum){.string_or_binary_value = bytes, .string_or_binary_size = min(length, limit_bytes)}), UINT32_MAX))
				exit(-1); // this is not possible

			if(capacity > 0)
				free(bytes);

			if(length > limit_bytes)
			{
				(*is_lookup_key_prefixed) = 1;
				(*lookup_key_element_count) = (i+1);
				break;
			}
		}
		else if(is_numeric_type_info(src_dti))
		{
			if(!set_element_in_tuple(key_def, STATIC_POSITION(i), key_tuple, EMPTY_DATUM, UINT32_MAX))
			{
				(*is_lookup_key_prefixed) = 1;
				(*lookup_key_element_count) = (i);
				break;
			}
			uint32_t limit_digits = (get_max_size_increment_allowed_for_element_in_tuple(key_def, STATIC_POSITION(i), key_tuple) / BYTES_PER_NUMERIC_DIGIT);

			int materialization_error = 0;
			materialized_numeric m = materialize_numeric1(src, src_dti, tx, limit_digits+1, &materialization_error);
			if(materialization_error)
				exit(-1); // this is not possible

			numeric_sign_bits sign_bits; int16_t exponent;
			get_sign_bits_and_exponent_for_materialized_numeric(&m, &sign_bits, &exponent);
			set_sign_bits_and_exponent_for_numeric(sign_bits, exponent, key_tuple, key_def, STATIC_POSITION(i));

			uint32_t digit_count = min(get_digits_count_for_materialized_numeric(&m), limit_digits);
			if(digit_count > 0)
			{
				int abort_error = 0;
				digit_write_iterator* it = get_new_digit_write_iterator(key_tuple, key_def, STATIC_POSITION(i), 0 /* not needed */, get_NULL_tuple_pointer(&(engine->pam_p->pas)), digit_count, &(engine->bstd), engine->pam_p, engine->pmm_p);
				uint32_t digits_written = 0;
				while(digits_written < digit_count)
				{
					cy_uint next_digits_count = 0;
					const uint64_t* next_digits = peek_all_contiguous_from_front_in_digits_list(&(m.digits), digits_written, &next_digits_count);
					next_digits_count = min(next_digits_count, digit_count - digits_written);

					uint32_t wrote = append_to_digit_write_iterator(it, next_digits, next_digits_count, NULL, NULL, &abort_error);
					if(wrote < next_digits_count)
						break;
					digits_written += wrote;
				}
				delete_digit_write_iterator(it, NULL, &abort_error);

				if(get_digits_count_for_materialized_numeric(&m) > limit_digits)
				{
					deinitialize_materialized_numeric(&m);
					(*is_lookup_key_prefixed) = 1;
					(*lookup_key_element_count) = (i+1);
					break;
				}
			}

			deinitialize_materialized_numeric(&m);
		}
		else // this would never happen if the can_make_key_tuple_for_fetched_index() as ensured to be true before calling this function
			exit(-1);
	}

	key_tuple = realloc(key_tuple, get_tuple_size(key_def, key_tuple));
	return key_tuple;
}

void open_btree_index_scan_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->partition_index_holder = 0; // scan partitions from the first in the desired list, incrementing as each is exhausted

	this_state->is_forward_running_iterator = (o->desc->params.btree_index_scan.conditions.start_fpos == MIN) || (o->desc->params.btree_index_scan.conditions.start_fpos == GREATER_THAN) || (o->desc->params.btree_index_scan.conditions.start_fpos == GREATER_THAN_EQUALS);

	this_state->bpi_p = NULL; // the current partition is opened lazily on the first next_tuple()

	this_state->lookup_key = NULL;
	this_state->lookup_key_fpos = o->desc->params.btree_index_scan.conditions.start_fpos;
	this_state->lookup_key_element_count = 0;

	this_state->start_from_keys = NULL;
	this_state->start_from_key_dtis = NULL;
	if(o->desc->params.btree_index_scan.conditions.start_fpos != MIN && o->desc->params.btree_index_scan.conditions.start_fpos != MAX)
	{
		this_state->start_from_keys = malloc(sizeof(datum) * o->desc->params.btree_index_scan.conditions.start_from_key_element_count);
		this_state->start_from_key_dtis = malloc(sizeof(data_type_info*) * o->desc->params.btree_index_scan.conditions.start_from_key_element_count);
		for(uint32_t j = 0; j < o->desc->params.btree_index_scan.conditions.start_from_key_element_count; j++)
		{
			if(!get_value_from_element_from_tuple(&(this_state->start_from_keys[j]), &(this_state->start_from_key_dtis[j]), o->desc->params.btree_index_scan.conditions.start_from_key_def, o->desc->params.btree_index_scan.conditions.start_from_key_pos[j], o->desc->params.btree_index_scan.conditions.start_from_key_tuple))
				this_state->start_from_keys[j] = (*NULL_DATUM);
		}
	}

	if(this_state->lookup_key_fpos != MIN && this_state->lookup_key_fpos != MAX)
	{
		int is_lookup_key_prefixed = 0;
		this_state->lookup_key = make_lookup_key(o->desc->params.btree_index_scan.findx, o->desc->params.btree_index_scan.conditions.start_from_key_tuple, o->desc->params.btree_index_scan.conditions.start_from_key_def, o->desc->params.btree_index_scan.conditions.start_from_key_pos, o->desc->params.btree_index_scan.conditions.start_from_key_element_count, &(this_state->lookup_key_element_count), &is_lookup_key_prefixed, o->self_query_plan->desc->curr_tx);
		if(is_lookup_key_prefixed)
		{
			if(this_state->lookup_key_fpos == GREATER_THAN)
				this_state->lookup_key_fpos = GREATER_THAN_EQUALS;
			else if(this_state->lookup_key_fpos == LESSER_THAN)
				this_state->lookup_key_fpos = LESSER_THAN_EQUALS;
		}
	}

	this_state->last_until_keys = NULL;
	this_state->last_until_key_dtis = NULL;
	if(o->desc->params.btree_index_scan.conditions.last_fpos != MIN && o->desc->params.btree_index_scan.conditions.last_fpos != MAX)
	{
		this_state->last_until_keys = malloc(sizeof(datum) * o->desc->params.btree_index_scan.conditions.last_until_key_element_count);
		this_state->last_until_key_dtis = malloc(sizeof(data_type_info*) * o->desc->params.btree_index_scan.conditions.last_until_key_element_count);
		for(uint32_t j = 0; j < o->desc->params.btree_index_scan.conditions.last_until_key_element_count; j++)
		{
			if(!get_value_from_element_from_tuple(&(this_state->last_until_keys[j]), &(this_state->last_until_key_dtis[j]), o->desc->params.btree_index_scan.conditions.last_until_key_def, o->desc->params.btree_index_scan.conditions.last_until_key_pos[j], o->desc->params.btree_index_scan.conditions.last_until_key_tuple))
				this_state->last_until_keys[j] = (*NULL_DATUM);
		}
	}

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}