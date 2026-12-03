#include<rhendb/dml.h>

#include<rhendb/scan_dml_output_type.h>
#include<rhendb/query_plan_descriptor.h>
#include<rhendb/query_plan.h>
#include<rhendb/projection_type.h>

#include<sqltoast/sqltoast.h>
#include<cutlery/stream_for_dstring.h>

#include<tupleindexer/bplus_tree/bplus_tree.h>
#include<tupleindexer/bplus_tree/bplus_tree_tuple_definitions.h>

#include<rhendb/util_materialization.h>

#include<stdlib.h>
#include<string.h>

#define BTREE_INSERT_SORT_N_WAY       16
#define BTREE_INSERT_SORT_MIN_RUN     (1u * 1024u * 1024u)

// table_partitions_info / index_fragments are ordered by strictly ascending partition_id (it may skip
// integers), so a binary search resolves partition_id -> partition_index whether or not the rows arrive
// sorted by partition_id.
static uint64_t find_partition_index_for_partition_id(const fetched_table* ftabl, uint64_t partition_id, int* found)
{
	*found = 0;
	uint64_t lo = 0, hi = ftabl->partitions_count;
	while(lo < hi)
	{
		uint64_t mid = lo + (hi - lo) / 2;
		uint64_t pid = ftabl->table_partitions_info[mid].partition_id;
		if(pid == partition_id) { *found = 1; return mid; }
		else if(pid < partition_id) lo = mid + 1;
		else hi = mid;
	}
	return 0;
}

// parse a serialized (SQL-text) expression blob into a standalone sql AST holding an EXPR; NULL on failure
static sql* parse_index_expr(const char* expr_bytes, uint32_t expr_size)
{
	dstring d = get_dstring_pointing_to(expr_bytes, expr_size);
	stream strm;
	initialize_dstring_stream(&strm, &d);
	int error = 0;
	sql* parsed = parse_sql(&strm, &error);
	if(error || parsed == NULL || parsed->type != EXPR)
	{
		if(parsed != NULL)
			delete_sql(parsed);
		return NULL;
	}
	return parsed;
}

uint64_t dml_btree_index_insert(
	interim_tuple_store* its_p,
	const tuple_def* input_tuple_def,
	int input_flags,
	const fetched_index* findx,
	int sorted_inserts,
	transaction* tx,
	int* dml_error)
{
	// return value initialized
	(*dml_error) = DML_SUCCESS;
	uint64_t inserted_count = 0;

	// transaction must have transaction_id
	if(tx->snapshot == NULL || !(tx->snapshot->has_self_transaction_id))
	{
		(*dml_error) = DML_TRANSACTION_LACKS_TRANSACTION_ID;
		return 0;
	}

	// partition_id, tuple_pointer and the heap/data tuple are required; any other flags (table_id,
	// mvcc_header) are simply ignored.
	if(!MUST_OUTPUT_PARTITION_ID(input_flags) || !MUST_OUTPUT_TUPLE_POINTER(input_flags) || !MUST_OUTPUT_HEAP_TUPLE(input_flags))
	{
		(*dml_error) = DML_BTREE_INDEX_INSERT_INDEX_LACKS_MANDATORY_INPUTS;
		return 0;
	}

	// check index method
	if(findx->index_info.access_method != RHENDB_BTREE)
	{
		(*dml_error) = DML_BTREE_INDEX_INSERT_WRONG_INDEX;
		return 0;
	}

	// easy access local pointers
	rhendb* rdb = tx->rdb;
	rage_engine* engine = &(rdb->persistent_acid_rage_engine);
	const fetched_table* ftabl = findx->ftabl;

	// if input tuple_def was not provided create one
	int own_input_def = 0;
	const tuple_def* in_def = input_tuple_def;
	if(in_def == NULL)
	{
		in_def = get_scan_dml_output_tuple_def(rdb, ftabl, input_flags);
		own_input_def = 1;
	}

	// wrapper element indices in ascending-bit order (table_id, partition_id, tuple_pointer, mvcc_header,
	// data); unwanted elements still advance the running index so they are skipped over.
	uint32_t wi = 0;
	uint32_t pid_wrap_idx = -1, tptr_wrap_idx = -1, heap_wrap_idx = -1;
	if(MUST_OUTPUT_TABLE_ID(input_flags))      wi++;
	if(MUST_OUTPUT_PARTITION_ID(input_flags))  pid_wrap_idx  = wi++;
	if(MUST_OUTPUT_TUPLE_POINTER(input_flags)) tptr_wrap_idx = wi++;
	if(MUST_OUTPUT_MVCC_HEADER(input_flags))   wi++;
	if(MUST_OUTPUT_HEAP_TUPLE(input_flags))    heap_wrap_idx = wi++;

	sql* pred_sql = NULL;
	sql** derived_sql = calloc(findx->attributes_count, sizeof(sql*));

	// projection output is [partition_id, key_0..key_{findx->attributes_count-1}, tuple_pointer]. pd and the positional-accessor
	// backing in posbuf are BORROWED by the descriptor, so both must outlive destroy_query_plan_descriptor.
	uint32_t pcount = (findx->attributes_count + 2);
	projection_description* pd = malloc(sizeof(projection_description) * pcount);
	uint32_t* posbuf = malloc(sizeof(uint32_t) * (1 + (2 * findx->attributes_count) + 1));

	positional_accessor* sort_keys = NULL;
	uint32_t* sort_pos = NULL;
	compare_direction* sort_dirs = NULL;

	query_plan_desc* qpd = NULL;
	query_plan* qp = NULL;
	void* index_record = NULL;

	if(findx->index_info.predicate_expr != NULL)
	{
		pred_sql = parse_index_expr(findx->index_info.predicate_expr, findx->index_info.predicate_expr_size);
		if(pred_sql == NULL)
		{
			(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
			goto DONE;
		}
	}

	posbuf[0] = pid_wrap_idx;
	pd[0] = project_from(NULL, ((positional_accessor){.positions_length = 1, .positions = &posbuf[0]}));

	for(uint64_t i = 0; i < findx->attributes_count; i++)
	{
		rhendb_attribute* attr = &(findx->index_fragments_attributes_info[i]);
		if(attr->derived_from_expr != NULL)
		{
			derived_sql[i] = parse_index_expr(attr->derived_from_expr, attr->derived_from_expr_size);
			if(derived_sql[i] == NULL)
			{
				(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
				goto DONE;
			}
			pd[1 + i] = project_using(NULL, derived_sql[i]->expr);
		}
		else
		{
			// resolve a plain index attribute to its column in the last partition's data tuple, by name
			uint32_t col = -1;
			for(uint32_t j = 0; j < ftabl->attributes_count_per_partition[ftabl->partitions_count-1]; j++)
			{
				if(strncmp(ftabl->table_partitions_attributes_info[ftabl->partitions_count-1][j].attribute_name, attr->attribute_name, 64) == 0)
				{
					col = j;
					break;
				}
			}
			if(col == -1)
			{
				(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
				goto DONE;
			}

			uint32_t* kp = &posbuf[1 + 2 * i];
			kp[0] = heap_wrap_idx;
			kp[1] = col;
			pd[1 + i] = project_from(NULL, ((positional_accessor){.positions_length = 2, .positions = kp}));
		}
	}

	posbuf[1 + 2 * findx->attributes_count] = tptr_wrap_idx;
	pd[1 + findx->attributes_count] = project_from(NULL, ((positional_accessor){.positions_length = 1, .positions = &posbuf[1 + 2 * findx->attributes_count]}));

	// build the query plan
	// constant_dataset -> [selection if predicate] -> projection -> [sort if sorted_inserts]

	qpd = get_new_query_plan_descriptor(tx, NULL);

	operator_desc* cur = insert_constant_dataset_operator_descriptor(qpd, its_p, in_def);
	if(cur == NULL)
	{
		(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
		goto DONE;
	}

	if(pred_sql != NULL)
	{
		cur = insert_selection_operator_descriptor(qpd, cur, pred_sql->expr);
		if(cur == NULL)
		{
			(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
			goto DONE;
		}
	}

	cur = insert_projection_operator_descriptor(qpd, cur, "idx_record", pd, pcount);
	if(cur == NULL)
	{
		(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
		goto DONE;
	}

	if(sorted_inserts)
	{
		// sort by the whole record (partition_id, keys..., tuple_pointer)
		sort_keys = malloc(sizeof(positional_accessor) * pcount);
		sort_pos  = malloc(sizeof(uint32_t) * pcount);
		sort_dirs = malloc(sizeof(compare_direction) * pcount);

		for(uint32_t k = 0; k < pcount; k++)
		{
			sort_pos[k] = k;
			sort_keys[k] = (positional_accessor){.positions_length = 1, .positions = &sort_pos[k]};
			if(k == 0) // ASC for partition_id
				sort_dirs[k] = ASC;
			else // for the rest, pick what the bpttd picked for them
				sort_dirs[k] = findx->bpttd.key_compare_direction[k - 1];
		}

		cur = insert_sort_operator_descriptor(qpd, TUPLES_DOWN_COUNTER_INF, cur, pcount, sort_keys, sort_dirs, BTREE_INSERT_SORT_N_WAY, BTREE_INSERT_SORT_MIN_RUN);
		if(cur == NULL)
		{
			(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
			goto DONE;
		}
	}

	qp = get_new_query_plan(qpd);
	const tuple_def* proj_def = qpd->output_tuple_def;

	// btree index attributes are guaranteed inline at index creation, so the record needs no extended
	// materialization.
	index_record = malloc(engine->pam_p->pas.page_size);

	while(1)
	{
		int error_code = 0;
		void* t = next_tuple_from_query_plan(qp, &error_code);
		if(t == NULL)
		{
			if(error_code)
				(*dml_error) = error_code;
			break;
		}

		// get partition_index to insert into
		uint64_t partition_index;
		{
			datum pid_datum; const data_type_info* dti_tmp;
			if(!get_value_from_element_from_tuple(&pid_datum, &dti_tmp, proj_def, STATIC_POSITION(0), t) || is_datum_NULL(&pid_datum))
			{
				free(t);
				continue;
			}
			int found = 0;
			partition_index = find_partition_index_for_partition_id(ftabl, pid_datum.uint_value, &found);
			if(!found)
			{
				free(t);
				continue;
			}
		}

		init_tuple(&(findx->index_record_def), index_record);

		if(!set_element_in_tuple(&(findx->index_record_def), STATIC_POSITION(0), index_record, EMPTY_DATUM, UINT32_MAX))
		{
			free(t);
			(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
			goto DONE;
		}

		for(uint64_t i = 0; i < findx->attributes_count; i++)
		{
			const data_type_info* src_dti;
			datum src;
			// the projected key for attribute i lives at projection position (1 + i)
			// ([partition_id@0, key_0@1 .. key_{n-1}@n, tuple_pointer@(n+1)]).
			if(!get_value_from_element_from_tuple(&src, &src_dti, proj_def, STATIC_POSITION(1 + i), t) || is_datum_NULL(&src))
				continue;

			if(is_primitive_numeral_type_info(src_dti))
			{
				if(!set_element_in_tuple_from_tuple(&(findx->index_record_def), STATIC_POSITION(0, i), index_record, proj_def, STATIC_POSITION(1 + i), t, UINT32_MAX))
				{
					free(t);
					(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
					goto DONE;
				}
			}
			else if(is_text_type_info(src_dti) || is_blob_type_info(src_dti))
			{
				if(!set_element_in_tuple(&(findx->index_record_def), STATIC_POSITION(0, i), index_record, EMPTY_DATUM, UINT32_MAX))
				{
					free(t);
					(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
					goto DONE;
				}
				uint32_t limit_bytes = get_max_size_increment_allowed_for_element_in_tuple(&(findx->index_record_def), STATIC_POSITION(0, i), index_record) + 1;

				uint32_t length = 0, capacity = 0; int materialization_error = 0;
				char* bytes = materialize_tbj(src, src_dti, tx, &length, &capacity, limit_bytes, &materialization_error);
				if(materialization_error)
				{
					free(t);
					(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
					goto DONE;
				}

				if(!set_element_in_tuple(&(findx->index_record_def), STATIC_POSITION(0, i), index_record, &((datum){.string_or_binary_value = bytes, .string_or_binary_size = length}), UINT32_MAX))
				{
					if(capacity > 0)
						free(bytes);
					free(t);
					(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
					goto DONE;
				}

				if(capacity > 0)
					free(bytes);
			}
			else if(is_numeric_type_info(src_dti))
			{
				if(!set_element_in_tuple(&(findx->index_record_def), STATIC_POSITION(0, i), index_record, EMPTY_DATUM, UINT32_MAX))
				{
					free(t);
					(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
					goto DONE;
				}
				uint32_t limit_digits = (get_max_size_increment_allowed_for_element_in_tuple(&(findx->index_record_def), STATIC_POSITION(0, i), index_record) / BYTES_PER_NUMERIC_DIGIT) + 1;

				int materialization_error = 0;
				materialized_numeric m = materialize_numeric1(src, src_dti, tx, limit_digits, &materialization_error);
				if(materialization_error)
				{
					free(t);
					(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
					goto DONE;
				}

				numeric_sign_bits sign_bits; int16_t exponent;
				get_sign_bits_and_exponent_for_materialized_numeric(&m, &sign_bits, &exponent);
				set_sign_bits_and_exponent_for_numeric(sign_bits, exponent, index_record, &(findx->index_record_def), STATIC_POSITION(0, i));

				{
					int abort_error = 0;
					digit_write_iterator* it = get_new_digit_write_iterator(index_record, &(findx->index_record_def), STATIC_POSITION(0, i), 0 /* not needed */, get_NULL_tuple_pointer(&(engine->pam_p->pas)), get_digits_count_for_materialized_numeric(&m), &(engine->bstd), engine->pam_p, engine->pmm_p);
					uint32_t digits_written = 0;
					while(digits_written < get_digits_count_for_materialized_numeric(&m))
					{
						cy_uint next_digits_count = 0;
						const uint64_t* next_digits = peek_all_contiguous_from_front_in_digits_list(&(m.digits), digits_written, &next_digits_count);

						uint32_t wrote = append_to_digit_write_iterator(it, next_digits, next_digits_count, NULL, NULL, &abort_error);
						if(wrote < next_digits_count)
							break;
						digits_written += wrote;
					}
					delete_digit_write_iterator(it, NULL, &abort_error);

					if(digits_written < get_digits_count_for_materialized_numeric(&m))
					{
						deinitialize_materialized_numeric(&m);
						free(t);
						(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
						goto DONE;
					}
				}

				deinitialize_materialized_numeric(&m);
			}
			else
			{
				free(t);
				(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
				goto DONE;
			}
		}

		// the tuple_pointer is a composite; read it out as a datum and set it (set_element_in_tuple_from_tuple
		// silently zeroes the composite, which would break every subsequent pointer_lookup).
		{
			datum tptr_src;
			const data_type_info* tptr_dti;
			if(!get_value_from_element_from_tuple(&tptr_src, &tptr_dti, proj_def, STATIC_POSITION(1 + findx->attributes_count), t)
				|| is_datum_NULL(&tptr_src)
				|| !set_element_in_tuple(&(findx->index_record_def), STATIC_POSITION(1), index_record, &tptr_src, UINT32_MAX)) // tuple pointer must never be NULL and the dti of the projected element may be nullable, hence the juggling
			{
				free(t);
				(*dml_error) = DML_BTREE_INDEX_INSERT_CAPTURING_INDEX_KEY_FAILED;
				goto DONE;
			}
		}

		free(t);

		// each btree insert is its own mini transaction
		int record_done = 0;
		while(!record_done)
		{
			uint64_t page_latches_to_be_borrowed = 0;
			int abort_error = 0;
			void* min_tx_id = engine->allot_new_sub_transaction_id(engine->context, page_latches_to_be_borrowed);

			int ok = insert_in_bplus_tree(findx->index_fragments[partition_index].root_page_id, index_record, &(findx->bpttd), engine->pam_p, engine->pmm_p, min_tx_id, &abort_error);

			engine->complete_sub_transaction(engine->context, min_tx_id, 0 /* no flush on completion */, NULL, 0, &page_latches_to_be_borrowed);

			if(abort_error)
			{
				continue;
			}
			else if(ok)
			{
				inserted_count++;
				record_done = 1;
			}
			else
			{
				if(!check_if_record_can_be_inserted_for_bplus_tree_tuple_definitions(&(findx->bpttd), index_record))
				{
					(*dml_error) = DML_BTREE_INDEX_INSERT_INDEX_KEY_TOO_BIG;
					goto DONE;
				}
				else // duplicates case, just skip
				{
					record_done = 1;
				}
			}
		}
	}

	DONE:;

	// the descriptor's eval contexts reference the expressions, so tear the plan down before deleting them
	if(qp != NULL)
		destroy_query_plan(qp);
	if(qpd != NULL)
		destroy_query_plan_descriptor(qpd);

	free(index_record);

	if(pred_sql != NULL)
		delete_sql(pred_sql);
	for(uint64_t i = 0; i < findx->attributes_count; i++)
		if(derived_sql[i] != NULL)
			delete_sql(derived_sql[i]);
	free(derived_sql);

	free(pd);
	free(posbuf);
	free(sort_keys);
	free(sort_pos);
	free(sort_dirs);

	if(own_input_def)
		destroy_scan_dml_output_tuple_def((tuple_def*)in_def, input_flags);

	return inserted_count;
}