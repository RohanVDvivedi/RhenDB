#include<rhendb/query_plan.h>
#include<rhendb/operator_error_codes.h>

#include<rhendb/function_compare.h>

#include<rhendb/interim_tuple_store.h>

#include<rhendb/join_type.h>

#include<stdlib.h>

typedef struct op_state op_state;
struct op_state
{
	operator* left_input_operator;
	operator* right_input_operator;

	const tuple_def* left_tuple_def;
	const tuple_def* right_tuple_def;

	void* left_tuple;
	void* right_tuple;

	datum* left_tuple_key_datums;
	datum* right_tuple_key_datums;

	int stage;

	// stage 0

	uint64_t curr_left_first_batch_index; // index into left_side_equal_first_batch
	uint64_t curr_right_first_batch_index; // index into right_side_equal_first_batch

	uint64_t left_first_batch_size;
	uint64_t right_first_batch_size;

	arraylist left_side_equal_first_batch;
	arraylist right_side_equal_first_batch;

	datum* left_side_first_tuple_key_datums; // points to the key datums of left_side_equal_first_batch
	datum* right_side_first_tuple_key_datums; // points to the key datums of right_side_equal_first_batch

	// stage 0 -> loop left_side_equal_first_batch and right_side_equal_first_batch
	// stage 1 -> loop left_side_equal_first_batch and right_side_equal_tuples_batch
	// stage 2 -> loop left_side_equal_tuples_batch and right_side_equal_first_batch
	// stage 3 -> loop left_side_equal_tuples_batch and right_side_equal_tuples_batch

	// embed_regions[0] is the append cursor
	interim_tuple_store* left_side_equal_tuples_batch;
	interim_tuple_store* right_side_equal_tuples_batch;

	uint64_t curr_left_block_offset;
	uint64_t curr_right_block_offset;

	uint64_t curr_left_offset;
	uint64_t curr_right_offset;

	// derieved information
	const data_type_info** left_key_dtis;
	const data_type_info** right_key_dtis;
};

static void revise_key_datums_from_tuple(datum* key_datums, const void* tuple, const tuple_def* tpl_d, const positional_accessor* key_element_ids, uint32_t key_element_count)
{
	for(uint32_t i = 0; i < key_element_count; i++)
	{
		const data_type_info* dti_temp;
		if(!get_value_from_element_from_tuple(&(key_datums[i]), &dti_temp, tpl_d, key_element_ids[i], tuple))
			key_datums[i] = (*NULL_DATUM);
	}
}

static void revise_key_datums_for_left_input_tuple(operator* o, datum* key_datums, const void* tuple)
{
	op_state* this_state = o->state;
	revise_key_datums_from_tuple(key_datums, tuple, this_state->left_tuple_def, o->desc->params.sort_merge_join.left_key_element_ids, o->desc->params.sort_merge_join.key_element_count);
}

static void revise_key_datums_for_right_input_tuple(operator* o, datum* key_datums, const void* tuple)
{
	op_state* this_state = o->state;
	revise_key_datums_from_tuple(key_datums, tuple, this_state->right_tuple_def, o->desc->params.sort_merge_join.right_key_element_ids, o->desc->params.sort_merge_join.key_element_count);
}

static void* produce_join_result(operator* o, const void* left_tuple, const void* right_tuple)
{
	op_state* this_state = o->state;

	void* output_tuple = malloc(get_maximum_tuple_size(o->desc->output_tuple_def));
	init_tuple(o->desc->output_tuple_def, output_tuple);

	if(left_tuple)
	{
		const data_type_info* dti_temp;
		datum left_datum;
		get_value_from_element_from_tuple(&left_datum, &dti_temp, this_state->left_tuple_def, SELF, left_tuple);
		set_element_in_tuple(o->desc->output_tuple_def, STATIC_POSITION(0), output_tuple, &left_datum, UINT32_MAX);
	}

	if(right_tuple)
	{
		const data_type_info* dti_temp;
		datum right_datum;
		get_value_from_element_from_tuple(&right_datum, &dti_temp, this_state->right_tuple_def, SELF, right_tuple);
		set_element_in_tuple(o->desc->output_tuple_def, STATIC_POSITION(1), output_tuple, &right_datum, UINT32_MAX);
	}

	output_tuple = realloc(output_tuple, get_tuple_size(o->desc->output_tuple_def, output_tuple));
	return output_tuple;
}

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	while(1)
	{
		if(get_element_count_arraylist(&(this_state->left_side_equal_first_batch)) == 0) // nothing in the batches
		{
			// if left staged tuple is NULL and can be gotten, get it
			if(this_state->left_input_operator != NULL && this_state->left_tuple == NULL)
			{
				this_state->left_tuple = this_state->left_input_operator->next_tuple(this_state->left_input_operator, error_code);
				if(this_state->left_tuple == NULL)
				{
					if(*error_code)
					{
						o->destroy_state(o);
						return NULL;
					}
					this_state->left_input_operator->destroy_state(this_state->left_input_operator);
					this_state->left_input_operator = NULL;
				}
				else
				{
					if(this_state->right_input_operator != NULL)
						revise_key_datums_for_left_input_tuple(o, this_state->left_tuple_key_datums, this_state->left_tuple);
				}
			}

			// if right staged tuple is NULL and can be gotten, get it
			if(this_state->right_input_operator != NULL && this_state->right_tuple == NULL)
			{
				this_state->right_tuple = this_state->right_input_operator->next_tuple(this_state->right_input_operator, error_code);
				if(this_state->right_tuple == NULL)
				{
					if(*error_code)
					{
						o->destroy_state(o);
						return NULL;
					}
					this_state->right_input_operator->destroy_state(this_state->right_input_operator);
					this_state->right_input_operator = NULL;
				}
				else
				{
					if(this_state->left_input_operator != NULL)
						revise_key_datums_for_right_input_tuple(o, this_state->right_tuple_key_datums, this_state->right_tuple);
				}
			}

			// if both the operators have ended, exit
			if(this_state->left_tuple == NULL && this_state->right_tuple == NULL) // if both are NULL we are done
			{
				o->destroy_state(o);
				return NULL;
			}

			// else atleast 1 of the stages tuple is present
			{
				int consume_left = 0, consume_right = 0;
				if(this_state->right_tuple == NULL) // left is surely non-NULL, consume left
					consume_left = 1;
				else if(this_state->left_tuple == NULL) // right is surely non-NULL. consume right
					consume_right = 1;
				else // if both are present compare them
				{
					int cmp = compare_datums4_rhendb(this_state->left_tuple_key_datums, this_state->left_key_dtis,
													this_state->right_tuple_key_datums, this_state->right_key_dtis,
													o->desc->params.sort_merge_join.key_compare_direction, o->desc->params.sort_merge_join.key_element_count, o->self_query_plan->desc->curr_tx);

					// which ever is lesser has to be consumed, if both are equal consume both
					if(cmp < 0)
						consume_left = 1;
					else if(cmp > 0)
						consume_right = 1;
					else
					{
						consume_left = 1;
						consume_right = 1;
					}
				}

				if(consume_left && !consume_right)
				{
					void* out = NULL;
					if(DOES_IT_PRESERVE_LEFT(o->desc->params.sort_merge_join.ptype))
					{
						int join_expr_match = 1;
						if(o->desc->params.sort_merge_join.join_expr != NULL)
						{
							set_input_tuples_in_context_for_rhendb_v(o->desc->expr_eval_context, 2, this_state->left_tuple, NULL);

							int expr_error_code = 0;
							join_expr_match = select_using_evaluate_sql_expr_for_rhendb(o->desc->params.sort_merge_join.join_expr, o->desc->expr_eval_context, &expr_error_code);
							if(expr_error_code)
							{
								(*error_code) = EXPRESSION_ERRORED_IN_OPERATOR;
								o->destroy_state(o);
								return NULL;
							}
						}

						if(join_expr_match)
							out = produce_join_result(o, this_state->left_tuple, NULL);
					}
					free(this_state->left_tuple);
					this_state->left_tuple = NULL;
					if(out != NULL)
						return out;
					continue;
				}
				else if(consume_right && !consume_left)
				{
					void* out = NULL;
					if(DOES_IT_PRESERVE_RIGHT(o->desc->params.sort_merge_join.ptype))
					{
						int join_expr_match = 1;
						if(o->desc->params.sort_merge_join.join_expr != NULL)
						{
							set_input_tuples_in_context_for_rhendb_v(o->desc->expr_eval_context, 2, NULL, this_state->right_tuple);

							int expr_error_code = 0;
							join_expr_match = select_using_evaluate_sql_expr_for_rhendb(o->desc->params.sort_merge_join.join_expr, o->desc->expr_eval_context, &expr_error_code);
							if(expr_error_code)
							{
								(*error_code) = EXPRESSION_ERRORED_IN_OPERATOR;
								o->destroy_state(o);
								return NULL;
							}
						}

						if(join_expr_match)
							out = produce_join_result(o, NULL, this_state->right_tuple);
					}
					free(this_state->right_tuple);
					this_state->right_tuple = NULL;
					if(out != NULL)
						return out;
					continue;
				}
				else // consume both equal keys case
				{
					// insert staged tuples in the correct interim tuple stores, and make them NULL
					this_state->left_first_batch_size = get_tuple_size(this_state->left_tuple_def, this_state->left_tuple);
					if(is_full_arraylist(&(this_state->left_side_equal_first_batch)) && !expand_arraylist(&(this_state->left_side_equal_first_batch)))
						exit(-1);
					push_back_to_arraylist(&(this_state->left_side_equal_first_batch), this_state->left_tuple);
					this_state->left_tuple = NULL;
					{
						void* temp = this_state->left_tuple_key_datums;
						this_state->left_tuple_key_datums = this_state->left_side_first_tuple_key_datums;
						this_state->left_side_first_tuple_key_datums = temp;
					}

					this_state->right_first_batch_size = get_tuple_size(this_state->right_tuple_def, this_state->right_tuple);
					if(is_full_arraylist(&(this_state->right_side_equal_first_batch)) && !expand_arraylist(&(this_state->right_side_equal_first_batch)))
						exit(-1);
					push_back_to_arraylist(&(this_state->right_side_equal_first_batch), this_state->right_tuple);
					this_state->right_tuple = NULL;
					{
						void* temp = this_state->right_tuple_key_datums;
						this_state->right_tuple_key_datums = this_state->right_side_first_tuple_key_datums;
						this_state->right_side_first_tuple_key_datums = temp;
					}

					while(1)
					{
						this_state->left_tuple = this_state->left_input_operator->next_tuple(this_state->left_input_operator, error_code);
						if(this_state->left_tuple == NULL)
						{
							if(*error_code)
							{
								o->destroy_state(o);
								return NULL;
							}
							this_state->left_input_operator->destroy_state(this_state->left_input_operator);
							this_state->left_input_operator = NULL;
							break;
						}
						else
						{
							revise_key_datums_for_left_input_tuple(o, this_state->left_tuple_key_datums, this_state->left_tuple);
						}
						if(0 != compare_datums3_rhendb(this_state->left_side_first_tuple_key_datums,
														this_state->left_tuple_key_datums,
														this_state->left_key_dtis,
														o->desc->params.sort_merge_join.key_compare_direction, o->desc->params.sort_merge_join.key_element_count, o->self_query_plan->desc->curr_tx))
						{
							break;
						}
						else
						{
							if(this_state->left_first_batch_size <= o->desc->params.sort_merge_join.min_block_size)
							{
								this_state->left_first_batch_size += get_tuple_size(this_state->left_tuple_def, this_state->left_tuple);
								if(is_full_arraylist(&(this_state->left_side_equal_first_batch)) && !expand_arraylist(&(this_state->left_side_equal_first_batch)))
									exit(-1);
								push_back_to_arraylist(&(this_state->left_side_equal_first_batch), this_state->left_tuple);
							}
							else
							{
								append_tuple_to_interim_tuple_store2(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->left_tuple, &(this_state->left_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
								free(this_state->left_tuple);
							}
							this_state->left_tuple = NULL;
						}
					}

					while(1)
					{
						this_state->right_tuple = this_state->right_input_operator->next_tuple(this_state->right_input_operator, error_code);
						if(this_state->right_tuple == NULL)
						{
							if(*error_code)
							{
								o->destroy_state(o);
								return NULL;
							}
							this_state->right_input_operator->destroy_state(this_state->right_input_operator);
							this_state->right_input_operator = NULL;
							break;
						}
						else
						{
							revise_key_datums_for_right_input_tuple(o, this_state->right_tuple_key_datums, this_state->right_tuple);
						}
						if(0 != compare_datums3_rhendb(this_state->right_side_first_tuple_key_datums,
														this_state->right_tuple_key_datums,
														this_state->right_key_dtis,
														o->desc->params.sort_merge_join.key_compare_direction, o->desc->params.sort_merge_join.key_element_count, o->self_query_plan->desc->curr_tx))
						{
							break;
						}
						else
						{
							if(this_state->right_first_batch_size <= o->desc->params.sort_merge_join.min_block_size)
							{
								this_state->right_first_batch_size += get_tuple_size(this_state->right_tuple_def, this_state->right_tuple);
								if(is_full_arraylist(&(this_state->right_side_equal_first_batch)) && !expand_arraylist(&(this_state->right_side_equal_first_batch)))
									exit(-1);
								push_back_to_arraylist(&(this_state->right_side_equal_first_batch), this_state->right_tuple);
							}
							else
							{
								append_tuple_to_interim_tuple_store2(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->right_tuple, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
								free(this_state->right_tuple);
							}
							this_state->right_tuple = NULL;
						}
					}

					// runs are built now we iterate over them

					this_state->stage = 0;

					this_state->curr_left_first_batch_index = 0;

					this_state->curr_right_first_batch_index = 0;
				}
			}
		}
		else
		{
			if(this_state->stage == 0)
			{
				while(this_state->curr_left_first_batch_index < get_element_count_arraylist(&(this_state->left_side_equal_first_batch)))
				{
					const void* left_tuple = get_from_front_of_arraylist(&(this_state->left_side_equal_first_batch), this_state->curr_left_first_batch_index);

					while(this_state->curr_right_first_batch_index < get_element_count_arraylist(&(this_state->right_side_equal_first_batch)))
					{
						const void* right_tuple = get_from_front_of_arraylist(&(this_state->right_side_equal_first_batch), this_state->curr_right_first_batch_index);

						int join_expr_match = 1;
						if(o->desc->params.sort_merge_join.join_expr != NULL)
						{
							set_input_tuples_in_context_for_rhendb_v(o->desc->expr_eval_context, 2, left_tuple, right_tuple);

							int expr_error_code = 0;
							join_expr_match = select_using_evaluate_sql_expr_for_rhendb(o->desc->params.sort_merge_join.join_expr, o->desc->expr_eval_context, &expr_error_code);
							if(expr_error_code)
							{
								(*error_code) = EXPRESSION_ERRORED_IN_OPERATOR;
								o->destroy_state(o);
								return NULL;
							}
						}

						if(join_expr_match)
						{
							void* output_tuple = produce_join_result(o, left_tuple, right_tuple);

							this_state->curr_right_first_batch_index++;

							return output_tuple;
						}
						else
							this_state->curr_right_first_batch_index++;
					}
					this_state->curr_right_first_batch_index = 0;
					this_state->curr_left_first_batch_index++;
				}

				// -- stage completed

				this_state->stage = 1;

				this_state->curr_left_first_batch_index = 0;

				this_state->curr_right_offset = 0;
				mmap_for_reading_tuple(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
			}
			if(this_state->stage == 1)
			{
				while(this_state->curr_right_offset < get_total_bytes_in_interim_tuple_store(this_state->right_side_equal_tuples_batch))
				{
					const void* right_tuple = this_state->right_side_equal_tuples_batch->embed_regions[0].tuple;

					while(this_state->curr_left_first_batch_index < get_element_count_arraylist(&(this_state->left_side_equal_first_batch)))
					{
						const void* left_tuple = get_from_front_of_arraylist(&(this_state->left_side_equal_first_batch), this_state->curr_left_first_batch_index);

						int join_expr_match = 1;
						if(o->desc->params.sort_merge_join.join_expr != NULL)
						{
							set_input_tuples_in_context_for_rhendb_v(o->desc->expr_eval_context, 2, left_tuple, right_tuple);

							int expr_error_code = 0;
							join_expr_match = select_using_evaluate_sql_expr_for_rhendb(o->desc->params.sort_merge_join.join_expr, o->desc->expr_eval_context, &expr_error_code);
							if(expr_error_code)
							{
								(*error_code) = EXPRESSION_ERRORED_IN_OPERATOR;
								o->destroy_state(o);
								return NULL;
							}
						}

						if(join_expr_match)
						{
							void* output_tuple = produce_join_result(o, left_tuple, right_tuple);

							this_state->curr_left_first_batch_index++;

							return output_tuple;
						}
						else
							this_state->curr_left_first_batch_index++;
					}

					this_state->curr_left_first_batch_index = 0;

					this_state->curr_right_offset = next_tuple_offset_for_interim_tuple_region(&(this_state->right_side_equal_tuples_batch->embed_regions[0]));
					if(!mmap_for_reading_tuple(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size))
						break;
				}

				// -- stage completed

				this_state->stage = 2;

				this_state->curr_left_offset = 0;
				mmap_for_reading_tuple(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->curr_left_offset, &(this_state->left_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);

				this_state->curr_right_first_batch_index = 0;
			}
			if(this_state->stage == 2)
			{
				while(this_state->curr_left_offset < get_total_bytes_in_interim_tuple_store(this_state->left_side_equal_tuples_batch))
				{
					const void* left_tuple = this_state->left_side_equal_tuples_batch->embed_regions[0].tuple;

					while(this_state->curr_right_first_batch_index < get_element_count_arraylist(&(this_state->right_side_equal_first_batch)))
					{
						const void* right_tuple = get_from_front_of_arraylist(&(this_state->right_side_equal_first_batch), this_state->curr_right_first_batch_index);

						int join_expr_match = 1;
						if(o->desc->params.sort_merge_join.join_expr != NULL)
						{
							set_input_tuples_in_context_for_rhendb_v(o->desc->expr_eval_context, 2, left_tuple, right_tuple);

							int expr_error_code = 0;
							join_expr_match = select_using_evaluate_sql_expr_for_rhendb(o->desc->params.sort_merge_join.join_expr, o->desc->expr_eval_context, &expr_error_code);
							if(expr_error_code)
							{
								(*error_code) = EXPRESSION_ERRORED_IN_OPERATOR;
								o->destroy_state(o);
								return NULL;
							}
						}

						if(join_expr_match)
						{
							void* output_tuple = produce_join_result(o, left_tuple, right_tuple);

							this_state->curr_right_first_batch_index++;

							return output_tuple;
						}
						else
							this_state->curr_right_first_batch_index++;
					}

					this_state->curr_right_first_batch_index = 0;

					this_state->curr_left_offset = next_tuple_offset_for_interim_tuple_region(&(this_state->left_side_equal_tuples_batch->embed_regions[0]));
					if(!mmap_for_reading_tuple(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->curr_left_offset, &(this_state->left_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size))
						break;
				}

				// -- stage completed

				this_state->stage = 3;

				this_state->curr_left_offset = 0;
				this_state->curr_left_block_offset = 0;
				mmap_for_reading_tuple(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->curr_left_offset, &(this_state->left_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);

				this_state->curr_right_offset = 0;
				this_state->curr_right_block_offset = 0;
				mmap_for_reading_tuple(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
			}
			if(this_state->stage == 3)
			{
				// for going next on the outer 2 loops
				uint64_t next_left_block_offset = 0;
				uint64_t next_right_block_offset = 0;

				// iterate looping
				while(this_state->curr_left_block_offset < get_total_bytes_in_interim_tuple_store(this_state->left_side_equal_tuples_batch))
				{
					while(this_state->curr_right_block_offset < get_total_bytes_in_interim_tuple_store(this_state->right_side_equal_tuples_batch))
					{
						while(contains_tuple_at_offset_in_interim_tuple_store(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->curr_left_offset, &(this_state->left_tuple_def->size_def)))
						{
							const void* left_tuple = this_state->left_side_equal_tuples_batch->embed_regions[0].tuple;

							while(contains_tuple_at_offset_in_interim_tuple_store(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def)))
							{
								const void* right_tuple = this_state->right_side_equal_tuples_batch->embed_regions[0].tuple;

								int join_expr_match = 1;
								if(o->desc->params.sort_merge_join.join_expr != NULL)
								{
									set_input_tuples_in_context_for_rhendb_v(o->desc->expr_eval_context, 2, left_tuple, right_tuple);

									int expr_error_code = 0;
									join_expr_match = select_using_evaluate_sql_expr_for_rhendb(o->desc->params.sort_merge_join.join_expr, o->desc->expr_eval_context, &expr_error_code);
									if(expr_error_code)
									{
										(*error_code) = EXPRESSION_ERRORED_IN_OPERATOR;
										o->destroy_state(o);
										return NULL;
									}
								}

								if(join_expr_match)
								{
									void* output_tuple = produce_join_result(o, left_tuple, right_tuple);

									// next tuple in right region, mmap only if it is contained
									this_state->curr_right_offset = next_tuple_offset_for_interim_tuple_region(&(this_state->right_side_equal_tuples_batch->embed_regions[0]));
									if(contains_tuple_at_offset_in_interim_tuple_store(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def)))
										mmap_for_reading_tuple(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);

									return output_tuple;
								}
								else
								{
									// next tuple in right region, mmap only if it is contained
									this_state->curr_right_offset = next_tuple_offset_for_interim_tuple_region(&(this_state->right_side_equal_tuples_batch->embed_regions[0]));
									if(contains_tuple_at_offset_in_interim_tuple_store(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def)))
										mmap_for_reading_tuple(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
								}
							}

							// reset right side, start from beginning of this block
							next_right_block_offset = this_state->curr_right_offset;
							this_state->curr_right_offset = this_state->curr_right_block_offset;
							mmap_for_reading_tuple(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
							// above mmap is almost no-op, as it is in the same block

							// next tuple in left region, mmap only if it is contained
							this_state->curr_left_offset = next_tuple_offset_for_interim_tuple_region(&(this_state->left_side_equal_tuples_batch->embed_regions[0]));
							if(contains_tuple_at_offset_in_interim_tuple_store(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->curr_left_offset, &(this_state->left_tuple_def->size_def)))
								mmap_for_reading_tuple(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->curr_left_offset, &(this_state->left_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
						}

						// reset left side
						next_left_block_offset = this_state->curr_left_offset;
						this_state->curr_left_offset = this_state->curr_left_block_offset;
						mmap_for_reading_tuple(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->curr_left_offset, &(this_state->left_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
						// above mmap is almost no-op, as it is in the same block

						// next block in the right batch
						this_state->curr_right_block_offset = next_right_block_offset;
						this_state->curr_right_offset = next_right_block_offset;
						if(this_state->curr_right_offset < get_total_bytes_in_interim_tuple_store(this_state->right_side_equal_tuples_batch))
							mmap_for_reading_tuple(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
					}

					// reset right blocks to point to the first block, with the first offset
					this_state->curr_right_block_offset = 0;
					this_state->curr_right_offset = 0;
					mmap_for_reading_tuple(this_state->right_side_equal_tuples_batch, &(this_state->right_side_equal_tuples_batch->embed_regions[0]), this_state->curr_right_offset, &(this_state->right_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
					// above mmap might cost us, extra on only the last iteration of the outer most loop

					// next block in the left batch
					this_state->curr_left_block_offset = next_left_block_offset;
					this_state->curr_left_offset = next_left_block_offset;
					if(this_state->curr_left_offset < get_total_bytes_in_interim_tuple_store(this_state->left_side_equal_tuples_batch))
						mmap_for_reading_tuple(this_state->left_side_equal_tuples_batch, &(this_state->left_side_equal_tuples_batch->embed_regions[0]), this_state->curr_left_offset, &(this_state->left_tuple_def->size_def), o->desc->params.sort_merge_join.min_block_size);
				}

				// -- stage completed

				this_state->left_first_batch_size = 0;
				for(cy_uint i = 0; i < get_element_count_arraylist(&(this_state->left_side_equal_first_batch)); i++)
					free((void*) get_from_arraylist(&(this_state->left_side_equal_first_batch), i));
				remove_all_from_arraylist(&(this_state->left_side_equal_first_batch));
				this_state->right_first_batch_size = 0;
				for(cy_uint i = 0; i < get_element_count_arraylist(&(this_state->right_side_equal_first_batch)); i++)
					free((void*) get_from_arraylist(&(this_state->right_side_equal_first_batch), i));
				remove_all_from_arraylist(&(this_state->right_side_equal_first_batch));

				// both the batches have been completely exhausted, so unmap and reset to new size
				unmap_all_embed_regions_in_interim_tuple_store(this_state->left_side_equal_tuples_batch);
				unmap_all_embed_regions_in_interim_tuple_store(this_state->right_side_equal_tuples_batch);
				reinitialize_interim_tuple_store(this_state->left_side_equal_tuples_batch, UINT64_MAX); // UINT64_MAX, helps us save on ftruncate calls
				reinitialize_interim_tuple_store(this_state->right_side_equal_tuples_batch, UINT64_MAX);
			}

			continue;
		}
	}

	o->destroy_state(o);
	return NULL;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		if(this_state->left_input_operator != NULL)
			this_state->left_input_operator->destroy_state(this_state->left_input_operator);

		if(this_state->right_input_operator != NULL)
			this_state->right_input_operator->destroy_state(this_state->right_input_operator);

		if(this_state->left_tuple != NULL)
			free(this_state->left_tuple);

		if(this_state->right_tuple != NULL)
			free(this_state->right_tuple);

		if(this_state->left_tuple_key_datums != NULL)
			free(this_state->left_tuple_key_datums);

		if(this_state->right_tuple_key_datums != NULL)
			free(this_state->right_tuple_key_datums);

		for(cy_uint i = 0; i < get_element_count_arraylist(&(this_state->left_side_equal_first_batch)); i++)
			free((void*) get_from_arraylist(&(this_state->left_side_equal_first_batch), i));
		deinitialize_arraylist(&(this_state->left_side_equal_first_batch));

		for(cy_uint i = 0; i < get_element_count_arraylist(&(this_state->right_side_equal_first_batch)); i++)
			free((void*) get_from_arraylist(&(this_state->right_side_equal_first_batch), i));
		deinitialize_arraylist(&(this_state->right_side_equal_first_batch));

		if(this_state->left_side_first_tuple_key_datums != NULL)
			free(this_state->left_side_first_tuple_key_datums);

		if(this_state->right_side_first_tuple_key_datums != NULL)
			free(this_state->right_side_first_tuple_key_datums);

		if(this_state->left_side_equal_tuples_batch != NULL)
			delete_interim_tuple_store(this_state->left_side_equal_tuples_batch);

		if(this_state->right_side_equal_tuples_batch != NULL)
			delete_interim_tuple_store(this_state->right_side_equal_tuples_batch);

		free(this_state->left_key_dtis);
		free(this_state->right_key_dtis);

		free(this_state);
	}
	o->state = NULL;
}

void open_sort_merge_join_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->left_input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.sort_merge_join.left_input_operator_index);
	this_state->right_input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.sort_merge_join.right_input_operator_index);

	this_state->left_tuple_def = this_state->left_input_operator->desc->output_tuple_def;
	this_state->right_tuple_def = this_state->right_input_operator->desc->output_tuple_def;

	this_state->left_tuple = NULL;
	this_state->right_tuple = NULL;

	this_state->left_tuple_key_datums = malloc(o->desc->params.sort_merge_join.key_element_count * sizeof(datum));
	this_state->right_tuple_key_datums = malloc(o->desc->params.sort_merge_join.key_element_count * sizeof(datum));

	this_state->stage = 0;

	this_state->curr_left_first_batch_index = 0;
	this_state->curr_right_first_batch_index = 0;

	this_state->left_first_batch_size = 0;
	this_state->right_first_batch_size = 0;

	initialize_arraylist(&(this_state->left_side_equal_first_batch), 10);
	initialize_arraylist(&(this_state->right_side_equal_first_batch), 10);

	this_state->left_side_first_tuple_key_datums = malloc(o->desc->params.sort_merge_join.key_element_count * sizeof(datum));
	this_state->right_side_first_tuple_key_datums = malloc(o->desc->params.sort_merge_join.key_element_count * sizeof(datum));

	this_state->left_side_equal_tuples_batch = get_new_interim_tuple_store(o->desc->params.sort_merge_join.min_block_size);
	this_state->right_side_equal_tuples_batch = get_new_interim_tuple_store(o->desc->params.sort_merge_join.min_block_size);

	this_state->curr_left_block_offset = 0;
	this_state->curr_right_block_offset = 0;

	this_state->curr_left_offset = 0;
	this_state->curr_right_offset = 0;

	this_state->left_key_dtis = malloc(sizeof(data_type_info*) * o->desc->params.sort_merge_join.key_element_count);
	for(uint32_t j = 0; j < o->desc->params.sort_merge_join.key_element_count; j++)
		this_state->left_key_dtis[j] = get_type_info_for_element_from_tuple_def(this_state->left_input_operator->desc->output_tuple_def, o->desc->params.sort_merge_join.left_key_element_ids[j]);

	this_state->right_key_dtis = malloc(sizeof(data_type_info*) * o->desc->params.sort_merge_join.key_element_count);
	for(uint32_t j = 0; j < o->desc->params.sort_merge_join.key_element_count; j++)
		this_state->right_key_dtis[j] = get_type_info_for_element_from_tuple_def(this_state->right_input_operator->desc->output_tuple_def, o->desc->params.sort_merge_join.right_key_element_ids[j]);

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}