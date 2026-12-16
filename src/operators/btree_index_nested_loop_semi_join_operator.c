#include<rhendb/query_plan.h>
#include<rhendb/operator_error_codes.h>

#include<rhendb/expression_evaluator.h>

#include<rhendb/join_type.h>

typedef struct op_state op_state;
struct op_state
{
	operator* left_input_operator; // non-NULL until it dies

	query_plan* curr_right_index_scan;

	const tuple_def* left_tuple_def;

	void* left_tuple; // if NULL, fetch the left tuple and start the next scan for this tuple
	unsigned int curr_left_matched:1;
};

static int has_any_key_datum_NULL(const void* tuple, const tuple_def* tpl_d, const positional_accessor* key_element_ids, uint32_t key_element_count)
{
	for(uint32_t i = 0; i < key_element_count; i++)
	{
		datum uval;
		const data_type_info* dti_temp;
		if(!get_value_from_element_from_tuple(&uval, &dti_temp, tpl_d, key_element_ids[i], tuple) || is_datum_NULL(&uval))
			return 1;
	}
	return 0;
}

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	while(1)
	{
		if(this_state->left_tuple == NULL)
		{
			// get left side tuple first
			this_state->left_tuple = this_state->left_input_operator->next_tuple(this_state->left_input_operator, error_code);
			if(this_state->left_tuple == NULL)
			{
				o->destroy_state(o);
				return NULL;
			}
			this_state->curr_left_matched = 0;

			// set it in the first operator descriptor that has to be btree_index scan in the right side scan
			operator_desc* right_index_scan_operator_descriptor = (operator_desc*) get_from_front_of_arraylist(&(o->desc->params.btree_index_nested_loop_semi_join.btree_index_lookup_qpd->operator_descriptors), 0);

			// if left_tuple has keys that become NULL, we skip this tuple right away
			if(has_any_key_datum_NULL(this_state->left_tuple, this_state->left_tuple_def, (const positional_accessor*) right_index_scan_operator_descriptor->params.btree_index_scan.conditions.start_from_key_pos, right_index_scan_operator_descriptor->params.btree_index_scan.conditions.start_from_key_element_count)
			|| has_any_key_datum_NULL(this_state->left_tuple, this_state->left_tuple_def, (const positional_accessor*) right_index_scan_operator_descriptor->params.btree_index_scan.conditions.last_until_key_pos, right_index_scan_operator_descriptor->params.btree_index_scan.conditions.last_until_key_element_count))
			{
				void* output_tuple = NULL;
				if(DOES_PRODUCE_UN_MATCHED_LEFT_TUPLES(o->desc->params.btree_index_nested_loop_semi_join.stype))
				{
					output_tuple = this_state->left_tuple;
					this_state->left_tuple = NULL;
				}

				if(this_state->left_tuple != NULL)
				{
					free(this_state->left_tuple);
					this_state->left_tuple = NULL;
				}

				if(output_tuple != NULL)
					return output_tuple;

				continue;
			}

			right_index_scan_operator_descriptor->params.btree_index_scan.conditions.start_from_key_tuple = this_state->left_tuple;
			right_index_scan_operator_descriptor->params.btree_index_scan.conditions.last_until_key_tuple = this_state->left_tuple;

			this_state->curr_right_index_scan = get_new_query_plan(o->desc->params.btree_index_nested_loop_semi_join.btree_index_lookup_qpd);
		}

		while(this_state->curr_left_matched == 0)
		{
			// get right side tuple from scan query
			void* right_tuple = next_tuple_from_query_plan(this_state->curr_right_index_scan, error_code);
			if(*error_code)
			{
				o->destroy_state(o);
				return NULL;
			}
			if(right_tuple == NULL) // if scan ended exit this loop
				break;

			// check if it passes the join_expr
			int join_expr_match = 1;
			if(o->desc->params.btree_index_nested_loop_semi_join.join_expr != NULL)
			{
				set_input_tuples_in_context_for_rhendb_v(o->desc->expr_eval_context, 2, this_state->left_tuple, right_tuple);

				int expr_error_code = 0;
				join_expr_match = select_using_evaluate_sql_expr_for_rhendb(o->desc->params.btree_index_nested_loop_semi_join.join_expr, o->desc->expr_eval_context, &expr_error_code);
				if(expr_error_code)
				{
					free(right_tuple);
					(*error_code) = EXPRESSION_ERRORED_IN_OPERATOR;
					o->destroy_state(o);
					return NULL;
				}
			}

			// if success, mark that the left tuple just matched
			if(join_expr_match)
				this_state->curr_left_matched = 1;

			// free up the right side tuple no longer needed
			free(right_tuple);
		}

		// right index scan completed free it
		destroy_query_plan(this_state->curr_right_index_scan);
		this_state->curr_right_index_scan = NULL;

		{
			void* output_tuple = NULL;
			if(this_state->curr_left_matched)
			{
				if(DOES_PRODUCE_MATCHED_LEFT_TUPLES(o->desc->params.btree_index_nested_loop_semi_join.stype))
				{
					output_tuple = this_state->left_tuple;
					this_state->left_tuple = NULL;
				}
			}
			else
			{
				if(DOES_PRODUCE_UN_MATCHED_LEFT_TUPLES(o->desc->params.btree_index_nested_loop_semi_join.stype))
				{
					output_tuple = this_state->left_tuple;
					this_state->left_tuple = NULL;
				}
			}

			// if left tuple is still non-null make it NULL
			if(this_state->left_tuple != NULL)
			{
				free(this_state->left_tuple);
				this_state->left_tuple = NULL;
			}
			this_state->curr_left_matched = 0;

			// if there was a final output tuple generated, return it
			if(output_tuple != NULL)
				return output_tuple;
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

		// set it in the first operator descriptor that has to be btree_index scan in the right side scan
		operator_desc* right_index_scan_operator_descriptor = (operator_desc*) get_from_front_of_arraylist(&(o->desc->params.btree_index_nested_loop_semi_join.btree_index_lookup_qpd->operator_descriptors), 0);
		right_index_scan_operator_descriptor->params.btree_index_scan.conditions.start_from_key_tuple = DUMMY_KEY_TUPLE;
		right_index_scan_operator_descriptor->params.btree_index_scan.conditions.last_until_key_tuple = DUMMY_KEY_TUPLE;

		if(this_state->left_input_operator != NULL)
			this_state->left_input_operator->destroy_state(this_state->left_input_operator);

		if(this_state->curr_right_index_scan != NULL)
			destroy_query_plan(this_state->curr_right_index_scan);

		if(this_state->left_tuple != NULL)
			free(this_state->left_tuple);

		free(this_state);
	}
	o->state = NULL;
}

void open_btree_index_nested_loop_semi_join_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->left_input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.btree_index_nested_loop_semi_join.left_input_operator_index);

	this_state->curr_right_index_scan = NULL;

	this_state->left_tuple_def = this_state->left_input_operator->desc->output_tuple_def;

	this_state->left_tuple = NULL;
	this_state->curr_left_matched = 0;

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}