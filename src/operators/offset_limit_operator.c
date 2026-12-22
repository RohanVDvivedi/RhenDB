#include<rhendb/query_plan.h>
#include<rhendb/operator_error_codes.h>

#include<rhendb/function_compare.h>

#include<rhendb/tuples_down_counter.h>

typedef struct op_state op_state;
struct op_state
{
	operator* input_operator;

	unsigned int counters_inited:1;

	tuples_down_counter offset_counter;

	tuples_down_counter limit_counter;
};

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	if(!(this_state->counters_inited))
	{
		if(o->desc->params.offset_limit.offset_counter_expr != NULL)
		{
			int expr_error_code = 0;

			data_type_info* offset_dti = infer_projected_type_sql_expr_for_rhendb(o->desc->params.offset_limit.offset_counter_expr, o->desc->expr_eval_context, &expr_error_code);
			if(expr_error_code)
			{
				(*error_code) = COUNTER_INVALID_ERROR_IN_OPERATOR;
				o->destroy_state(o);
				return NULL;
			}

			projected_value offset_val = project_using_evaluate_sql_expr_for_rhendb(o->desc->params.offset_limit.offset_counter_expr, o->desc->expr_eval_context, offset_dti, &expr_error_code);
			if(expr_error_code)
			{
				(*error_code) = COUNTER_INVALID_ERROR_IN_OPERATOR;
				o->destroy_state(o);
				return NULL;
			}

			if(compare_datum_rhendb(&(offset_val.value), offset_dti, &((const datum){.uint_value = 0}), UINT_NON_NULLABLE[8], o->self_query_plan->desc->curr_tx) <= 0) // NULL or lesser than equal to 0, then start from beginning
				this_state->offset_counter = TUPLES_DOWN_COUNTER_ZERO;
			else if(compare_datum_rhendb(&(offset_val.value), offset_dti, &((const datum){.uint_value = UINT64_MAX}), UINT_NON_NULLABLE[8], o->self_query_plan->desc->curr_tx) >= 0) // too big of a number, taken as infinity
			{
				destroy_projected_value(offset_val);
				// so we produce nothing
				o->destroy_state(o);
				return NULL;
			}
			else
			{
				if(offset_dti->type == BIT_FIELD || offset_dti->type == UINT)
					this_state->offset_counter = TUPLES_DOWN_COUNTER_FIN(offset_val.value.uint_value);
				else if(offset_dti->type == INT)
					this_state->offset_counter = TUPLES_DOWN_COUNTER_FIN(offset_val.value.int_value);
				else if(offset_dti->type == LARGE_UINT)
					this_state->offset_counter = TUPLES_DOWN_COUNTER_FIN(offset_val.value.large_uint_value.limbs[0]);
				else if(offset_dti->type == LARGE_INT)
					this_state->offset_counter = TUPLES_DOWN_COUNTER_FIN(offset_val.value.large_int_value.raw_uint_value.limbs[0]);
			}

			destroy_projected_value(offset_val);
		}

		if(o->desc->params.offset_limit.limit_counter_expr != NULL)
		{
			int expr_error_code = 0;

			data_type_info* limit_dti = infer_projected_type_sql_expr_for_rhendb(o->desc->params.offset_limit.limit_counter_expr, o->desc->expr_eval_context, &expr_error_code);
			if(expr_error_code)
			{
				(*error_code) = COUNTER_INVALID_ERROR_IN_OPERATOR;
				o->destroy_state(o);
				return NULL;
			}

			projected_value limit_val = project_using_evaluate_sql_expr_for_rhendb(o->desc->params.offset_limit.limit_counter_expr, o->desc->expr_eval_context, limit_dti, &expr_error_code);
			if(expr_error_code)
			{
				(*error_code) = COUNTER_INVALID_ERROR_IN_OPERATOR;
				o->destroy_state(o);
				return NULL;
			}

			if(compare_datum_rhendb(&(limit_val.value), limit_dti, &((const datum){.uint_value = 0}), UINT_NON_NULLABLE[8], o->self_query_plan->desc->curr_tx) <= 0) // NULL or lesser than equal to 0, then start from beginning
			{
				destroy_projected_value(limit_val);
				// so we produce nothing
				o->destroy_state(o);
				return NULL;
			}
			else if(compare_datum_rhendb(&(limit_val.value), limit_dti, &((const datum){.uint_value = UINT64_MAX}), UINT_NON_NULLABLE[8], o->self_query_plan->desc->curr_tx) >= 0) // too big of a number, taken as infinity
				this_state->limit_counter = TUPLES_DOWN_COUNTER_INF;
			else
			{
				if(limit_dti->type == BIT_FIELD || limit_dti->type == UINT)
					this_state->limit_counter = TUPLES_DOWN_COUNTER_FIN(limit_val.value.uint_value);
				else if(limit_dti->type == INT)
					this_state->limit_counter = TUPLES_DOWN_COUNTER_FIN(limit_val.value.int_value);
				else if(limit_dti->type == LARGE_UINT)
					this_state->limit_counter = TUPLES_DOWN_COUNTER_FIN(limit_val.value.large_uint_value.limbs[0]);
				else if(limit_dti->type == LARGE_INT)
					this_state->limit_counter = TUPLES_DOWN_COUNTER_FIN(limit_val.value.large_int_value.raw_uint_value.limbs[0]);
			}

			destroy_projected_value(limit_val);
		}

		this_state->counters_inited = 1;
	}

	while(can_decrement_tuples_down_counter(&(this_state->offset_counter)))
	{
		void* tuple = this_state->input_operator->next_tuple(this_state->input_operator, error_code);
		if(tuple == NULL)
		{
			o->destroy_state(o);
			return NULL;
		}
		free(tuple);
		decrement_tuples_down_counter(&(this_state->offset_counter));
	}

	if(!can_decrement_tuples_down_counter(&(this_state->limit_counter)))
	{
		o->destroy_state(o);
		return NULL;
	}

	void* tuple = this_state->input_operator->next_tuple(this_state->input_operator, error_code);
	if(tuple == NULL)
	{
		o->destroy_state(o);
		return NULL;
	}
	decrement_tuples_down_counter(&(this_state->limit_counter));
	return tuple;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		this_state->input_operator->destroy_state(this_state->input_operator);

		free(this_state);
	}
	o->state = NULL;
}

void open_offset_limit_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.offset_limit.input_operator_index);
	this_state->counters_inited = 0;
	this_state->offset_counter = TUPLES_DOWN_COUNTER_ZERO;
	this_state->limit_counter = TUPLES_DOWN_COUNTER_INF;

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}