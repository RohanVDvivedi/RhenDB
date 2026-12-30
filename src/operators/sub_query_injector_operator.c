#include<rhendb/query_plan.h>

typedef struct op_state op_state;
struct op_state
{
	operator* left_input_operator;

	query_plan* right_sub_query_plan;

	const tuple_def* left_tuple_def;
	const tuple_def* right_tuple_def;

	void* left_tuple; // current left tuple

	unsigned int did_left_tuple_ever_matched:1;
};

// when has_left_input_operator_index = 0, outputs right side tuples directly
static void* next_tuple1(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	if(this_state->right_sub_query_plan == NULL)
		this_state->right_sub_query_plan = get_new_query_plan(o->desc->params.sub_query_injector.sub_query_qpd);

	// get right side tuple from plan, and return it
	void* right_tuple = next_tuple_from_query_plan(this_state->right_sub_query_plan, error_code);
	if(right_tuple == NULL) // if scan ended exit this loop
	{
		o->destroy_state(o);
		return NULL;
	}

	return right_tuple;
}

// useful when has_left_input_operator_index = 1
static void* produce_join_result(operator* o, const void* left_tuple, const void* right_tuple)
{
	op_state* this_state = o->state;

	void* output_tuple = malloc(get_maximum_tuple_size(o->desc->output_tuple_def));
	init_tuple(o->desc->output_tuple_def, output_tuple);

	if(left_tuple)
	{
		const data_type_info* dti_temp;
		datum left_datum;
		get_value_from_element_from_tuple(&left_datum, &dti_temp, this_state->left_input_operator->desc->output_tuple_def, SELF, left_tuple);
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

// when has_left_input_operator_index = 1, sets left tuple in expr context, outputs right side tuples per left side tuple
static void* next_tuple2(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	while(1)
	{
		if(this_state->left_tuple == NULL)
		{
			// get the left side tuple
			this_state->left_tuple = this_state->left_input_operator->next_tuple(this_state->left_input_operator, error_code);
			if(this_state->left_tuple == NULL) 
			{
				o->destroy_state(o);
				return NULL;
			}
			this_state->did_left_tuple_ever_matched = 0;

			// set it in the expr_eval_context
			set_input_tuples_in_context_for_rhendb_v(o->desc->expr_eval_context, 1, this_state->left_tuple);

			// create right side sub plan
			this_state->right_sub_query_plan = get_new_query_plan(o->desc->params.sub_query_injector.sub_query_qpd);
		}

		// get right side tuple from plan, and return it
		void* right_tuple = next_tuple_from_query_plan(this_state->right_sub_query_plan, error_code);
		if(right_tuple == NULL) // if scan ended exit this loop
		{
			if(*error_code)
			{
				o->destroy_state(o);
				return NULL;
			}
			else
			{
				void* output_tuple = NULL;
				if(this_state->did_left_tuple_ever_matched == 0) // if left tuple never got a match we produce it never the less so a later selection operator can make it act like PRESERVE_NONE or PRESERVE_LEFT lateral joins
					output_tuple = produce_join_result(o, this_state->left_tuple, NULL);

				free(this_state->left_tuple);
				this_state->left_tuple = NULL;
				this_state->did_left_tuple_ever_matched = 0;

				destroy_query_plan(this_state->right_sub_query_plan);
				this_state->right_sub_query_plan = NULL;

				if(output_tuple != NULL)
					return output_tuple;

				continue;
			}
		}

		this_state->did_left_tuple_ever_matched = 1;
		void* output_tuple = produce_join_result(o, this_state->left_tuple, right_tuple);
		free(right_tuple);
		return output_tuple;
	}

	return NULL;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		if(this_state->left_tuple != NULL)
			free(this_state->left_tuple);

		if(this_state->left_input_operator != NULL)
			this_state->left_input_operator->destroy_state(this_state->left_input_operator);

		if(this_state->right_sub_query_plan != NULL)
			destroy_query_plan(this_state->right_sub_query_plan);

		free(this_state);
	}
	o->state = NULL;
}

void open_sub_query_injector_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->left_input_operator = NULL;
	this_state->right_sub_query_plan = NULL;
	this_state->left_tuple_def = NULL;
	this_state->right_tuple_def = o->desc->params.sub_query_injector.sub_query_qpd->output_tuple_def;
	this_state->left_tuple = NULL;
	this_state->did_left_tuple_ever_matched = 0;

	if(o->desc->params.sub_query_injector.has_left_input_operator_index)
	{
		this_state->left_input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.sub_query_injector.left_input_operator_index);
		this_state->left_tuple_def = this_state->left_input_operator->desc->output_tuple_def;
	}

	o->next_tuple = (o->desc->params.sub_query_injector.has_left_input_operator_index) ? next_tuple2 : next_tuple1;
	o->destroy_state = destroy_state;
}