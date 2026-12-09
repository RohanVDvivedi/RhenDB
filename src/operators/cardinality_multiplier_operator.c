#include<rhendb/query_plan.h>
#include<rhendb/operator_error_codes.h>

typedef struct op_state op_state;
struct op_state
{
	operator* input_operator;

	// current tuple
	void* tuple;

	// current cardinality that tuple needs to be output-ed
	const data_type_info* pending_cardinality_type_info;
	datum pending_cardinality_value;
};

// returns true only for positive and non-NULL values
static int can_decrement_cardinality(operator* o);

// works only if the pending_cardinality_value can be decremented
static void do_decrement_cardinality(operator* o);

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	operator* input_operator = o->state;

	while(1)
	{
		void* tuple = input_operator->next_tuple(input_operator, error_code);
		if(tuple == NULL)
		{
			o->destroy_state(o);
			return NULL;
		}

		// your logic
	}

	return NULL;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		if(this_state->input_operator != NULL)
			this_state->input_operator->destroy_state(this_state->input_operator);

		if(this_state->tuple != NULL)
			free(this_state->tuple);
	}
	o->state = NULL;
}

void open_cardinality_multiplier_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.cardinality_multiplier.input_operator_index);
	this_state->tuple = NULL;
	this_state->pending_cardinality_type_info = NULL;
	this_state->pending_cardinality_value = (*NULL_DATUM);

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}