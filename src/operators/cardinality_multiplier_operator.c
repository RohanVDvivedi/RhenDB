#include<rhendb/query_plan.h>
#include<rhendb/operator_error_codes.h>

typedef struct op_state op_state;
struct op_state
{
	operator* input_operator;

	// current tuple
	void* tuple;

	uint32_t tuple_size;

	// current cardinality that tuple needs to be output-ed
	const data_type_info* pending_cardinality_type_info;
	datum pending_cardinality_value;
};

// returns true only for positive and non-NULL values
static int can_decrement_cardinality(operator* o)
{
	op_state* this_state = o->state;

	if(is_datum_NULL(&(this_state->pending_cardinality_value)))
		return 0;

	switch(this_state->pending_cardinality_type_info->type)
	{
		case BIT_FIELD :
			return this_state->pending_cardinality_value.bit_field_value > 0;
		case UINT :
			return this_state->pending_cardinality_value.uint_value > 0;
		case INT :
			return this_state->pending_cardinality_value.int_value > 0;
		case LARGE_UINT:
			return compare_uint256(this_state->pending_cardinality_value.large_uint_value, get_uint256(0)) > 0;
		case LARGE_INT:
			return compare_int256(this_state->pending_cardinality_value.large_int_value, get_int256(0)) > 0;
		default :
			return 0;
	}
}

// call this function only if the baove one succeeds
static void do_decrement_cardinality(operator* o)
{
	op_state* this_state = o->state;

	switch(this_state->pending_cardinality_type_info->type)
	{
		case BIT_FIELD :
			this_state->pending_cardinality_value.bit_field_value--;
			break;
		case UINT :
			this_state->pending_cardinality_value.uint_value--;
			break;
		case INT :
			this_state->pending_cardinality_value.int_value--;
			break;
		case LARGE_UINT:
			sub_uint256(&(this_state->pending_cardinality_value.large_uint_value), this_state->pending_cardinality_value.large_uint_value, get_uint256(1));
			break;
		case LARGE_INT:
			sub_int256(&(this_state->pending_cardinality_value.large_int_value), this_state->pending_cardinality_value.large_int_value, get_int256(1));
			break;
		default :
			break;
	}
}

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	while(1)
	{
		if(this_state->tuple == NULL)
		{
			this_state->tuple = this_state->input_operator->next_tuple(this_state->input_operator, error_code);
			if(this_state->tuple == NULL)
			{
				o->destroy_state(o);
				return NULL;
			}

			if(!get_value_from_element_from_tuple(&(this_state->pending_cardinality_value), &(this_state->pending_cardinality_type_info), o->desc->output_tuple_def, *(o->desc->params.cardinality_multiplier.card_mul_pos), this_state->tuple))
				this_state->pending_cardinality_value = (*NULL_DATUM);
		}

		while(can_decrement_cardinality(o))
		{
			do_decrement_cardinality(o);

			if(can_decrement_cardinality(o)) // if next produce of this tuple will be required, clone it
			{
				if(this_state->tuple_size == 0)
					this_state->tuple_size = get_tuple_size(o->desc->output_tuple_def, this_state->tuple);
				void* cloned_tuple = malloc(this_state->tuple_size);
				memmove(cloned_tuple, this_state->tuple, this_state->tuple_size);
				return cloned_tuple;
			}
			else // else return it and set the this_state->tuple to NULL
			{
				void* shallow_cloned_tuple = this_state->tuple;
				this_state->tuple = NULL;
				this_state->tuple_size = 0;
				return shallow_cloned_tuple;
			}
		}

		free(this_state->tuple);
		this_state->tuple = NULL;
		this_state->tuple_size = 0;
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

		free(this_state);
	}
	o->state = NULL;
}

void open_cardinality_multiplier_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.cardinality_multiplier.input_operator_index);
	this_state->tuple = NULL;
	this_state->tuple_size = 0;
	this_state->pending_cardinality_type_info = NULL;
	this_state->pending_cardinality_value = (*NULL_DATUM);

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}