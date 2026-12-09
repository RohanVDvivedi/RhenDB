#include<rhendb/query_plan.h>
#include<rhendb/operator_error_codes.h>

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	operator* input_operator = o->state;

	void* tuple = input_operator->next_tuple(input_operator, error_code);
	if(tuple == NULL)
	{
		o->destroy_state(o);
		return NULL;
	}

	void* output_tuple = malloc(get_maximum_tuple_size(o->desc->output_tuple_def));
	init_tuple(o->desc->output_tuple_def, output_tuple);

	{
		datum output_uval;
		const data_type_info* dti_temp;
		if(!get_value_from_element_from_tuple(&output_uval, &dti_temp, input_operator->desc->output_tuple_def, *(o->desc->params.scalar_projection.scalar_pos), tuple))
			output_uval = (*NULL_DATUM);
		set_element_in_tuple(o->desc->output_tuple_def, SELF, output_tuple, &output_uval, UINT32_MAX);
	}

	free(tuple);
	output_tuple = realloc(output_tuple, get_tuple_size(o->desc->output_tuple_def, output_tuple));
	return output_tuple;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		operator* input_operator = o->state;

		input_operator->destroy_state(input_operator);
	}
	o->state = NULL;
}

void open_scalar_projection_operator(operator* o)
{
	o->state = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.scalar_projection.input_operator_index);
	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}