#include<rhendb/query_plan.h>

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	operator* input_operator = o->state;

	void* tuple = NULL;
	while(tuple == NULL)
	{
		tuple = input_operator->next_tuple(input_operator, error_code);
		if(tuple == NULL)
		{
			o->destroy_state(o);
			break;
		}

		int has_some_filter_pos_NULL_or_absent = 0;
		for(uint32_t i = 0; i < o->desc->params.filter_NULLs_and_absentees.filter_positions_count && has_some_filter_pos_NULL_or_absent == 0; i++)
		{
			datum uval;
			const data_type_info* dti_temp;
			if(!get_value_from_element_from_tuple(&uval, &dti_temp, o->desc->output_tuple_def, o->desc->params.filter_NULLs_and_absentees.filter_positions[i], tuple) || is_datum_NULL(&uval))
				has_some_filter_pos_NULL_or_absent = 1;
		}

		// does not have has_some_filter_pos_NULL_or_absent, return this tuple
		if(!has_some_filter_pos_NULL_or_absent)
			break;

		// redo getting the tuple, after freeing this one
		free(tuple);
		tuple = NULL;
	}

	return tuple;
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

void open_filter_NULLs_and_absentees_operator(operator* o)
{
	o->state = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.filter_NULLs_and_absentees.input_operator_index);
	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}