#include<rhendb/aggregate_functions.h>

#include<rhendb/rhendb.h>

#include<rhendb/function_compare.h>

#include<tuplelargetypes/common_extended.h>

#include<tuplestore/tuple_def.h>
#include<tuplestore/tuple.h>

#include<stdlib.h>
#include<string.h>

typedef struct rank_state rank_state;
struct rank_state
{
	datum last_value;
	void* memory;
	uint32_t capacity;

	uint64_t last_value_count; // this is the cardinality of last_value, if dense the last_value_rank is incremented by this value

	uint64_t last_value_rank; // rank of the last value
};

static rank_state create_rank_state()
{
	return (rank_state) {
		.last_value = (*NULL_DATUM),
		.memory = NULL,
		.capacity = 0,
		.last_value_count = 0,
		.last_value_rank = 0,
	};
}

static void replace_rank_state(rank_state* rs, const datum* val, const data_type_info* dti)
{
	if(is_datum_NULL(val))
	{
		rs->last_value = (*NULL_DATUM);
		return;
	}

	switch(dti->type)
	{
		default :
		{
			rs->last_value = (*val);
			break;
		}
		case STRING :
		case BINARY :
		{
			if(rs->capacity < val->string_or_binary_size)
			{
				rs->capacity = val->string_or_binary_size;
				rs->memory = realloc(rs->memory, val->string_or_binary_size);
			}

			memmove(rs->memory, val->string_or_binary_value, val->string_or_binary_size);

			rs->last_value = (datum){.string_or_binary_value = rs->memory, .string_or_binary_size = val->string_or_binary_size};
			break;
		}
		case ARRAY :
		{
			uint32_t array_memory_size = get_size_for_type_info(dti, val->array_value);

			if(rs->capacity < array_memory_size)
			{
				rs->capacity = array_memory_size;
				rs->memory = realloc(rs->memory, array_memory_size);
			}

			memmove(rs->memory, val->array_value, array_memory_size);

			rs->last_value = (datum){.array_value = rs->memory};
			break;
		}
		case TUPLE :
		{
			uint32_t tuple_size = get_size_for_type_info(dti, val->tuple_value);

			if(rs->capacity < tuple_size)
			{
				rs->capacity = tuple_size;
				rs->memory = realloc(rs->memory, tuple_size);
			}

			memmove(rs->memory, val->tuple_value, tuple_size);

			rs->last_value = (datum){.tuple_value = rs->memory};
			break;
		}
	}
}

static void destroy_rank_state(rank_state* rs)
{
	if(rs->memory)
		free(rs->memory);
	rs->last_value = (*NULL_DATUM);
	rs->memory = NULL;
	rs->capacity = 0;
	rs->last_value_count = 0;
	rs->last_value_rank = 0;
}

typedef struct rank_context rank_context;
struct rank_context
{
	transaction* tx;
	unsigned int is_dense:1;
};

static int process_input(const aggregate_function* af_p, void** state_p, const datum inputs[])
{
	if((*state_p) == NULL)
	{
		(*state_p) = malloc(sizeof(rank_state));
		**((rank_state**)state_p) = create_rank_state();
	}

	// process only if input is not NULL_DATUM
	if(!is_datum_NULL(&(inputs[0])))
	{
		if(is_datum_NULL(&((*((rank_state**)state_p))->last_value)))
		{
			(*((rank_state**)state_p))->last_value_count = 1;
			(*((rank_state**)state_p))->last_value_rank = 0;
		}
		else
		{
			int compare = compare_datum_rhendb(&((*((rank_state**)state_p))->last_value), af_p->output_type_info, &(inputs[0]), af_p->input_type_infos[0], ((rank_context*)(af_p->context_p))->tx);

			if(compare == 0)
			{
				(*((rank_state**)state_p))->last_value_count++;
			}
			else
			{
				replace_rank_state(*((rank_state**)state_p), &(inputs[0]), af_p->output_type_info);

				if(((rank_context*)(af_p->context_p))->is_dense)
					(*((rank_state**)state_p))->last_value_rank++;
				else
					(*((rank_state**)state_p))->last_value_rank += (*((rank_state**)state_p))->last_value_count;

				(*((rank_state**)state_p))->last_value_count = 1;
			}
		}
	}

	return 1;
}

static int produce_output(const aggregate_function* af_p, datum* output, void** state_p)
{
	(*output) = (*NULL_DATUM);

	if((*state_p) != NULL)
		(*output) = (datum){.uint_value = (*((rank_state**)state_p))->last_value_rank};

	return 1;
}

static void destroy_state(const aggregate_function* af_p, void** state_p)
{
	// NOP if the state_p is already NULL
	if((*state_p) == NULL)
		return;

	destroy_rank_state(*((rank_state**)state_p));

	free(*state_p);
	(*state_p) = NULL;
}

static void destroy_aggregate_function(aggregate_function* af_p)
{
	// if a new output_tuple_info was allocated to make it nullable then free it
	if(af_p->output_type_info != af_p->input_type_infos[0])
		free((void*)af_p->output_type_info);

	free((void*)af_p->context_p);
	free(af_p);
}

aggregate_function* get_rank_aggregate_function(transaction* tx, const data_type_info* input_type_info, int is_dense)
{
	aggregate_function* af_p = malloc(size_of_aggregate_function(1));

	// context stores persistent_rage_engine here, for this aggregate function
	af_p->context_p = malloc(sizeof(rank_context));
	((rank_context*)(af_p->context_p))->tx = tx;
	((rank_context*)(af_p->context_p))->is_dense = is_dense;

	af_p->process_input = process_input;

	af_p->produce_output = produce_output;

	af_p->destroy_state = destroy_state;

	af_p->destroy_aggregate_function = destroy_aggregate_function;

	af_p->output_type_info = UINT_NULLABLE[8];

	af_p->buffers_resource_count = has_extended_type_info(input_type_info, PERSISTENT_EXT_SUB_TYPE) * 2; // we may need to compare any 2 extended types

	af_p->input_type_infos_count = 1;
	af_p->input_type_infos[0] = input_type_info;

	return af_p;
}