#ifndef AGGREGATE_FUNCTIONS_H
#define AGGREGATE_FUNCTIONS_H

#include<tuplestore/data_type_info.h>
#include<tuplestore/datum.h>

#include<rhendb/transaction.h>

typedef struct aggregate_function aggregate_function;
struct aggregate_function
{
	const void* context_p;

	// returns 0 on failure
	int (*process_input)(const aggregate_function* af_p, void** state_p, const datum inputs[]);

	// returns 0 on failure
	int (*produce_output)(const aggregate_function* af_p, datum* output, void** state_p);

	// destroys state object, must be NO-OP if NULL
	// this function will set the state to NULL, so this function stays idempotent
	void (*destroy_state)(const aggregate_function* af_p, void** state_p);

	// destroys this object
	// must not be called again
	void (*destroy_aggregate_function)(aggregate_function* af_p);

	// single value storing the type_info for the aggregate_function's output
	const data_type_info* output_type_info;

	// number of buffers from bufferpool required for the execution of the function for its inputs
	// per live state of this aggregate_function
	uint64_t buffers_resource_count;

	// number of elements in input_type_infos[]
	uint32_t input_type_infos_count;

	// type_infos for the elements that go in as input to the process_input() function
	const data_type_info* input_type_infos[];
};

#define size_of_aggregate_function(input_params_count) (sizeof(aggregate_function) + ((input_params_count) * sizeof(data_type_info*)))

/*
	usage guide (not exactly C)

	void* state = NULLl;
	datum ouput = (*NULL_DATUM); // not necessary

	af_p->process_input(af_p, &state, inputs_array_0[]);
	af_p->process_input(af_p, &state, inputs_array_1[]);
	af_p->process_input(af_p, &state, inputs_array_2[]);
	af_p->process_input(af_p, &state, inputs_array_3[]);
	.
	.
	.
->	af_p->produce_output(af_p, &output, state);            // must be called after you want aggregate results if a set of rows you have already input
	af_p->process_input(af_p, &state, inputs_array_2[]);   // this new call invalidates/frees the datum output of the prior produce_output() call
	af_p->process_input(af_p, &state, inputs_array_3[]);
	.
	.
	.
->	af_p->produce_output(af_p, &output, state);            // the ability to make multiple produce_output() calls, allows us to get running aggregate results, and do things like window functions

	// give output to the expecting user

	af_p->destroy_state(af_p, state); // destroy state always at the last, destroys/frees/invalidates the datum output also
*/

// behaves like row_number, if you pass it self
aggregate_function* get_count_aggregate_function(const data_type_info* input_type_info);

aggregate_function* get_min_max_aggregate_function(transaction* tx, const data_type_info* input_type_info, int is_min);

// remember rank starts with 0
// ranks in only only if the input is sorted, more beneficial as window function, else each different input is at new rank starting 0
aggregate_function* get_rank_aggregate_function(transaction* tx, const data_type_info* input_type_info, int is_dense);

aggregate_function* get_sum_aggregate_function(transaction* tx, const data_type_info* input_type_info);

#include<cutlery/dstring.h>

// pointing to dstrings are generated from these dstrings and you will own the prefix, delimeter and suffix
aggregate_function* get_concat_aggregate_function(transaction* tx, const data_type_info* input_type_info, const dstring prefix, const dstring delimeter, const dstring suffix);

aggregate_function* get_gcd_aggregate_function(const data_type_info* input_type_info);

// it uses either is_and OR is_or and if both are unset it is XOR function
aggregate_function* get_bitwise_aggregate_function(const data_type_info* input_type_info, int is_and, int is_or);

// it uses either is_and OR is_or and if both are unset it is XOR function
aggregate_function* get_logical_aggregate_function(const data_type_info* input_type_info, int is_and, int is_or);

// aggregates all data into jsonb
aggregate_function* get_jsonb_aggregate_function(transaction* tx, const data_type_info* input_type_info);

static inline uint64_t get_max_buffers_count_for_all_aggregate_functions(uint32_t rfs_count, aggregate_function const * const * rfs_p)
{
	uint64_t buffers_resource_count = 0;
	for(uint32_t i = 0; i < rfs_count; i++)
		buffers_resource_count = max(buffers_resource_count, rfs_p[i]->buffers_resource_count);
	return buffers_resource_count;
}

#endif