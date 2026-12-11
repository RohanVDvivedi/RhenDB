#include<rhendb/rhendb.h>

#include<rhendb/transaction.h>
#include<rhendb/query_plan_descriptor.h>
#include<rhendb/query_plan.h>

#include<test_dataset_tuple_def.h>
#include<test_dataset_2_tuple_def.h>

#include<cutlery/stream_for_file_descriptor.h>
#include<cutlery/stream_for_dstring.h>

#include<string.h>
#include<stdio.h>
#include<stdlib.h>
#include<unistd.h>
#include<signal.h>
#include<fcntl.h>

#define USERS_COUNT 10

uint32_t left_inputs[] = {1,5,5,17,7,3,17,1,7,5,11,16,15,16,17};

uint32_t right_inputs[] = {1,2,2,3,4,5,5,8,17,19,16,19,20,20};

#define BUFFER_SIZE 300

uint32_t left_index = 0;
void* left_generator(void* generator_context, const tuple_def* generator_tuple_def)
{
	if(left_index >= sizeof(left_inputs)/sizeof(uint32_t))
		return NULL;

	void* generated = malloc(BUFFER_SIZE);
	construct_record(generated, left_inputs[left_index], 0, NULL);
	left_index++;

	return generated;
}

uint32_t right_index = 0;
void* right_generator(void* generator_context, const tuple_def* generator_tuple_def)
{
	if(right_index >= sizeof(right_inputs)/sizeof(uint32_t))
		return NULL;

	void* generated = malloc(BUFFER_SIZE);
	construct_record(generated, right_inputs[right_index], 0, NULL);
	right_index++;

	return generated;
}

#define SMALLEST_RUN_SIZE              (1 * 1024 * 1024)
#define N_WAY_SORT                     16

#define MIN_PART_SIZE (1024 * 1024)

int main(int argc, char** argv)
{
	stream rs, ws;
	initialize_stream_for_fd(&rs, 0);
	initialize_stream_for_fd(&ws, 1);

	rhendb rdb;
	initialize_rhendb(&rdb, "./test.db",
		8,
		8192, 16, 128 * 1024 * 1024 / 4096, 32 * 1024 * 1024 / 512,
			10000ULL, 100000ULL,
			10000000ULL,
		8192,
			10000000ULL,
		USERS_COUNT);
	printf("database initialized\n\n");

	initialize_tuple_defs();
	initialize_tuple_defs2();

	transaction tx;
	initialize_transaction(&tx, &rdb);

	query_plan_desc* qpd = get_new_query_plan_descriptor(&tx, NULL);

	{
		operator_desc* left = insert_generator_operator_descriptor(qpd, left_generator, NULL, &record_def);

		operator_desc* right = insert_generator_operator_descriptor(qpd, right_generator, NULL, &record_def);

		operator_desc* set_ops = insert_hash_set_ops_operator_descriptor(qpd, left, right, INTERSECT_ALL, MIN_PART_SIZE);

		operator_desc* sorted_result = insert_sort_operator_descriptor(qpd, TUPLES_DOWN_COUNTER_INF, set_ops, 1, (positional_accessor[1]){SELF}, (compare_direction[1]){ASC}, N_WAY_SORT, SMALLEST_RUN_SIZE);
	}

	query_plan* qp = get_new_query_plan(qpd);
	left_index = 0;
	right_index = 0;

	while(1)
	{
		int error_code = 0;
		void* tuple = next_tuple_from_query_plan(qp, &error_code);
		if(tuple == NULL)
			break;
		print_tuple(tuple, qp->desc->output_tuple_def);
		free(tuple);
	}

	destroy_query_plan(qp);

	destroy_query_plan_descriptor(qpd);

	deinitialize_transaction(&tx);

	deinitialize_tuple_defs();
	deinitialize_tuple_defs2();

	deinitialize_rhendb(&rdb);

	printf("TEST COMPLETED\n");

	return 0;
}