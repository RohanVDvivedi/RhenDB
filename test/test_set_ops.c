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

#define UNION_ALL_EXPR      "(agg_0 + agg_1)"
#define UNION_DISTINCT_EXPR "(agg_0 + agg_1) > 0"

#define INTERSECT_ALL_EXPR      "case when (agg_0 < agg_1) then agg_0 else agg_1 end"
#define INTERSECT_DISTINCT_EXPR "(case when (agg_0 < agg_1) then agg_0 else agg_1 end) > 0"

#define EXCEPT_ALL_EXPR      "case when (agg_0 > agg_1) then cast(agg_0 - agg_1 as big int) else cast(0 as big int) end"
#define EXCEPT_DISTINCT_EXPR "case when (agg_0 > 0 and agg_1 = 0) then 1 else 0 end"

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

	sql* set_op_expr_sql = NULL;
	{
		stream strm;
		initialize_dstring_stream(&strm, &get_dstring_pointing_to_literal_cstring(UNION_ALL_EXPR));
		int error = 0;
		set_op_expr_sql = parse_sql(&strm, &error);
		if(error || set_op_expr_sql->type != EXPR)
		{
			printf("ERROR PARSING SQL %s\n", (((!error) && set_op_expr_sql->type == EXPR) ? "EXPR" : "not EXPR"));
			exit(-1);
		}
	}

	query_plan_desc* qpd = get_new_query_plan_descriptor(&tx, NULL);
	aggregate_function* af[2] = {get_sum_aggregate_function(&tx, UINT_NON_NULLABLE[8]), get_sum_aggregate_function(&tx, UINT_NON_NULLABLE[8])};

	{
		operator_desc* left = insert_generator_operator_descriptor(qpd, left_generator, NULL, &record_def);

		operator_desc* pad_left = insert_projection_operator_descriptor(qpd, left, "pad_left", (projection_description[3]){project_from("pad_left", SELF), project_const("cl", UINT_NON_NULLABLE[8], (datum){.uint_value = 1}), project_const("cr", UINT_NON_NULLABLE[8], (datum){.uint_value = 0})}, 3);

		operator_desc* right = insert_generator_operator_descriptor(qpd, right_generator, NULL, &record_def);

		operator_desc* pad_right = insert_projection_operator_descriptor(qpd, right, "pad_left", (projection_description[3]){project_from("pad_left", SELF), project_const("cl", UINT_NON_NULLABLE[8], (datum){.uint_value = 0}), project_const("cr", UINT_NON_NULLABLE[8], (datum){.uint_value = 1})}, 3);

		operator_desc* union_all = insert_union_operator_descriptor(qpd, (operator_desc*[]){pad_left, pad_right}, 2);

		operator_desc* hash_agg = insert_hash_aggregation_operator_descriptor(qpd, union_all, 1, (positional_accessor[1]){STATIC_POSITION(0)}, 2, af, (const positional_accessor*[]){((positional_accessor[]){STATIC_POSITION(1)}), ((positional_accessor[]){STATIC_POSITION(2)})}, MIN_PART_SIZE);

		operator_desc* set_op = insert_projection_operator_descriptor(qpd, hash_agg, "set_op", (projection_description[2]){project_from("row", STATIC_POSITION(0)), project_using("c", set_op_expr_sql->expr)}, 2);

		operator_desc* card_mul_pos = insert_cardinality_multiplier_operator_descriptor(qpd, set_op, &STATIC_POSITION(1));

		operator_desc* result =insert_scalar_projection_operator_descriptor(qpd, card_mul_pos, &STATIC_POSITION(0));

		operator_desc* sorted_result = insert_sort_operator_descriptor(qpd, TUPLES_DOWN_COUNTER_INF, result, 1, (positional_accessor[1]){SELF}, (compare_direction[1]){ASC}, N_WAY_SORT, SMALLEST_RUN_SIZE);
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
		#ifdef PRINT_DATA
			print_tuple(tuple, qp->desc->output_tuple_def);
		#endif
		free(tuple);
	}

	destroy_query_plan(qp);

	destroy_query_plan_descriptor(qpd);

	delete_sql(set_op_expr_sql);

	deinitialize_transaction(&tx);

	deinitialize_tuple_defs();
	deinitialize_tuple_defs2();

	deinitialize_rhendb(&rdb);

	printf("TEST COMPLETED\n");

	return 0;
}