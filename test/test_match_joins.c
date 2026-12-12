#include<rhendb/rhendb.h>

#include<rhendb/transaction.h>
#include<rhendb/query_plan_descriptor.h>
#include<rhendb/query_plan.h>

#include<rhendb/function_compare.h>

#include<sqltoast/sqltoast.h>
#include<sqltoast/sql_expression_eval.h>

#include<rhendb/function_compare.h>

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

#define SMALLEST_RUN_SIZE              (1 * 1024 * 1024)
#define N_WAY_SORT                     16

#define RECORD_S_KEY_ELEMENT_COUNT 1

#define MIN_PART_SIZE (1024 * 1024)

#define MIN_BLOCK_SIZE (1024 * 1024)

positional_accessor KEY_POS[1] = {STATIC_POSITION(2)};
compare_direction CMP_DIR[1] = {ASC};

int main(int argc, char** argv)
{
	dstring join_expr = get_dstring_pointing_to_literal_cstring("record.num_in_words = record2.num_in_words");
	sql* join_expr_sql = NULL;
	{
		stream strm;
		initialize_dstring_stream(&strm, &join_expr);
		int error = 0;
		join_expr_sql = parse_sql(&strm, &error);
		if(error || join_expr_sql->type != EXPR)
		{
			printf("ERROR PARSING SQL %s\n", (((!error) && join_expr_sql->type == EXPR) ? "EXPR" : "not EXPR"));
			exit(-1);
		}
	}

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

	transaction tx;
	initialize_transaction(&tx, &rdb);

	positional_accessor O_KEY_POS[2] = {STATIC_POSITION(0,0), STATIC_POSITION(1,0)};
	compare_direction O_CMP_DIR[2] = {ASC, ASC};

	#define JOIN_PRESERVATION_TYPE PRESERVE_NONE

	query_plan_desc* qpd1 = get_new_query_plan_descriptor(&tx, NULL);
	stream s1_1, s1_2;
	initialize_stream_for_fd(&s1_1, open(argv[1], O_RDONLY));
	initialize_stream_for_fd(&s1_2, open(argv[1], O_RDONLY));
	{
		operator_desc* input_0 = insert_stream_input_operator_descriptor(qpd1, &s1_1, &record_def);

		operator_desc* input_1 = insert_stream_input_operator_descriptor(qpd1, &s1_2, &record_def);

		operator_desc* input_1_ = insert_row_rename_operator_descriptor(qpd1, input_1, "record2", NULL, 0);

		operator_desc* bnlj = insert_block_nested_loop_join_operator_descriptor(qpd1, input_0, input_1_, join_expr_sql->expr, JOIN_PRESERVATION_TYPE, MIN_BLOCK_SIZE);

		operator_desc* bnlj_sorted = insert_sort_operator_descriptor(qpd1, TUPLES_DOWN_COUNTER_INF, bnlj, 2, O_KEY_POS, O_CMP_DIR, N_WAY_SORT, SMALLEST_RUN_SIZE);
	}

	query_plan_desc* qpd2 = get_new_query_plan_descriptor(&tx, NULL);
	stream s2_1, s2_2;
	initialize_stream_for_fd(&s2_1, open(argv[1], O_RDONLY));
	initialize_stream_for_fd(&s2_2, open(argv[1], O_RDONLY));
	{
		operator_desc* input_0 = insert_stream_input_operator_descriptor(qpd2, &s2_1, &record_def);

		operator_desc* input_1 = insert_stream_input_operator_descriptor(qpd2, &s2_2, &record_def);

		operator_desc* sort_0 = insert_sort_operator_descriptor(qpd2, TUPLES_DOWN_COUNTER_INF, input_0, RECORD_S_KEY_ELEMENT_COUNT, KEY_POS, CMP_DIR, N_WAY_SORT, SMALLEST_RUN_SIZE);

		operator_desc* sort_1 = insert_sort_operator_descriptor(qpd2, TUPLES_DOWN_COUNTER_INF, input_1, RECORD_S_KEY_ELEMENT_COUNT, KEY_POS, CMP_DIR, N_WAY_SORT, SMALLEST_RUN_SIZE);

		operator_desc* sort_join = insert_sort_merge_join_operator_descriptor(qpd2, sort_0, KEY_POS, sort_1, KEY_POS, CMP_DIR, RECORD_S_KEY_ELEMENT_COUNT, JOIN_PRESERVATION_TYPE, MIN_BLOCK_SIZE, NULL);

		operator_desc* sort_join_sorder = insert_sort_operator_descriptor(qpd2, TUPLES_DOWN_COUNTER_INF, sort_join, 2, O_KEY_POS, O_CMP_DIR, N_WAY_SORT, SMALLEST_RUN_SIZE);
	}

	query_plan_desc* qpd3 = get_new_query_plan_descriptor(&tx, NULL);
	stream s3_1, s3_2;
	initialize_stream_for_fd(&s3_1, open(argv[1], O_RDONLY));
	initialize_stream_for_fd(&s3_2, open(argv[1], O_RDONLY));
	{
		operator_desc* input_0 = insert_stream_input_operator_descriptor(qpd3, &s3_1, &record_def);

		operator_desc* input_1 = insert_stream_input_operator_descriptor(qpd3, &s3_2, &record_def);

		operator_desc* hash_join = insert_hash_join_operator_descriptor(qpd3, input_0, KEY_POS, input_1, KEY_POS, RECORD_S_KEY_ELEMENT_COUNT, JOIN_PRESERVATION_TYPE, MIN_PART_SIZE, NULL);

		operator_desc* hash_join_sorted = insert_sort_operator_descriptor(qpd3, TUPLES_DOWN_COUNTER_INF, hash_join, 2, O_KEY_POS, O_CMP_DIR, N_WAY_SORT, SMALLEST_RUN_SIZE);
	}

	#if DOES_IT_PRESERVE_RIGHT(JOIN_PRESERVATION_TYPE)
		query_plan* qp[] = {get_new_query_plan(qpd2), get_new_query_plan(qpd3)};
	#else
		query_plan* qp[] = {get_new_query_plan(qpd1), get_new_query_plan(qpd2), get_new_query_plan(qpd3)};
	#endif

	#define QP_COUNT (sizeof(qp)/sizeof(qp[0]))

	printf("join plans in use = %ld\n", QP_COUNT);

	uint64_t matches_count = 0;
	while(1)
	{
		int error_codes[QP_COUNT] = {0};
		void* tuples[QP_COUNT] = {0};

		for(int i = 0; i < QP_COUNT; i++)
			tuples[i] = next_tuple_from_query_plan(qp[i], &(error_codes[i]));

		int null_tuples = 0;
		for(int i = 0; i < QP_COUNT; i++)
			null_tuples += (tuples[i] == NULL);

		if(null_tuples == QP_COUNT)
		{
			printf("%"PRIu64" all matched\n", matches_count);
			break;
		}

		if(null_tuples > 0)
		{
			printf("only %"PRIu64" all matched\n", matches_count);

			for(int i = 0; i < QP_COUNT; i++)
			{
				printf("tuple%d : ", i);
				if(tuples[i] != NULL)
				{
					print_tuple(tuples[i], qp[i]->desc->output_tuple_def);
					printf("\n");
				}
				else
					printf("NULL\n");
			}

			for(int i = 0; i < QP_COUNT; i++)
				free(tuples[i]);

			break;
		}

		int equal_tuples = 1;
		for(int i = 1; i < QP_COUNT; i++)
			equal_tuples += (0 == compare_tuples_rhendb(tuples[i-1], qp[i-1]->desc->output_tuple_def, &SELF, tuples[i], qp[i]->desc->output_tuple_def, &SELF, NULL, 1, &tx));

		if(equal_tuples == QP_COUNT)
			matches_count++;
		else
		{
			printf("only %"PRIu64" all matched\n", matches_count);
			for(int i = 0; i < QP_COUNT; i++)
				print_tuple(tuples[i], qp[i]->desc->output_tuple_def);
			break;
		}

		for(int i = 0; i < QP_COUNT; i++)
			free(tuples[i]);
	}

	for(int i = 0; i < sizeof(qp) / sizeof(qp[0]); i++)
		destroy_query_plan(qp[i]);

	destroy_query_plan_descriptor(qpd1);
	destroy_query_plan_descriptor(qpd2);
	destroy_query_plan_descriptor(qpd3);

	delete_sql(join_expr_sql);

	deinitialize_transaction(&tx);

	deinitialize_tuple_defs();

	deinitialize_rhendb(&rdb);

	printf("TEST COMPLETED\n");

	return 0;
}