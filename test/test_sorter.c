#include<rhendb/rhendb.h>

#include<rhendb/transaction.h>
#include<rhendb/query_plan_descriptor.h>
#include<rhendb/query_plan.h>

#include<test_dataset_tuple_def.h>

#include<cutlery/stream_for_file_descriptor.h>
#include<cutlery/stream_for_dstring.h>

#include<string.h>
#include<stdio.h>
#include<stdlib.h>
#include<unistd.h>
#include<signal.h>
#include<fcntl.h>

#define USERS_COUNT 10

#define PRINT_DATA

#define SMALLEST_RUN_SIZE              (1 * 1024 * 1024)
#define N_WAY_SORT                     16

#define RECORD_S_KEY_ELEMENT_COUNT 2

positional_accessor KEY_POS[2] = {STATIC_POSITION(0), STATIC_POSITION(2)};
compare_direction CMP_DIR[2] = {ASC, ASC};

int main(int argc, char** argv)
{
	sql* sorter_limit_expr_sql = NULL;
	sql* offset_expr_sql = NULL;
	sql* limit_expr_sql = NULL;

	if(argc != 4)
	{
		printf("use as : ./test_sorter.c \"sorter_limit_expr\" \"offset_expr\" \"limit_expr\" < r1M.vu\n");
		exit(-1);
	}
	else
	{
		if(0 != strcmp(argv[1], ""))
		{
			dstring str_expr = get_dstring_pointing_to_cstring(argv[1]);
			stream strm;
			initialize_dstring_stream(&strm, &str_expr);
			int error = 0;
			sorter_limit_expr_sql = parse_sql(&strm, &error);
			if(error || sorter_limit_expr_sql->type != EXPR)
			{
				printf("ERROR PARSING SQL %s\n", (((!error) && sorter_limit_expr_sql->type == EXPR) ? "EXPR" : "not EXPR"));
				exit(-1);
			}
		}

		if(0 != strcmp(argv[2], ""))
		{
			dstring str_expr = get_dstring_pointing_to_cstring(argv[2]);
			stream strm;
			initialize_dstring_stream(&strm, &str_expr);
			int error = 0;
			offset_expr_sql = parse_sql(&strm, &error);
			if(error || offset_expr_sql->type != EXPR)
			{
				printf("ERROR PARSING SQL %s\n", (((!error) && offset_expr_sql->type == EXPR) ? "EXPR" : "not EXPR"));
				exit(-1);
			}
		}

		if(0 != strcmp(argv[3], ""))
		{
			dstring str_expr = get_dstring_pointing_to_cstring(argv[3]);
			stream strm;
			initialize_dstring_stream(&strm, &str_expr);
			int error = 0;
			limit_expr_sql = parse_sql(&strm, &error);
			if(error || limit_expr_sql->type != EXPR)
			{
				printf("ERROR PARSING SQL %s\n", (((!error) && limit_expr_sql->type == EXPR) ? "EXPR" : "not EXPR"));
				exit(-1);
			}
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

	query_plan_desc* qpd = get_new_query_plan_descriptor(&tx, NULL);

	{
		operator_desc* strm_in = insert_stream_input_operator_descriptor(qpd, &rs, &record_def);

		operator_desc* sorted = insert_sort_operator_descriptor(qpd, ((sorter_limit_expr_sql == NULL) || (sorter_limit_expr_sql->expr == NULL)) ? NULL : sorter_limit_expr_sql->expr, strm_in, RECORD_S_KEY_ELEMENT_COUNT, KEY_POS, CMP_DIR, N_WAY_SORT, SMALLEST_RUN_SIZE);

		operator_desc* off_lim = insert_offset_limit_operator_descriptor(qpd, sorted, ((offset_expr_sql == NULL) || (offset_expr_sql->expr == NULL)) ? NULL : offset_expr_sql->expr, ((limit_expr_sql == NULL) || (limit_expr_sql->expr == NULL)) ? NULL : limit_expr_sql->expr);
	}

	query_plan* qp = get_new_query_plan(qpd);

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

	if(sorter_limit_expr_sql != NULL)
		delete_sql(sorter_limit_expr_sql);
	if(offset_expr_sql != NULL)
		delete_sql(offset_expr_sql);
	if(limit_expr_sql != NULL)
		delete_sql(limit_expr_sql);

	deinitialize_transaction(&tx);

	deinitialize_tuple_defs();

	deinitialize_rhendb(&rdb);

	printf("TEST COMPLETED\n");

	return 0;
}