#include<rhendb/rhendb.h>

#include<rhendb/transaction.h>
#include<rhendb/query_plan_descriptor.h>
#include<rhendb/query_plan.h>

#include<sqltoast/sqltoast.h>
#include<sqltoast/sql_expression_eval.h>

#include<test_dataset_tuple_def.h>
#include<test_dataset_2_tuple_def.h>

#include<cutlery/stream_for_dstring.h>

#include<stdlib.h>
#include<unistd.h>
#include<signal.h>

#define USERS_COUNT 10

#define PRINT_DATA

interim_tuple_store* its_p = NULL;
sql* filter_expr_sql = NULL;

query_plan_desc* make_new_sub_query_plan_descriptor(void* context, transaction* curr_tx, const sql_expr_eval_context* this_sub_query_expr_eval_context)
{
	query_plan_desc* qpd = get_new_query_plan_descriptor(curr_tx, this_sub_query_expr_eval_context);

	operator_desc* cdata = insert_constant_dataset_operator_descriptor(qpd, its_p, &record_def2);

	operator_desc* rdata = insert_row_rename_operator_descriptor(qpd, cdata, "internal", NULL, 0);

	operator_desc* filtered = cdata;
	if(filter_expr_sql != NULL)
		filtered = insert_selection_operator_descriptor(qpd, rdata, filter_expr_sql->expr);

	return qpd;
}

int main(int argc, char** argv)
{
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

	interim_tuple_store* ots_p = get_new_interim_tuple_store(4096);
	for(int i = 8; i < 33; i+=2)
	{
		char buffer[300];
		construct_record(buffer, i, 0, (i % 3 == 0) ? NULL : "Rohan Dvivedi");

		append_tuple_to_interim_tuple_store(ots_p, buffer, &(record_def.size_def));
	}

	its_p = get_new_interim_tuple_store(4096);
	for(int i = 12; i < 37; i+=3)
	{
		char buffer[300];
		construct_record2(buffer, i);

		append_tuple_to_interim_tuple_store(its_p, buffer, &(record_def2.size_def));
	}

	filter_expr_sql = NULL;
	if(argc >= 2)
	{
		dstring filter_expr = get_dstring_pointing_to_cstring(argv[1]);
		stream strm;
		initialize_dstring_stream(&strm, &filter_expr);
		int error = 0;
		filter_expr_sql = parse_sql(&strm, &error);
		if(error || filter_expr_sql->type != EXPR)
		{
			printf("ERROR PARSING SQL %s\n", (((!error) && filter_expr_sql->type == EXPR) ? "EXPR" : "not EXPR"));
			exit(-1);
		}
		if(has_sub_query_in_sql_exp(filter_expr_sql->expr))
		{
			printf("ERROR PARSING SQL EXPR HAS SUB QUERY\n");
			exit(-1);
		}
	}

	sql* join_expr_sql = NULL;
	if(argc >= 3)
	{
		dstring join_expr = get_dstring_pointing_to_cstring(argv[2]);
		stream strm;
		initialize_dstring_stream(&strm, &join_expr);
		int error = 0;
		join_expr_sql = parse_sql(&strm, &error);
		if(error || join_expr_sql->type != EXPR)
		{
			printf("ERROR PARSING SQL %s\n", (((!error) && join_expr_sql->type == EXPR) ? "EXPR" : "not EXPR"));
			exit(-1);
		}
		if(has_sub_query_in_sql_exp(join_expr_sql->expr))
		{
			printf("ERROR PARSING SQL EXPR HAS SUB QUERY\n");
			exit(-1);
		}
	}

	query_plan_desc* qpd = get_new_query_plan_descriptor(&tx, NULL);

	{
		operator_desc* cdata = insert_constant_dataset_operator_descriptor(qpd, ots_p, &record_def);

		operator_desc* rdata = insert_row_rename_operator_descriptor(qpd, cdata, "external", NULL, 0);

		sub_query_plan_descriptor_maker sqpdm = {NULL, make_new_sub_query_plan_descriptor};
		operator_desc* lateral = insert_sub_query_injector_operator_descriptor(qpd, rdata, &sqpdm);

		operator_desc* joined = cdata;
		if(join_expr_sql != NULL)
			joined = insert_selection_operator_descriptor(qpd, lateral, join_expr_sql->expr);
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

	delete_interim_tuple_store(its_p);
	delete_interim_tuple_store(ots_p);

	if(filter_expr_sql != NULL)
		delete_sql(filter_expr_sql);
	if(join_expr_sql != NULL)
		delete_sql(join_expr_sql);

	deinitialize_transaction(&tx);

	deinitialize_tuple_defs();
	deinitialize_tuple_defs2();

	deinitialize_rhendb(&rdb);

	printf("TEST COMPLETED\n");

	return 0;
}