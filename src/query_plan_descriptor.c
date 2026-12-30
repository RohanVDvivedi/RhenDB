#include<rhendb/query_plan_descriptor.h>

#include<rhendb/rhendb.h>
#include<rhendb/nullable_type_info_maker.h>

#include<rhendb/function_compare.h>
#include<rhendb/function_hash.h>

#include<rhendb/max_intermediate_tuple_size.h>

#include<tuplestore/data_type_info.h>
#include<tuplestore/data_type_info_defaults.h>
#include<tuplestore/tuple.h>

#include<tuplelargetypes/common_extended.h>

#include<cutlery/cutlery_math.h>

#include<stdlib.h>
#include<stdio.h>
#include<string.h>

static char DUMMY_KEY_TUPLE_BYTE = 'B';
void * const DUMMY_KEY_TUPLE = &DUMMY_KEY_TUPLE_BYTE;

static const positional_accessor btree_index_nlp_part_id[1] = {STATIC_POSITION(0)};
static const positional_accessor btree_index_nlp_tupl_pt[1] = {STATIC_POSITION(1)};

static operator_desc* get_new_registered_operator_descriptor_for_query_plan_descriptor(query_plan_desc* qpd, operator_descriptor_type type)
{
	operator_desc* d = malloc(sizeof(operator_desc));
	if(d == NULL)
		exit(-1);

	d->type = type;
	d->index = get_element_count_arraylist(&(qpd->operator_descriptors));
	d->output_tuple_def = NULL;
	d->resource_counter = (operator_resource_counter){};
	d->expr_eval_context = NULL;
	d->consumers_count = 0; // every operator descripttor starts with no other operator consuming from it

	if(is_full_arraylist(&(qpd->operator_descriptors)) && !expand_arraylist(&(qpd->operator_descriptors)))
		exit(-1);
	push_back_to_arraylist(&(qpd->operator_descriptors), d);

	return d;
}

query_plan_desc* get_new_query_plan_descriptor(transaction* curr_tx, const sql_expr_eval_context* this_sub_query_expr_eval_context)
{
	query_plan_desc* qpd = malloc(sizeof(query_plan_desc));
	if(qpd == NULL)
		exit(-1);

	qpd->curr_tx = curr_tx;
	qpd->this_sub_query_expr_eval_context = this_sub_query_expr_eval_context;

	initialize_arraylist(&(qpd->operator_descriptors), 16);

	return qpd;
}

int does_query_plan_descriptor_contains_operator_descriptor(const query_plan_desc* qpd, const operator_desc* d)
{
	return d == get_from_front_of_arraylist(&(qpd->operator_descriptors), d->index);
}

// ---------------------------------------------------------------------------------------------------
// deep clone / free helpers for the borrowed arrays and strings the descriptor must own
// (a positional_accessor itself owns a positions array, so cloning one clones that array too)
// ---------------------------------------------------------------------------------------------------

// deep clones a contiguous array of `count` positional_accessors (key_element_ids style), or a single
// positional_accessor with count == 1
static positional_accessor* deep_clone_positional_accessors(const positional_accessor* src, uint32_t count)
{
	if(src == NULL || count == 0)
		return NULL;

	positional_accessor* cloned = malloc(sizeof(positional_accessor) * count);
	for(uint32_t i = 0; i < count; i++)
	{
		cloned[i].positions_length = src[i].positions_length;
		cloned[i].positions = (src[i].positions_length == 0) ? NULL : malloc(sizeof(uint32_t) * src[i].positions_length);
		for(uint32_t j = 0; j < src[i].positions_length; j++)
			cloned[i].positions[j] = src[i].positions[j];
	}
	return cloned;
}

static void free_positional_accessors(positional_accessor* arr, uint32_t count)
{
	if(arr == NULL)
		return;

	for(uint32_t i = 0; i < count; i++)
		free(arr[i].positions);
	free(arr);
}

// deep clones a contiguous array of `count` compare_directions
static compare_direction* deep_clone_compare_directions(const compare_direction* src, uint32_t count)
{
	if(src == NULL || count == 0)
		return NULL;

	compare_direction* cloned = malloc(sizeof(compare_direction) * count);
	for(uint32_t i = 0; i < count; i++)
		cloned[i] = src[i];
	return cloned;
}

static aggregate_function** shallow_clone_aggregate_functions(aggregate_function* const * src, uint32_t count)
{
	if(src == NULL || count == 0)
		return NULL;

	aggregate_function** cloned = malloc(sizeof(aggregate_function*) * count);
	for(uint32_t i = 0; i < count; i++)
		cloned[i] = src[i];
	return cloned;
}

// deep clones aggregate_input_element_ids : an array of `aggregate_functions_count` pointers, whose i-th entry
// points to a contiguous array of aggregate_functions[i]->input_type_infos_count positional_accessors
static positional_accessor** deep_clone_aggregate_input_element_ids(const positional_accessor** src, uint32_t aggregate_functions_count, aggregate_function* const * aggregate_functions)
{
	if(src == NULL || aggregate_functions_count == 0)
		return NULL;

	positional_accessor** cloned = malloc(sizeof(positional_accessor*) * aggregate_functions_count);
	for(uint32_t i = 0; i < aggregate_functions_count; i++)
		cloned[i] = deep_clone_positional_accessors(src[i], aggregate_functions[i]->input_type_infos_count);
	return cloned;
}

static void free_aggregate_input_element_ids(positional_accessor** arr, uint32_t aggregate_functions_count, aggregate_function** aggregate_functions)
{
	if(arr == NULL)
		return;

	for(uint32_t i = 0; i < aggregate_functions_count; i++)
		free_positional_accessors(arr[i], aggregate_functions[i]->input_type_infos_count);
	free(arr);
}

static char* deep_clone_string(const char* src)
{
	if(src == NULL)
		return NULL;

	uint32_t length = strlen(src);
	char* cloned = malloc(length + 1);
	memcpy(cloned, src, length + 1);
	return cloned;
}

// deep clones a projection_descriptions array : the PROJECT_IDENTITY entries own a positional_accessor (cloned),
// the PROJECT_EXPRESSION entries carry a borrowed sql_expression* (the AST, not cloned)
static projection_description* deep_clone_projection_descriptions(const projection_description* src, uint32_t count)
{
	if(src == NULL || count == 0)
		return NULL;

	projection_description* cloned = malloc(sizeof(projection_description) * count);
	for(uint32_t i = 0; i < count; i++)
	{
		cloned[i] = src[i];
		cloned[i].column_name = deep_clone_string(src[i].column_name);
		if(src[i].type == PROJECT_IDENTITY)
		{
			cloned[i].pa.positions_length = src[i].pa.positions_length;
			cloned[i].pa.positions = (src[i].pa.positions_length == 0) ? NULL : malloc(sizeof(uint32_t) * src[i].pa.positions_length);
			for(uint32_t j = 0; j < src[i].pa.positions_length; j++)
				cloned[i].pa.positions[j] = src[i].pa.positions[j];
		}
	}
	return cloned;
}

static void free_projection_descriptions(projection_description* arr, uint32_t count)
{
	if(arr == NULL)
		return;

	for(uint32_t i = 0; i < count; i++)
	{
		if(arr[i].column_name != NULL)
			free(arr[i].column_name);
		if(arr[i].type == PROJECT_IDENTITY)
			free(arr[i].pa.positions);
	}
	free(arr);
}

// deep clones an array of count strings (each entry may be NULL)
static char** deep_clone_string_array(const char* const* src, uint64_t count)
{
	if(src == NULL || count == 0)
		return NULL;

	char** cloned = malloc(sizeof(char*) * count);
	for(uint64_t i = 0; i < count; i++)
		cloned[i] = deep_clone_string(src[i]);
	return cloned;
}

static void free_string_array(char** arr, uint64_t count)
{
	if(arr == NULL)
		return;

	for(uint64_t i = 0; i < count; i++)
		free(arr[i]);
	free(arr);
}

static uint64_t* deep_clone_uint64_array(const uint64_t* src, uint64_t count)
{
	if(src == NULL || count == 0)
		return NULL;

	uint64_t* cloned = malloc(sizeof(uint64_t) * count);
	for(uint64_t i = 0; i < count; i++)
		cloned[i] = src[i];
	return cloned;
}

// ---------------------------------------------------------------------------------------------------
// leaves
// ---------------------------------------------------------------------------------------------------

operator_desc* insert_constant_dataset_operator_descriptor(query_plan_desc* qpd, interim_tuple_store* constant_dataset_p, const tuple_def* record_def)
{
	if(record_def == NULL)
	{
		printf("record_def can not be NULL for constant_dataset_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.thread_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_CONSTANT_DATASET);
	d->params.constant_dataset = (constant_dataset_operator_params){constant_dataset_p, record_def};
	d->output_tuple_def = record_def;
	d->resource_counter = result;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_generator_operator_descriptor(query_plan_desc* qpd, void* (*generator)(void* generator_context, const tuple_def* generator_tuple_def), void* generator_context, const tuple_def* generator_tuple_def)
{
	if(generator_tuple_def == NULL)
	{
		printf("generator_tuple_def can not be NULL for generator_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.thread_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_GENERATOR);
	d->params.generator = (generator_operator_params){generator, generator_context, generator_tuple_def};
	d->output_tuple_def = generator_tuple_def;
	d->resource_counter = result;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_stream_input_operator_descriptor(query_plan_desc* qpd, stream* in_strm, const tuple_def* input_tuple_def)
{
	if(input_tuple_def == NULL)
	{
		printf("input_tuple_def can not be NULL for stream_input_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.thread_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_STREAM_INPUT);
	d->params.stream_input = (stream_input_operator_params){in_strm, input_tuple_def};
	d->output_tuple_def = input_tuple_def;
	d->resource_counter = result;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_scan_operator_descriptor(query_plan_desc* qpd, const fetched_table* ftabl, uint64_t* partition_indices, uint64_t partition_indices_count, int output_flags, int additional_flags)
{
	if(ftabl == NULL)
	{
		printf("ftabl can not be NULL for scan_operator_descriptor\n");
		return NULL;
	}

	if(qpd->curr_tx->snapshot == NULL)
	{
		printf("must have a snapshot for scan_operator_descriptor\n");
		return NULL;
	}

	if(output_flags == 0)
	{
		printf("must have non-zero output_flags for scan_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.buffer_counter = 2, .thread_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SCAN);
	d->params.scan = (scan_operator_params){ftabl, deep_clone_uint64_array(partition_indices, partition_indices_count), partition_indices_count, output_flags, additional_flags};
	d->output_tuple_def = get_scan_dml_output_tuple_def(qpd->curr_tx->rdb, ftabl, output_flags);
	d->resource_counter = result;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

// ---------------------------------------------------------------------------------------------------
// single input, schema preserving
// ---------------------------------------------------------------------------------------------------

operator_desc* insert_identity_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for identity_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for identity_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for identity_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.job_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_IDENTITY);
	d->params.identity = (identity_operator_params){input_operator_desc->index};
	d->output_tuple_def = input_tuple_def;
	d->resource_counter = result;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_row_rename_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, const char* output_name, const char** column_names, uint64_t columns_count)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for row_rename_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for row_rename_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for row_rename_operator_descriptor\n");
		return NULL;
	}

	if(input_tuple_def->type_info->type != TUPLE)
	{
		printf("input must be a tuple for row_rename_operator_descriptor\n");
		return NULL;
	}

	if(columns_count > input_tuple_def->type_info->element_count)
	{
		printf("can not have more renames than input tuple columns for row_rename_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.job_counter = 1};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(input_tuple_def->type_info->element_count));
	for(uint32_t i = 0; i < input_tuple_def->type_info->element_count; i++)
	{
		if(i < columns_count && column_names != NULL && column_names[i] != NULL)
			strncpy(output_dti->containees[i].field_name, column_names[i], 64);
		else
			strncpy(output_dti->containees[i].field_name, input_tuple_def->type_info->containees[i].field_name, 64);

		output_dti->containees[i].al.type_info = input_tuple_def->type_info->containees[i].al.type_info;
	}
	initialize_tuple_data_type_info(output_dti, (output_name == NULL) ? input_tuple_def->type_info->type_name : output_name, 0, get_maximum_tuple_size(input_tuple_def), input_tuple_def->type_info->element_count);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_ROW_RENAME);
	d->params.row_rename = (row_rename_operator_params){input_operator_desc->index, deep_clone_string(output_name), deep_clone_string_array(column_names, columns_count), columns_count};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_offset_limit_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, sql_expression* offset_counter_expr, sql_expression* limit_counter_expr)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for offset_limit_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for offset_limit_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for offset_limit_operator_descriptor\n");
		return NULL;
	}

	if(offset_counter_expr == NULL && limit_counter_expr == NULL)
	{
		printf("atleast 1 of offset or limit must be present for offset_limit_operator_descriptor\n");
		return NULL;
	}

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	if(offset_counter_expr != NULL || limit_counter_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb(NULL, 0, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		if(offset_counter_expr != NULL)
		{
			int error_code = 0;
			data_type_info* offset_counter_dti = infer_projected_type_sql_expr_for_rhendb(offset_counter_expr, &ec, &error_code);
			if(offset_counter_dti == NULL || error_code)
			{
				printf("type validation errored for sort_operator_descriptor->offset_counter : %d\n", error_code);
				delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
				return NULL;
			}
			if(offset_counter_dti->type != BIT_FIELD && offset_counter_dti->type != UINT && offset_counter_dti->type != INT && offset_counter_dti->type != LARGE_UINT && offset_counter_dti->type != LARGE_INT)
			{
				printf("type not correct for sort_operator_descriptor->offset_counter : %d\n", error_code);
				delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
				return NULL;
			}
		}

		if(limit_counter_expr != NULL)
		{
			int error_code = 0;
			data_type_info* limit_counter_dti = infer_projected_type_sql_expr_for_rhendb(limit_counter_expr, &ec, &error_code);
			if(limit_counter_dti == NULL || error_code)
			{
				printf("type validation errored for sort_operator_descriptor->limit_counter : %d\n", error_code);
				delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
				return NULL;
			}
			if(limit_counter_dti->type != BIT_FIELD && limit_counter_dti->type != UINT && limit_counter_dti->type != INT && limit_counter_dti->type != LARGE_UINT && limit_counter_dti->type != LARGE_INT)
			{
				printf("type not correct for sort_operator_descriptor->limit_counter : %d\n", error_code);
				delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
				return NULL;
			}
		}

		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

		has_expr_eval_context = 1;
	}

	operator_resource_counter result = {.job_counter = 1, .buffer_counter = 2 * has_reference_to_extended_type};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_OFFSET_LIMIT);
	d->params.offset_limit = (offset_limit_operator_params){input_operator_desc->index, offset_counter_expr, limit_counter_expr};
	d->output_tuple_def = input_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_selection_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, sql_expression* expr)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for selection_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for selection_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for selection_operator_descriptor\n");
		return NULL;
	}

	sql_expr_eval_context ec = get_sql_expr_eval_context_for_rhendb((tuple_def**)(&input_tuple_def), 1, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

	int error_code = 0;
	if(!is_valid_using_infer_sql_expr_for_rhendb(expr, &ec, &error_code))
	{
		printf("type validation errored for selection_operator_descriptor : %d\n", error_code);
		delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
		return NULL;
	}
	int has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

	operator_resource_counter result = has_sub_query_in_sql_exp(expr)
		? (operator_resource_counter){.buffer_counter = has_reference_to_extended_type * 2, .thread_counter = 1}
		: (operator_resource_counter){.buffer_counter = has_reference_to_extended_type * 2, .job_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SELECTION);
	d->params.selection = (selection_operator_params){input_operator_desc->index, expr};
	d->output_tuple_def = input_tuple_def;
	d->resource_counter = result;
	d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
	*(d->expr_eval_context) = ec;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_cardinality_multiplier_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, const positional_accessor* card_mul_pos)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for cardinality_multiplier_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for cardinality_multiplier_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for cardinality_multiplier_operator_descriptor\n");
		return NULL;
	}

	data_type_info* card_dti = (data_type_info*) get_type_info_for_element_from_tuple_def(input_tuple_def, *card_mul_pos);
	if(card_dti == NULL)
	{
		printf("input operator descriptor has no data_type_info for card_mul_pos for cardinality_multiplier_operator_descriptor\n");
		return NULL;
	}
	switch(card_dti->type)
	{
		case BIT_FIELD :
		case UINT :
		case INT :
		case LARGE_UINT:
		case LARGE_INT:
			break;
		default :
		{
			printf("input operator descriptor has non-integral data_type_info for card_mul_pos for cardinality_multiplier_operator_descriptor\n");
			return NULL;
		}
	}

	operator_resource_counter result = {};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_CARDINALITY_MULTIPLIER);
	d->params.cardinality_multiplier = (cardinality_multiplier_operator_params){input_operator_desc->index, deep_clone_positional_accessors(card_mul_pos, 1)};
	d->output_tuple_def = input_tuple_def;
	d->resource_counter = result;
	d->expr_eval_context = NULL;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_filter_NULLs_and_absentees_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, const positional_accessor* filter_positions, uint32_t filter_positions_count)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for filter_NULLs_and_absentees_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for filter_NULLs_and_absentees_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for filter_NULLs_and_absentees_operator_descriptor\n");
		return NULL;
	}

	if(filter_positions_count == 0)
	{
		printf("filter_positions_count must not be 0 for filter_NULLs_and_absentees_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_FILTER_NULLS_AND_ABSENTEES);
	d->params.filter_NULLs_and_absentees = (filter_NULLs_and_absentees_operator_params){input_operator_desc->index, deep_clone_positional_accessors(filter_positions, filter_positions_count), filter_positions_count};
	d->output_tuple_def = input_tuple_def;
	d->resource_counter = result;
	d->expr_eval_context = NULL;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_sort_operator_descriptor(query_plan_desc* qpd, sql_expression* result_counter_expr, operator_desc* input_operator_desc, uint32_t key_element_count, const positional_accessor* key_element_ids, const compare_direction* key_compare_direction, uint32_t N_way_sort, uint64_t min_run_size)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for sort_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for sort_operator_descriptor\n");
		return NULL;
	}

	if(key_element_count == 0)
	{
		printf("key_element_count can not be 0 for sort_operator_descriptor\n");
		return NULL;
	}

	if(N_way_sort < 2)
	{
		printf("N_way_sort can not be less than 2 for sort_operator_descriptor\n");
		return NULL;
	}

	if(min_run_size == 0)
	{
		printf("min_run_size can not be 0 for block_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* record_def = input_operator_desc->output_tuple_def;
	if(record_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for sort_operator_descriptor\n");
		return NULL;
	}

	if(key_element_count > 0 && key_element_ids != NULL && !are_all_positions_accessible_for_tuple_def(record_def, key_element_ids, key_element_count))
	{
		printf("key positions not accessible for sort_operator_descriptor\n");
		return NULL;
	}

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	if(result_counter_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb(NULL, 0, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		data_type_info* result_counter_dti = infer_projected_type_sql_expr_for_rhendb(result_counter_expr, &ec, &error_code);
		if(result_counter_dti == NULL || error_code)
		{
			printf("type validation errored for sort_operator_descriptor->result_counter : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			return NULL;
		}
		if(result_counter_dti->type != BIT_FIELD && result_counter_dti->type != UINT && result_counter_dti->type != INT && result_counter_dti->type != LARGE_UINT && result_counter_dti->type != LARGE_INT)
		{
			printf("type not correct for sort_operator_descriptor->result_counter : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

		has_expr_eval_context = 1;
	}

	operator_resource_counter result = {.buffer_counter = max(2 * has_extended_type_info3(record_def, key_element_count, key_element_ids, PERSISTENT_EXT_SUB_TYPE), 2 * has_reference_to_extended_type)};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SORT);
	d->params.sort = (sort_operator_params){result_counter_expr, input_operator_desc->index, key_element_count, deep_clone_positional_accessors(key_element_ids, key_element_count), deep_clone_compare_directions(key_compare_direction, key_element_count), N_way_sort, min_run_size};
	d->output_tuple_def = record_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

// ---------------------------------------------------------------------------------------------------
// projection
// ---------------------------------------------------------------------------------------------------

operator_desc* insert_projection_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, const char* output_name, projection_description* projection_descriptions, uint32_t projection_descriptions_count)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for projection_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for projection_operator_descriptor\n");
		return NULL;
	}

	if(projection_descriptions == NULL || projection_descriptions_count == 0)
	{
		printf("projection_descriptions can not be empty for projection_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for projection_operator_descriptor\n");
		return NULL;
	}

	sql_expr_eval_context ec = get_sql_expr_eval_context_for_rhendb((tuple_def**)(&input_tuple_def), 1, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

	int has_sub_query = 0;

	for(uint32_t i = 0; i < projection_descriptions_count; i++)
	{
		if(projection_descriptions[i].type == PROJECT_EXPRESSION)
		{
			int error_code = 0;
			if(!is_valid_using_infer_sql_expr_for_rhendb(projection_descriptions[i].expr, &ec, &error_code))
			{
				printf("type validation errored for projection_operator_descriptor : %d @ index : %u\n", error_code, i);
				delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
				return NULL;
			}

			has_sub_query = has_sub_query || has_sub_query_in_sql_exp(projection_descriptions[i].expr);
		}
	}
	int has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

	operator_resource_counter result = has_sub_query
		? (operator_resource_counter){.buffer_counter = has_reference_to_extended_type * 2, .thread_counter = 1}
		: (operator_resource_counter){.buffer_counter = has_reference_to_extended_type * 2, .job_counter = 1};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(projection_descriptions_count));
	uint64_t max_output_tuple_size = 8;

	for(uint32_t i = 0; i < projection_descriptions_count; i++)
	{
		data_type_info* col_dti = NULL;

		if(projection_descriptions[i].type == PROJECT_EXPRESSION)
		{
			int error_code = 0;
			col_dti = infer_projected_type_sql_expr_for_rhendb(projection_descriptions[i].expr, &ec, &error_code);
		}
		else if(projection_descriptions[i].type == PROJECT_IDENTITY)
			col_dti = shallow_clone_into_nullable_type((data_type_info*) get_type_info_for_element_from_tuple_def(input_tuple_def, projection_descriptions[i].pa));
		else
			col_dti = projection_descriptions[i].const_dti;

		if(col_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += col_dti->is_variable_sized ? (8 + col_dti->max_size) : (1 + col_dti->size);

		// if projection has a column name use that, else make a custom unique one
		if(projection_descriptions[i].column_name != NULL)
			strncpy(output_dti->containees[i].field_name, projection_descriptions[i].column_name, 64);
		else
			sprintf(output_dti->containees[i].field_name, "proj_%u", i);

		output_dti->containees[i].al.type_info = col_dti;
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for projection_operator_descriptor\n");
		for(uint32_t i = 0; i < projection_descriptions_count; i++)
		{
			if(projection_descriptions[i].type == PROJECT_IDENTITY)
				free((data_type_info*) output_dti->containees[i].al.type_info);
		}
		free(output_dti);
		delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, ((output_name == NULL) ? "projection" : output_name), 0, max_output_tuple_size, projection_descriptions_count);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_PROJECTION);
	d->params.projection = (projection_operator_params){input_operator_desc->index, deep_clone_string(output_name), deep_clone_projection_descriptions(projection_descriptions, projection_descriptions_count), projection_descriptions_count};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;
	d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
	*(d->expr_eval_context) = ec;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_scalar_projection_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, const positional_accessor* scalar_pos)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for scalar_projection_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for scalar_projection_operator_descriptor\n");
		return NULL;
	}

	if(scalar_pos == NULL)
	{
		printf("scalar_pos can not be NULL for scalar_projection_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for scalar_projection_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {};

	data_type_info* output_dti = (data_type_info*) get_type_info_for_element_from_tuple_def(input_tuple_def, *scalar_pos);
	if(output_dti == NULL)
	{
		printf("input operator descriptor has no scalar as scalar_pos for scalar_projection_operator_descriptor\n");
		return NULL;
	}
	if(output_dti->type == BIT_FIELD)
	{
		printf("scalar_pos pointing to bit_field for scalar_projection_operator_descriptor\n");
		return NULL;
	}
	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SCALAR_PROJECTION);
	d->params.scalar_projection = (scalar_projection_operator_params){input_operator_desc->index, deep_clone_positional_accessors(scalar_pos, 1)};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;
	d->expr_eval_context = NULL;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

// ---------------------------------------------------------------------------------------------------
// aggregations
// ---------------------------------------------------------------------------------------------------

operator_desc* insert_simple_aggregation_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, uint32_t aggregate_functions_count, aggregate_function* const * aggregate_functions, const positional_accessor** aggregate_input_element_ids)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for simple_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for simple_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(aggregate_functions_count == 0)
	{
		printf("aggregate_functions_count can not be 0 for simple_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->output_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for simple_aggregation_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.buffer_counter = get_max_buffers_count_for_all_aggregate_functions(aggregate_functions_count, (aggregate_function const * const *) aggregate_functions), .job_counter = 1};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(aggregate_functions_count));
	uint64_t max_output_tuple_size = 8;

	for(uint32_t i = 0; i < aggregate_functions_count; i++)
	{
		if(aggregate_functions[i]->output_type_info->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += aggregate_functions[i]->output_type_info->is_variable_sized ? (8 + aggregate_functions[i]->output_type_info->max_size) : (1 + aggregate_functions[i]->output_type_info->size);

		sprintf(output_dti->containees[i].field_name, "agg_%u", i);
		output_dti->containees[i].al.type_info = (data_type_info*) aggregate_functions[i]->output_type_info;
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for simple_aggregation_operator_descriptor\n");
		free(output_dti);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, "aggregates", 0, max_output_tuple_size, aggregate_functions_count);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SIMPLE_AGGREGATION);
	d->params.simple_aggregation = (simple_aggregation_operator_params){input_operator_desc->index, aggregate_functions_count, shallow_clone_aggregate_functions(aggregate_functions, aggregate_functions_count), deep_clone_aggregate_input_element_ids(aggregate_input_element_ids, aggregate_functions_count, aggregate_functions)};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_sorted_aggregation_operator_descriptor(query_plan_desc* qpd,  operator_desc* input_operator_desc, uint32_t key_element_count, const positional_accessor* key_element_ids, uint32_t aggregate_functions_count, aggregate_function* const * aggregate_functions, const positional_accessor** aggregate_input_element_ids)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for sorted_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for sorted_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(key_element_count == 0)
	{
		printf("key_element_count is zero in sorted_aggregation_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for sorted_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(!are_all_positions_accessible_for_tuple_def(input_tuple_def, key_element_ids, key_element_count))
	{
		printf("key positions not accessible for sorted_aggregation_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.buffer_counter = max(2 * has_extended_type_info3(input_tuple_def, key_element_count, key_element_ids, PERSISTENT_EXT_SUB_TYPE), get_max_buffers_count_for_all_aggregate_functions(aggregate_functions_count, (aggregate_function const * const *) aggregate_functions)), .job_counter = 1};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(key_element_count + aggregate_functions_count));
	uint64_t max_output_tuple_size = 8;

	for(uint32_t i = 0; i < key_element_count; i++)
	{
		data_type_info* key_dti = (data_type_info*) get_type_info_for_element_from_tuple_def(input_tuple_def, key_element_ids[i]);

		if(key_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += key_dti->is_variable_sized ? (8 + key_dti->max_size) : (1 + key_dti->size);

		sprintf(output_dti->containees[i].field_name, "key_%u", i);
		output_dti->containees[i].al.type_info = shallow_clone_into_nullable_type(key_dti);
	}

	for(uint32_t i = 0, j = key_element_count; i < aggregate_functions_count; i++, j++)
	{
		if(aggregate_functions[i]->output_type_info->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += aggregate_functions[i]->output_type_info->is_variable_sized ? (8 + aggregate_functions[i]->output_type_info->max_size) : (1 + aggregate_functions[i]->output_type_info->size);

		sprintf(output_dti->containees[j].field_name, "agg_%u", i);
		output_dti->containees[j].al.type_info = (data_type_info*) aggregate_functions[i]->output_type_info;
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for sorted_aggregation_operator_descriptor\n");
		for(uint32_t i = 0; i < key_element_count; i++)
			free((data_type_info*) output_dti->containees[i].al.type_info);
		free(output_dti);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, "keyed_aggregates", 0, max_output_tuple_size, key_element_count + aggregate_functions_count);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SORTED_AGGREGATION);
	d->params.sorted_aggregation = (sorted_aggregation_operator_params){input_operator_desc->index, key_element_count, deep_clone_positional_accessors(key_element_ids, key_element_count), aggregate_functions_count, shallow_clone_aggregate_functions(aggregate_functions, aggregate_functions_count), deep_clone_aggregate_input_element_ids(aggregate_input_element_ids, aggregate_functions_count, aggregate_functions)};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_hash_aggregation_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, uint32_t key_element_count, const positional_accessor* key_element_ids, uint32_t aggregate_functions_count, aggregate_function* const * aggregate_functions, const positional_accessor** aggregate_input_element_ids, uint32_t min_part_size)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for hash_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for hash_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(key_element_count == 0)
	{
		printf("key_element_count must not be 0 for hash_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(min_part_size == 0)
	{
		printf("min_part_size can not be 0 for hash_agregation_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for hash_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(!are_all_positions_accessible_for_tuple_def(input_tuple_def, key_element_ids, key_element_count))
	{
		printf("key positions not accessible for hash_aggregation_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.buffer_counter = max(2 * has_extended_type_info3(input_tuple_def, key_element_count, key_element_ids, PERSISTENT_EXT_SUB_TYPE), get_max_buffers_count_for_all_aggregate_functions(aggregate_functions_count, (aggregate_function const * const *) aggregate_functions))};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(key_element_count + aggregate_functions_count));
	uint64_t max_output_tuple_size = 8;

	for(uint32_t i = 0; i < key_element_count; i++)
	{
		data_type_info* key_dti = (data_type_info*) get_type_info_for_element_from_tuple_def(input_tuple_def, key_element_ids[i]);

		if(key_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += key_dti->is_variable_sized ? (8 + key_dti->max_size) : (1 + key_dti->size);

		sprintf(output_dti->containees[i].field_name, "key_%u", i);
		output_dti->containees[i].al.type_info = shallow_clone_into_nullable_type(key_dti);
	}

	for(uint32_t i = 0, j = key_element_count; i < aggregate_functions_count; i++, j++)
	{
		if(aggregate_functions[i]->output_type_info->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += aggregate_functions[i]->output_type_info->is_variable_sized ? (8 + aggregate_functions[i]->output_type_info->max_size) : (1 + aggregate_functions[i]->output_type_info->size);

		sprintf(output_dti->containees[j].field_name, "agg_%u", i);
		output_dti->containees[j].al.type_info = (data_type_info*) aggregate_functions[i]->output_type_info;
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for hash_aggregation_operator_descriptor\n");
		for(uint32_t i = 0; i < key_element_count; i++)
			free((data_type_info*) output_dti->containees[i].al.type_info);
		free(output_dti);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, "keyed_aggregates", 0, max_output_tuple_size, key_element_count + aggregate_functions_count);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_HASH_AGGREGATION);
	d->params.hash_aggregation = (hash_aggregation_operator_params){input_operator_desc->index, key_element_count, deep_clone_positional_accessors(key_element_ids, key_element_count), aggregate_functions_count, shallow_clone_aggregate_functions(aggregate_functions, aggregate_functions_count), deep_clone_aggregate_input_element_ids(aggregate_input_element_ids, aggregate_functions_count, aggregate_functions), min_part_size};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_sorted_running_aggregation_operator_descriptor(query_plan_desc* qpd,  operator_desc* input_operator_desc, uint32_t key_element_count, const positional_accessor* key_element_ids, uint32_t aggregate_functions_count, aggregate_function* const * aggregate_functions, const positional_accessor** aggregate_input_element_ids)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for sorted_running_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for sorted_running_aggregation_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* input_tuple_def = input_operator_desc->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for sorted_running_aggregation_operator_descriptor\n");
		return NULL;
	}

	if(!are_all_positions_accessible_for_tuple_def(input_tuple_def, key_element_ids, key_element_count))
	{
		printf("key positions not accessible for sorted_running_aggregation_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.buffer_counter = max(2 * has_extended_type_info3(input_tuple_def, key_element_count, key_element_ids, PERSISTENT_EXT_SUB_TYPE), get_max_buffers_count_for_all_aggregate_functions(aggregate_functions_count, (aggregate_function const * const *) aggregate_functions)), .job_counter = 1};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(1 + aggregate_functions_count));
	uint64_t max_output_tuple_size = 8;

	{
		data_type_info* src_dti = (data_type_info*) (input_tuple_def->type_info);

		if(src_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += src_dti->is_variable_sized ? (8 + src_dti->max_size) : (1 + src_dti->size);

		strncpy(output_dti->containees[0].field_name, "src_tuple", 64);
		output_dti->containees[0].al.type_info = src_dti;
	}

	for(uint32_t i = 0, j = 1; i < aggregate_functions_count; i++, j++)
	{
		if(aggregate_functions[i]->output_type_info->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += aggregate_functions[i]->output_type_info->is_variable_sized ? (8 + aggregate_functions[i]->output_type_info->max_size) : (1 + aggregate_functions[i]->output_type_info->size);

		sprintf(output_dti->containees[j].field_name, "run_agg_%u", i);
		output_dti->containees[j].al.type_info = (data_type_info*) aggregate_functions[i]->output_type_info;
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for sorted_running_aggregation_operator_descriptor\n");
		free(output_dti);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, "keyed_running_aggregates", 0, max_output_tuple_size, key_element_count + aggregate_functions_count);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SORTED_RUNNING_AGGREGATION);
	d->params.sorted_running_aggregation = (sorted_running_aggregation_operator_params){input_operator_desc->index, key_element_count, deep_clone_positional_accessors(key_element_ids, key_element_count), aggregate_functions_count, shallow_clone_aggregate_functions(aggregate_functions, aggregate_functions_count), deep_clone_aggregate_input_element_ids(aggregate_input_element_ids, aggregate_functions_count, aggregate_functions)};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

// ---------------------------------------------------------------------------------------------------
// multiple inputs
// ---------------------------------------------------------------------------------------------------

operator_desc* insert_union_operator_descriptor(query_plan_desc* qpd, operator_desc** input_operator_descs, uint64_t input_operators_count)
{
	if(input_operators_count < 2 || input_operator_descs == NULL)
	{
		printf("input_operators can not be less than 2 for union_operator_descriptor\n");
		return NULL;
	}

	for(uint64_t i = 0; i < input_operators_count; i++)
	{
		if(input_operator_descs[i] == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_descs[i]))
		{
			printf("input_operator_desc invalid for union_operator_descriptor\n");
			return NULL;
		}
	}

	for(uint64_t i = 0; i < input_operators_count; i++)
	{
		if(input_operator_descs[i]->consumers_count > 0)
		{
			printf("an input_operator_desc already has a consumer for union_operator_descriptor\n");
			return NULL;
		}
	}

	const tuple_def* input_tuple_def = input_operator_descs[0]->output_tuple_def;
	if(input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for union_operator_descriptor\n");
		return NULL;
	}
	for(uint64_t i = 1; i < input_operators_count; i++)
	{
		const tuple_def* other_tuple_def = input_operator_descs[i]->output_tuple_def;
		if(other_tuple_def == NULL)
		{
			printf("input operator descriptor has no output_tuple_def for union_operator_descriptor\n");
			return NULL;
		}
		if(!are_accessibly_equivalent_type_info(input_tuple_def->type_info, other_tuple_def->type_info))
		{
			printf("input tuple_defs are not accessibly equivalent for union_operator_descriptor\n");
			return NULL;
		}
	}

	uint64_t* input_operator_indices_cloned = malloc(sizeof(uint64_t) * input_operators_count);
	for(uint64_t i = 0; i < input_operators_count; i++)
		input_operator_indices_cloned[i] = input_operator_descs[i]->index;

	operator_resource_counter result = {.job_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_UNION);
	d->params.union_op = (union_operator_params){input_operator_indices_cloned, input_operators_count};
	d->output_tuple_def = input_tuple_def;
	d->resource_counter = result;

	for(uint64_t i = 0; i < input_operators_count; i++)
		input_operator_descs[i]->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_merge_sorted_inputs_operator_descriptor(query_plan_desc* qpd, operator_desc** input_operator_descs, uint64_t input_operators_count, uint32_t key_element_count, const positional_accessor* key_element_ids, const compare_direction* key_compare_direction)
{
	if(input_operators_count < 2 || input_operator_descs == NULL)
	{
		printf("input_operators can not be lesser than 2 for merge_sorted_inputs_operator_descriptor\n");
		return NULL;
	}

	for(uint64_t i = 0; i < input_operators_count; i++)
	{
		if(input_operator_descs[i] == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_descs[i]))
		{
			printf("input_operator_desc invalid for merge_sorted_inputs_operator_descriptor\n");
			return NULL;
		}
	}

	for(uint64_t i = 0; i < input_operators_count; i++)
	{
		if(input_operator_descs[i]->consumers_count > 0)
		{
			printf("an input_operator_desc already has a consumer for merge_sorted_inputs_operator_descriptor\n");
			return NULL;
		}
	}

	const tuple_def* record_def = input_operator_descs[0]->output_tuple_def;
	if(record_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for merge_sorted_inputs_operator_descriptor\n");
		return NULL;
	}
	for(uint64_t i = 1; i < input_operators_count; i++)
	{
		const tuple_def* other_tuple_def = input_operator_descs[i]->output_tuple_def;
		if(other_tuple_def == NULL)
		{
			printf("input operator descriptor has no output_tuple_def for merge_sorted_inputs_operator_descriptor\n");
			return NULL;
		}
		if(!are_accessibly_equivalent_type_info(record_def->type_info, other_tuple_def->type_info))
		{
			printf("input tuple_defs are not accessibly equivalent for merge_sorted_inputs_operator_descriptor\n");
			return NULL;
		}
	}

	if(key_element_count == 0)
	{
		printf("key_element_count can not be 0 for merge_sorted_inputs_operator_descriptor\n");
		return NULL;
	}

	uint64_t* input_operator_indices_cloned = malloc(sizeof(uint64_t) * input_operators_count);
	for(uint64_t i = 0; i < input_operators_count; i++)
		input_operator_indices_cloned[i] = input_operator_descs[i]->index;

	operator_resource_counter result = {.buffer_counter = 2 * has_extended_type_info3(record_def, key_element_count, key_element_ids, PERSISTENT_EXT_SUB_TYPE), .job_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_MERGE_SORTED_INPUTS);
	d->params.merge_sorted_inputs = (merge_sorted_inputs_operator_params){input_operator_indices_cloned, input_operators_count, key_element_count, deep_clone_positional_accessors(key_element_ids, key_element_count), deep_clone_compare_directions(key_compare_direction, key_element_count)};
	d->output_tuple_def = record_def;
	d->resource_counter = result;

	for(uint64_t i = 0; i < input_operators_count; i++)
		input_operator_descs[i]->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

// ---------------------------------------------------------------------------------------------------
// joins ([0] = left, [1] = right), output is the two columns "left" and "right"
// ---------------------------------------------------------------------------------------------------

operator_desc* insert_block_nested_loop_join_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, operator_desc* right_input_operator_desc, sql_expression* join_expr, join_preserve_type ptype, uint32_t min_block_size)
{
	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc) || right_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, right_input_operator_desc))
	{
		printf("input_operator_desc invalid for block_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0 || right_input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for block_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	if(min_block_size == 0)
	{
		printf("min_block_size can not be 0 for block_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	if(DOES_IT_PRESERVE_RIGHT(ptype))
	{
		printf("can not do right side preserving joins for block_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	const tuple_def* right_input_tuple_def = right_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL || right_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for block_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	int has_sub_query = 0;
	if(join_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def, (tuple_def*)right_input_tuple_def}, 2, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		if(!is_valid_using_infer_sql_expr_for_rhendb(join_expr, &ec, &error_code))
		{
			printf("type validation errored for block_nested_loop_join_operator_descriptor : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);
		has_sub_query = has_sub_query_in_sql_exp(join_expr);

		has_expr_eval_context = 1;
	}

	operator_resource_counter result = has_sub_query
		? (operator_resource_counter){.buffer_counter = has_reference_to_extended_type * 2, .thread_counter = 1}
		: (operator_resource_counter){.buffer_counter = has_reference_to_extended_type * 2, .job_counter = 1};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(2));
	uint64_t max_output_tuple_size = 8;

	{
		data_type_info* left_dti = left_input_tuple_def->type_info;

		if(left_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += left_dti->is_variable_sized ? (8 + left_dti->max_size) : (1 + left_dti->size);

		strncpy(output_dti->containees[0].field_name, "left", 64);
		output_dti->containees[0].al.type_info = shallow_clone_into_nullable_type(left_dti);
	}

	{
		data_type_info* right_dti = right_input_tuple_def->type_info;

		if(right_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += right_dti->is_variable_sized ? (8 + right_dti->max_size) : (1 + right_dti->size);

		strncpy(output_dti->containees[1].field_name, "right", 64);
		output_dti->containees[1].al.type_info = shallow_clone_into_nullable_type(right_dti);
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for block_nested_loop_join_operator_descriptor\n");
		free((data_type_info*) output_dti->containees[0].al.type_info);
		free((data_type_info*) output_dti->containees[1].al.type_info);
		free(output_dti);
		if(has_expr_eval_context)
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, "join", 0, max_output_tuple_size, 2);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_BLOCK_NESTED_LOOP_JOIN);
	d->params.block_nested_loop_join = (block_nested_loop_join_operator_params){left_input_operator_desc->index, right_input_operator_desc->index, join_expr, ptype, min_block_size};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	left_input_operator_desc->consumers_count++;
	right_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_sort_merge_join_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, const positional_accessor* left_key_element_ids, operator_desc* right_input_operator_desc, const positional_accessor* right_key_element_ids, const compare_direction* key_compare_direction, uint32_t key_element_count, join_preserve_type ptype, uint32_t min_block_size, sql_expression* join_expr)
{
	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc) || right_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, right_input_operator_desc))
	{
		printf("input_operator_desc invalid for sort_merge_join_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0 || right_input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for sort_merge_join_operator_descriptor\n");
		return NULL;
	}

	if(key_element_count == 0)
	{
		printf("key_element_count must not be 0 for sort_merge_join_operator_descriptor\n");
		return NULL;
	}

	if(min_block_size == 0)
	{
		printf("min_block_size can not be 0 for sort_merge_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	const tuple_def* right_input_tuple_def = right_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL || right_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for sort_merge_join_operator_descriptor\n");
		return NULL;
	}

	for(uint32_t i = 0; i < key_element_count; i++)
	{
		if(!can_compare_datum_rhendb(get_type_info_for_element_from_tuple_def(left_input_tuple_def, left_key_element_ids[i]), get_type_info_for_element_from_tuple_def(right_input_tuple_def, right_key_element_ids[i])))
		{
			printf("input_operators must produce comparable key outputs for inputs to sort_merge_join_operator_descriptor\n");
			return NULL;
		}
	}

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	if(join_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def, (tuple_def*)right_input_tuple_def}, 2, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		if(!is_valid_using_infer_sql_expr_for_rhendb(join_expr, &ec, &error_code))
		{
			printf("type validation errored for sort_merge_join_operator_descriptor : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

		has_expr_eval_context = 1;
	}

	operator_resource_counter result = {.buffer_counter = max(has_extended_type_info3(left_input_tuple_def, key_element_count, left_key_element_ids, PERSISTENT_EXT_SUB_TYPE) + has_extended_type_info3(right_input_tuple_def, key_element_count, right_key_element_ids, PERSISTENT_EXT_SUB_TYPE), has_reference_to_extended_type * 2), .job_counter = 1};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(2));
	uint64_t max_output_tuple_size = 8;

	{
		data_type_info* left_dti = left_input_tuple_def->type_info;

		if(left_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += left_dti->is_variable_sized ? (8 + left_dti->max_size) : (1 + left_dti->size);

		strncpy(output_dti->containees[0].field_name, "left", 64);
		output_dti->containees[0].al.type_info = shallow_clone_into_nullable_type(left_dti);
	}

	{
		data_type_info* right_dti = right_input_tuple_def->type_info;

		if(right_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += right_dti->is_variable_sized ? (8 + right_dti->max_size) : (1 + right_dti->size);

		strncpy(output_dti->containees[1].field_name, "right", 64);
		output_dti->containees[1].al.type_info = shallow_clone_into_nullable_type(right_dti);
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for sort_merge_join_operator_descriptor\n");
		free((data_type_info*) output_dti->containees[0].al.type_info);
		free((data_type_info*) output_dti->containees[1].al.type_info);
		free(output_dti);
		if(has_expr_eval_context)
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, "join", 0, max_output_tuple_size, 2);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SORT_MERGE_JOIN);
	d->params.sort_merge_join = (sort_merge_join_operator_params){left_input_operator_desc->index, deep_clone_positional_accessors(left_key_element_ids, key_element_count), right_input_operator_desc->index, deep_clone_positional_accessors(right_key_element_ids, key_element_count), deep_clone_compare_directions(key_compare_direction, key_element_count), key_element_count, ptype, min_block_size, join_expr};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	left_input_operator_desc->consumers_count++;
	right_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_hash_join_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, const positional_accessor* left_key_element_ids, operator_desc* right_input_operator_desc, const positional_accessor* right_key_element_ids, uint32_t key_element_count, join_preserve_type ptype, uint32_t min_part_size, sql_expression* join_expr)
{
	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc) || right_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, right_input_operator_desc))
	{
		printf("input_operator_desc invalid for hash_join_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0 || right_input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for hash_join_operator_descriptor\n");
		return NULL;
	}

	if(key_element_count == 0)
	{
		printf("key_element_count must not be 0 for hash_join_operator_descriptor\n");
		return NULL;
	}

	if(min_part_size == 0)
	{
		printf("min_part_size can not be 0 for hash_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	const tuple_def* right_input_tuple_def = right_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL || right_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for hash_join_operator_descriptor\n");
		return NULL;
	}

	for(uint32_t i = 0; i < key_element_count; i++)
	{
		if(!are_hashably_equivalent_rhendb(get_type_info_for_element_from_tuple_def(left_input_tuple_def, left_key_element_ids[i]), get_type_info_for_element_from_tuple_def(right_input_tuple_def, right_key_element_ids[i])))
		{
			printf("input_operators must produce comparably hash equal on having equal key for inputs to hash_join_operator_descriptor\n");
			return NULL;
		}
	}

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	if(join_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def, (tuple_def*)right_input_tuple_def}, 2, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		if(!is_valid_using_infer_sql_expr_for_rhendb(join_expr, &ec, &error_code))
		{
			printf("type validation errored for hash_join_operator_descriptor : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

		has_expr_eval_context = 1;
	}

	uint64_t left_side_buffers = has_extended_type_info3(left_input_tuple_def, key_element_count, left_key_element_ids, PERSISTENT_EXT_SUB_TYPE);
	uint64_t right_side_buffers = has_extended_type_info3(right_input_tuple_def, key_element_count, right_key_element_ids, PERSISTENT_EXT_SUB_TYPE);

	operator_resource_counter result = {.buffer_counter = max(max(2 * right_side_buffers, left_side_buffers + right_side_buffers), has_reference_to_extended_type * 2)};

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(2));
	uint64_t max_output_tuple_size = 8;

	{
		data_type_info* left_dti = left_input_tuple_def->type_info;

		if(left_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += left_dti->is_variable_sized ? (8 + left_dti->max_size) : (1 + left_dti->size);

		strncpy(output_dti->containees[0].field_name, "left", 64);
		output_dti->containees[0].al.type_info = shallow_clone_into_nullable_type(left_dti);
	}

	{
		data_type_info* right_dti = right_input_tuple_def->type_info;

		if(right_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += right_dti->is_variable_sized ? (8 + right_dti->max_size) : (1 + right_dti->size);

		strncpy(output_dti->containees[1].field_name, "right", 64);
		output_dti->containees[1].al.type_info = shallow_clone_into_nullable_type(right_dti);
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for hash_join_operator_descriptor\n");
		free((data_type_info*) output_dti->containees[0].al.type_info);
		free((data_type_info*) output_dti->containees[1].al.type_info);
		free(output_dti);
		if(has_expr_eval_context)
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, "join", 0, max_output_tuple_size, 2);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_HASH_JOIN);
	d->params.hash_join = (hash_join_operator_params){left_input_operator_desc->index, deep_clone_positional_accessors(left_key_element_ids, key_element_count), right_input_operator_desc->index, deep_clone_positional_accessors(right_key_element_ids, key_element_count), key_element_count, ptype, min_part_size, join_expr};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	left_input_operator_desc->consumers_count++;
	right_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_btree_index_nested_loop_join_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, const fetched_index* findx, btree_index_conditional conditions, join_preserve_type ptype, uint64_t lookup_batch_size, sql_expression* join_expr)
{
	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc))
	{
		printf("input_operator_desc invalid for btree_index_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0)
	{
		printf("an left_input_operator_desc already has a consumer for btree_index_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	if(DOES_IT_PRESERVE_RIGHT(ptype))
	{
		printf("can not do right side preserving joins for btree_index_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for btree_index_nested_loop_join_operator_descriptor\n");
		return NULL;
	}

	// make a index lookup query plan descriptor
	query_plan_desc* btree_index_lookup_qpd = get_new_query_plan_descriptor(qpd->curr_tx, NULL);
	{
		conditions.start_from_key_tuple = DUMMY_KEY_TUPLE;
		conditions.start_from_key_def = left_input_tuple_def;
		conditions.last_until_key_tuple = DUMMY_KEY_TUPLE;
		conditions.last_until_key_def = left_input_tuple_def;

		operator_desc* index_scan = insert_btree_index_scan_operator_descriptor(btree_index_lookup_qpd, findx, NULL, 0, conditions, PARTITION_ID_IN_OUTPUT | TUPLE_POINTER_IN_OUTPUT | INDEX_TUPLE_IN_OUTPUT);
		if(index_scan == NULL)
		{
			printf("failed index scan init for btree_index_nested_loop_join_operator_descriptor\n");
			destroy_query_plan_descriptor(btree_index_lookup_qpd);
			return NULL;
		}

		uint32_t null_positions_to_check = max(index_scan->params.btree_index_scan.conditions.start_from_key_element_count, index_scan->params.btree_index_scan.conditions.last_until_key_element_count);

		if(null_positions_to_check == 0) // if NULL checks need not be done we do not need INDEX_TUPLE_IN_OUTPUT
		{
			destroy_most_recently_inserted_operator_descriptor(btree_index_lookup_qpd);

			index_scan = insert_btree_index_scan_operator_descriptor(btree_index_lookup_qpd, findx, NULL, 0, conditions, PARTITION_ID_IN_OUTPUT | TUPLE_POINTER_IN_OUTPUT);
			if(index_scan == NULL)
			{
				printf("failed index scan init for btree_index_nested_loop_join_operator_descriptor\n");
				destroy_query_plan_descriptor(btree_index_lookup_qpd);
				return NULL;
			}
		}
		else
		{
			uint32_t* dummy = malloc(sizeof(uint32_t) * null_positions_to_check * 2);
			positional_accessor* dummy2 = malloc(sizeof(positional_accessor) * null_positions_to_check);
			for(uint32_t i = 0; i < null_positions_to_check; i++)
			{
				dummy[2*i] = 2;
				dummy[2*i+1] = i;
				dummy2[i] = (positional_accessor){.positions = &(dummy[2*i]), .positions_length = 2};
			}

			index_scan = insert_filter_NULLs_and_absentees_operator_descriptor(btree_index_lookup_qpd, index_scan, dummy2, null_positions_to_check);
			free(dummy); free(dummy2);
			if(index_scan == NULL)
			{
				printf("failed index filter init for btree_index_nested_loop_join_operator_descriptor\n");
				destroy_query_plan_descriptor(btree_index_lookup_qpd);
				return NULL;
			}
		}

		// correct index scan is now prepared

		operator_desc* point_lookup = insert_pointer_lookup_operator_descriptor(btree_index_lookup_qpd, index_scan, findx->ftabl, btree_index_nlp_part_id, btree_index_nlp_tupl_pt, lookup_batch_size, HEAP_TUPLE_ONLY_IN_OUTPUT, MVCC_CHECKS_ENABLED);
		if(point_lookup == NULL)
		{
			printf("failed point lookup init for btree_index_nested_loop_join_operator_descriptor\n");
			destroy_query_plan_descriptor(btree_index_lookup_qpd);
			return NULL;
		}
	}

	// now we have the right side tuple def
	const tuple_def* right_input_tuple_def = btree_index_lookup_qpd->output_tuple_def;

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	if(join_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def, (tuple_def*)right_input_tuple_def}, 2, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		if(!is_valid_using_infer_sql_expr_for_rhendb(join_expr, &ec, &error_code))
		{
			printf("type validation errored for btree_index_nested_loop_join_operator_descriptor : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			destroy_query_plan_descriptor(btree_index_lookup_qpd);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

		has_expr_eval_context = 1;
	}

	operator_resource_counter result = {.buffer_counter = (2 * has_reference_to_extended_type) + 2 + 1}; // for join expr + index scan + pointer lookup

	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(2));
	uint64_t max_output_tuple_size = 8;

	{
		data_type_info* left_dti = left_input_tuple_def->type_info;

		if(left_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += left_dti->is_variable_sized ? (8 + left_dti->max_size) : (1 + left_dti->size);

		strncpy(output_dti->containees[0].field_name, "left", 64);
		output_dti->containees[0].al.type_info = shallow_clone_into_nullable_type(left_dti);
	}

	{
		data_type_info* right_dti = right_input_tuple_def->type_info;

		if(right_dti->type == BIT_FIELD)
			max_output_tuple_size += 9;
		else
			max_output_tuple_size += right_dti->is_variable_sized ? (8 + right_dti->max_size) : (1 + right_dti->size);

		strncpy(output_dti->containees[1].field_name, "right", 64);
		output_dti->containees[1].al.type_info = shallow_clone_into_nullable_type(right_dti);
	}

	if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
	{
		printf("too big output tuple for btree_index_nested_loop_join_operator_descriptor\n");
		free((data_type_info*) output_dti->containees[0].al.type_info);
		free((data_type_info*) output_dti->containees[1].al.type_info);
		free(output_dti);
		destroy_query_plan_descriptor(btree_index_lookup_qpd);
		if(has_expr_eval_context)
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
		return NULL;
	}

	initialize_tuple_data_type_info(output_dti, "join", 0, max_output_tuple_size, 2);

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	initialize_tuple_def(output_tuple_def, output_dti);

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_BTREE_INDEX_NESTED_LOOP_JOIN);
	d->params.btree_index_nested_loop_join = (btree_index_nested_loop_join_params){left_input_operator_desc->index, btree_index_lookup_qpd, ptype, join_expr};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	left_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

// ---------------------------------------------------------------------------------------------------
// semi / anti joins, output is the left input's tuple_def
// ---------------------------------------------------------------------------------------------------

operator_desc* insert_block_nested_loop_semi_join_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, operator_desc* right_input_operator_desc, sql_expression* join_expr, semi_join_type stype, uint32_t min_block_size)
{
	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc) || right_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, right_input_operator_desc))
	{
		printf("input_operator_desc invalid for block_nested_loop_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0 || right_input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for block_nested_loop_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(min_block_size == 0)
	{
		printf("min_block_size can not be 0 for block_nested_loop_semi_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	const tuple_def* right_input_tuple_def = right_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL || right_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for block_nested_loop_semi_join_operator_descriptor\n");
		return NULL;
	}

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	int has_sub_query = 0;
	if(join_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def, (tuple_def*)right_input_tuple_def}, 2, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		if(!is_valid_using_infer_sql_expr_for_rhendb(join_expr, &ec, &error_code))
		{
			printf("type validation errored for block_nested_loop_semi_join_operator_descriptor : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);
		has_sub_query = has_sub_query_in_sql_exp(join_expr);

		has_expr_eval_context = 1;
	}

	operator_resource_counter result = has_sub_query
		? (operator_resource_counter){.buffer_counter = has_reference_to_extended_type * 2, .thread_counter = 1}
		: (operator_resource_counter){.buffer_counter = has_reference_to_extended_type * 2, .job_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_BLOCK_NESTED_LOOP_SEMI_JOIN);
	d->params.block_nested_loop_semi_join = (block_nested_loop_semi_join_operator_params){left_input_operator_desc->index, right_input_operator_desc->index, join_expr, stype, min_block_size};
	d->output_tuple_def = left_input_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	left_input_operator_desc->consumers_count++;
	right_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_sort_merge_semi_join_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, const positional_accessor* left_key_element_ids, operator_desc* right_input_operator_desc, const positional_accessor* right_key_element_ids, const compare_direction* key_compare_direction, uint32_t key_element_count, semi_join_type stype, uint32_t min_block_size, sql_expression* join_expr)
{
	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc) || right_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, right_input_operator_desc))
	{
		printf("input_operator_desc invalid for sort_merge_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0 || right_input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for sort_merge_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(key_element_count == 0)
	{
		printf("key_element_count must not be 0 for sort_merge_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(min_block_size == 0)
	{
		printf("min_block_size can not be 0 for sort_merge_semi_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	const tuple_def* right_input_tuple_def = right_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL || right_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for sort_merge_semi_join_operator_descriptor\n");
		return NULL;
	}

	for(uint32_t i = 0; i < key_element_count; i++)
	{
		if(!can_compare_datum_rhendb(get_type_info_for_element_from_tuple_def(left_input_tuple_def, left_key_element_ids[i]), get_type_info_for_element_from_tuple_def(right_input_tuple_def, right_key_element_ids[i])))
		{
			printf("input_operators must produce comparable key outputs for inputs to sort_merge_semi_join_operator_descriptor\n");
			return NULL;
		}
	}

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	if(join_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def, (tuple_def*)right_input_tuple_def}, 2, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		if(!is_valid_using_infer_sql_expr_for_rhendb(join_expr, &ec, &error_code))
		{
			printf("type validation errored for sort_merge_semi_join_operator_descriptor : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

		has_expr_eval_context = 1;
	}

	operator_resource_counter result = {.buffer_counter = max(has_extended_type_info3(left_input_tuple_def, key_element_count, left_key_element_ids, PERSISTENT_EXT_SUB_TYPE) + has_extended_type_info3(right_input_tuple_def, key_element_count, right_key_element_ids, PERSISTENT_EXT_SUB_TYPE), has_reference_to_extended_type * 2), .job_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SORT_MERGE_SEMI_JOIN);
	d->params.sort_merge_semi_join = (sort_merge_semi_join_operator_params){left_input_operator_desc->index, deep_clone_positional_accessors(left_key_element_ids, key_element_count), right_input_operator_desc->index, deep_clone_positional_accessors(right_key_element_ids, key_element_count), deep_clone_compare_directions(key_compare_direction, key_element_count), key_element_count, stype, min_block_size, join_expr};
	d->output_tuple_def = left_input_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	left_input_operator_desc->consumers_count++;
	right_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_hash_semi_join_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, const positional_accessor* left_key_element_ids, operator_desc* right_input_operator_desc, const positional_accessor* right_key_element_ids, uint32_t key_element_count, semi_join_type stype, uint32_t min_part_size, sql_expression* join_expr)
{
	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc) || right_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, right_input_operator_desc))
	{
		printf("input_operator_desc invalid for hash_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0 || right_input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for hash_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(key_element_count == 0)
	{
		printf("key_element_count must not be 0 for hash_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(min_part_size == 0)
	{
		printf("min_part_size can not be 0 for hash_semi_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	const tuple_def* right_input_tuple_def = right_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL || right_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for hash_semi_join_operator_descriptor\n");
		return NULL;
	}

	for(uint32_t i = 0; i < key_element_count; i++)
	{
		if(!are_hashably_equivalent_rhendb(get_type_info_for_element_from_tuple_def(left_input_tuple_def, left_key_element_ids[i]), get_type_info_for_element_from_tuple_def(right_input_tuple_def, right_key_element_ids[i])))
		{
			printf("input_operators must produce comparably hash equal on having equal key for inputs to hash_semi_join_operator_descriptor\n");
			return NULL;
		}
	}

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	if(join_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def, (tuple_def*)right_input_tuple_def}, 2, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		if(!is_valid_using_infer_sql_expr_for_rhendb(join_expr, &ec, &error_code))
		{
			printf("type validation errored for hash_semi_join_operator_descriptor : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

		has_expr_eval_context = 1;
	}

	uint64_t left_side_buffers = has_extended_type_info3(left_input_tuple_def, key_element_count, left_key_element_ids, PERSISTENT_EXT_SUB_TYPE);
	uint64_t right_side_buffers = has_extended_type_info3(right_input_tuple_def, key_element_count, right_key_element_ids, PERSISTENT_EXT_SUB_TYPE);

	operator_resource_counter result = {.buffer_counter = max(max(2 * right_side_buffers, left_side_buffers + right_side_buffers), 2 * has_reference_to_extended_type)};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_HASH_SEMI_JOIN);
	d->params.hash_semi_join = (hash_semi_join_operator_params){left_input_operator_desc->index, deep_clone_positional_accessors(left_key_element_ids, key_element_count), right_input_operator_desc->index, deep_clone_positional_accessors(right_key_element_ids, key_element_count), key_element_count, stype, min_part_size, join_expr};
	d->output_tuple_def = left_input_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	left_input_operator_desc->consumers_count++;
	right_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_btree_index_nested_loop_semi_join_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, const fetched_index* findx, btree_index_conditional conditions, semi_join_type stype, uint64_t lookup_batch_size, sql_expression* join_expr)
{
	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc))
	{
		printf("input_operator_desc invalid for btree_index_nested_loop_semi_join_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0)
	{
		printf("an left_input_operator_desc already has a consumer for btree_index_nested_loop_semi_join_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for btree_index_nested_loop_semi_join_operator_descriptor\n");
		return NULL;
	}

	// make a index lookup query plan descriptor
	query_plan_desc* btree_index_lookup_qpd = get_new_query_plan_descriptor(qpd->curr_tx, NULL);
	{
		conditions.start_from_key_tuple = DUMMY_KEY_TUPLE;
		conditions.start_from_key_def = left_input_tuple_def;
		conditions.last_until_key_tuple = DUMMY_KEY_TUPLE;
		conditions.last_until_key_def = left_input_tuple_def;

		operator_desc* index_scan = insert_btree_index_scan_operator_descriptor(btree_index_lookup_qpd, findx, NULL, 0, conditions, PARTITION_ID_IN_OUTPUT | TUPLE_POINTER_IN_OUTPUT | INDEX_TUPLE_IN_OUTPUT);
		if(index_scan == NULL)
		{
			printf("failed index scan init for btree_index_nested_loop_semi_join_operator_descriptor\n");
			destroy_query_plan_descriptor(btree_index_lookup_qpd);
			return NULL;
		}

		uint32_t null_positions_to_check = max(index_scan->params.btree_index_scan.conditions.start_from_key_element_count, index_scan->params.btree_index_scan.conditions.last_until_key_element_count);

		if(null_positions_to_check == 0) // if NULL checks need not be done we do not need INDEX_TUPLE_IN_OUTPUT
		{
			destroy_most_recently_inserted_operator_descriptor(btree_index_lookup_qpd);

			index_scan = insert_btree_index_scan_operator_descriptor(btree_index_lookup_qpd, findx, NULL, 0, conditions, PARTITION_ID_IN_OUTPUT | TUPLE_POINTER_IN_OUTPUT);
			if(index_scan == NULL)
			{
				printf("failed index scan init for btree_index_nested_loop_semi_join_operator_descriptor\n");
				destroy_query_plan_descriptor(btree_index_lookup_qpd);
				return NULL;
			}
		}
		else
		{
			uint32_t* dummy = malloc(sizeof(uint32_t) * null_positions_to_check * 2);
			positional_accessor* dummy2 = malloc(sizeof(positional_accessor) * null_positions_to_check);
			for(uint32_t i = 0; i < null_positions_to_check; i++)
			{
				dummy[2*i] = 2;
				dummy[2*i+1] = i;
				dummy2[i] = (positional_accessor){.positions = &(dummy[2*i]), .positions_length = 2};
			}

			index_scan = insert_filter_NULLs_and_absentees_operator_descriptor(btree_index_lookup_qpd, index_scan, dummy2, null_positions_to_check);
			free(dummy); free(dummy2);
			if(index_scan == NULL)
			{
				printf("failed index filter init for btree_index_nested_loop_semi_join_operator_descriptor\n");
				destroy_query_plan_descriptor(btree_index_lookup_qpd);
				return NULL;
			}
		}

		// correct index scan is now prepared

		// if join_expr is NULL, we can get away with only table_id in the output
		operator_desc* point_lookup = insert_pointer_lookup_operator_descriptor(btree_index_lookup_qpd, index_scan, findx->ftabl, btree_index_nlp_part_id, btree_index_nlp_tupl_pt, lookup_batch_size, ((join_expr == NULL) ? (TABLE_ID_IN_OUTPUT) : (HEAP_TUPLE_ONLY_IN_OUTPUT)), MVCC_CHECKS_ENABLED);
		if(point_lookup == NULL)
		{
			printf("failed point lookup init for btree_index_nested_loop_semi_join_operator_descriptor\n");
			destroy_query_plan_descriptor(btree_index_lookup_qpd);
			return NULL;
		}
	}

	// now we have the right side tuple def
	const tuple_def* right_input_tuple_def = btree_index_lookup_qpd->output_tuple_def;

	sql_expr_eval_context ec;
	int has_expr_eval_context = 0;
	int has_reference_to_extended_type = 0;
	if(join_expr != NULL)
	{
		ec = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def, (tuple_def*)right_input_tuple_def}, 2, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

		int error_code = 0;
		if(!is_valid_using_infer_sql_expr_for_rhendb(join_expr, &ec, &error_code))
		{
			printf("type validation errored for btree_index_nested_loop_semi_join_operator_descriptor : %d\n", error_code);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec.context_p);
			destroy_query_plan_descriptor(btree_index_lookup_qpd);
			return NULL;
		}
		has_reference_to_extended_type = has_reference_to_persistent_extended_type_from_expression(ec.context_p);

		has_expr_eval_context = 1;
	}

	operator_resource_counter result = {.buffer_counter = (2 * has_reference_to_extended_type) + 2 + 1}; // for join expr + index scan + pointer lookup

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_BTREE_INDEX_NESTED_LOOP_SEMI_JOIN);
	d->params.btree_index_nested_loop_semi_join = (btree_index_nested_loop_semi_join_params){left_input_operator_desc->index, btree_index_lookup_qpd, stype, join_expr};
	d->output_tuple_def = left_input_tuple_def;
	d->resource_counter = result;
	if(has_expr_eval_context)
	{
		d->expr_eval_context = malloc(sizeof(sql_expr_eval_context));
		*(d->expr_eval_context) = ec;
	}

	left_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_hash_set_ops_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, operator_desc* right_input_operator_desc, set_ops_type sotype, uint32_t min_part_size)
{
	if(sotype == UNION_ALL || sotype == UNION_DISTINCT)
	{
		printf("sotype can not be any of the UNION_ALL or UNION_DISTINCT for hash_set_ops_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc) || right_input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, right_input_operator_desc))
	{
		printf("input_operator_desc invalid for hash_set_ops_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc->consumers_count > 0 || right_input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for hash_set_ops_operator_descriptor\n");
		return NULL;
	}

	if(min_part_size == 0)
	{
		printf("min_part_size can not be 0 for hash_set_ops_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = left_input_operator_desc->output_tuple_def;
	const tuple_def* right_input_tuple_def = right_input_operator_desc->output_tuple_def;
	if(left_input_tuple_def == NULL || right_input_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for hash_set_ops_operator_descriptor\n");
		return NULL;
	}

	if(!are_accessibly_equivalent_type_info(left_input_tuple_def->type_info, right_input_tuple_def->type_info))
	{
		printf("input tuple_defs are not accessibly equivalent for hash_set_ops_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.buffer_counter = 2 * has_extended_type_info3(left_input_tuple_def, 1, (positional_accessor[]){SELF}, PERSISTENT_EXT_SUB_TYPE), .job_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_HASH_SET_OPS);
	d->params.hash_set_ops = (hash_set_ops_operator_params){left_input_operator_desc->index, right_input_operator_desc->index, sotype, min_part_size};
	d->output_tuple_def = left_input_tuple_def;
	d->resource_counter = result;

	left_input_operator_desc->consumers_count++;
	right_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_pointer_lookup_operator_descriptor(query_plan_desc* qpd, operator_desc* input_operator_desc, const fetched_table* ftabl, const positional_accessor* partition_id_from_source_positional_accessor, const positional_accessor* tuple_pointer_from_source_positional_accessor, uint64_t lookup_batch_size, int output_flags, int additional_flags)
{
	if(input_operator_desc == NULL || !does_query_plan_descriptor_contains_operator_descriptor(qpd, input_operator_desc))
	{
		printf("input_operator_desc invalid for pointer_lookup_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->consumers_count > 0)
	{
		printf("an input_operator_desc already has a consumer for pointer_lookup_operator_descriptor\n");
		return NULL;
	}

	if(qpd->curr_tx->snapshot == NULL)
	{
		printf("must have a snapshot for pointer_lookup_operator_descriptor\n");
		return NULL;
	}

	if(ftabl == NULL)
	{
		printf("ftabl can not be NULL for pointer_lookup_operator_descriptor\n");
		return NULL;
	}

	if(lookup_batch_size == 0)
	{
		printf("must have a non-zero lookup_batch_size for pointer_lookup_operator_descriptor\n");
		return NULL;
	}

	if(input_operator_desc->output_tuple_def == NULL)
	{
		printf("input operator descriptor has no output_tuple_def for pointer_lookup_operator_descriptor\n");
		return NULL;
	}

	if(output_flags == 0)
	{
		printf("must have non-zero output_flags for scan_operator_descriptor\n");
		return NULL;
	}

	operator_resource_counter result = {.buffer_counter = 1, .job_counter = 1, .thread_counter = 1}; // read lock a page, read tuples and exit, so 1 buffer atmost

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_POINTER_LOOKUP);
	d->params.pointer_lookup = (pointer_lookup_operator_params){input_operator_desc->index, ftabl, deep_clone_positional_accessors(partition_id_from_source_positional_accessor, 1), deep_clone_positional_accessors(tuple_pointer_from_source_positional_accessor, 1), lookup_batch_size, output_flags, additional_flags};
	d->output_tuple_def = get_scan_dml_output_tuple_def(qpd->curr_tx->rdb, ftabl, output_flags);
	d->resource_counter = result;

	input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_btree_index_scan_operator_descriptor(query_plan_desc* qpd, const fetched_index* findx, uint64_t* partition_indices, uint64_t partition_indices_count, btree_index_conditional conditions, int output_flags)
{
	if(findx == NULL)
	{
		printf("findx can not be NULL for btree_index_scan_operator_descriptor\n");
		return NULL;
	}
	if(findx->index_info.access_method != RHENDB_BTREE)
	{
		printf("findx must be btree index for btree_index_scan_operator_descriptor\n");
		return NULL;
	}

	if(output_flags == 0 || MUST_OUTPUT_MVCC_HEADER(output_flags))
	{
		printf("must have non-zero output_flags with no mvcc_header requested for btree_index_scan_operator_descriptor\n");
		return NULL;
	}

	// validate conditionals
	{
		switch(conditions.start_fpos)
		{
			case MIN :
			{
				if(conditions.last_fpos != MAX && conditions.last_fpos != LESSER_THAN && conditions.last_fpos != LESSER_THAN_EQUALS)
				{
					printf("MIN goes only with LT, LTE and MAX for btree_index_scan_operator_descriptor\n");
					return NULL;
				}
				break;
			}

			case MAX :
			{
				if(conditions.last_fpos != MIN && conditions.last_fpos != GREATER_THAN_EQUALS && conditions.last_fpos != GREATER_THAN)
				{
					printf("MAX goes only with GT, GTE and MIN for btree_index_scan_operator_descriptor\n");
					return NULL;
				}
				break;
			}

			case LESSER_THAN :
			case LESSER_THAN_EQUALS :
			{
				if(conditions.last_fpos != MIN && conditions.last_fpos != GREATER_THAN_EQUALS && conditions.last_fpos != GREATER_THAN)
				{
					printf("LT/E goes only with GT, GTE and MIN for btree_index_scan_operator_descriptor\n");
					return NULL;
				}
				break;
			}

			case GREATER_THAN :
			case GREATER_THAN_EQUALS :
			{
				if(conditions.last_fpos != MAX && conditions.last_fpos != LESSER_THAN_EQUALS && conditions.last_fpos != LESSER_THAN)
				{
					printf("GT/E goes only with LT, LTE and MAX for btree_index_scan_operator_descriptor\n");
					return NULL;
				}
				break;
			}
		}

		if(conditions.start_fpos != MIN && conditions.start_fpos != MAX)
		{
			if(conditions.start_from_key_tuple == NULL)
			{
				printf("start_from_key missing for btree_index_scan_operator_descriptor\n");
				return NULL;
			}
			if(conditions.start_from_key_element_count == 0 || conditions.start_from_key_element_count > findx->attributes_count)
			{
				printf("too high or 0 start_from_key_element_count for btree_index_scan_operator_descriptor\n");
				return NULL;
			}
			if(conditions.start_from_key_pos == NULL || conditions.start_from_key_def == NULL)
			{
				printf("start_from_key definitions absent for btree_index_scan_operator_descriptor\n");
				return NULL;
			}
			if(!can_make_key_tuple_for_fetched_index(findx, conditions.start_from_key_def, conditions.start_from_key_pos, conditions.start_from_key_element_count))
			{
				printf("last_until_key definitions incompatible for btree_index_scan_operator_descriptor\n");
				return NULL;
			}
		}
		else // normalize
		{
			conditions.start_from_key_tuple = NULL;
			conditions.start_from_key_def = NULL;
			conditions.start_from_key_pos = NULL;
			conditions.start_from_key_element_count = 0;
		}

		if(conditions.last_fpos != MIN && conditions.last_fpos != MAX)
		{
			if(conditions.last_until_key_tuple == NULL)
			{
				printf("last_until_key missing for btree_index_scan_operator_descriptor\n");
				return NULL;
			}
			if(conditions.last_until_key_element_count == 0 || conditions.last_until_key_element_count > findx->attributes_count)
			{
				printf("too high or 0 last_until_key_element_count for btree_index_scan_operator_descriptor\n");
				return NULL;
			}
			if(conditions.last_until_key_pos == NULL || conditions.last_until_key_def == NULL)
			{
				printf("last_until_key definitions absent for btree_index_scan_operator_descriptor\n");
				return NULL;
			}
			if(!can_make_key_tuple_for_fetched_index(findx, conditions.last_until_key_def, conditions.last_until_key_pos, conditions.last_until_key_element_count))
			{
				printf("last_until_key definitions incompatible for btree_index_scan_operator_descriptor\n");
				return NULL;
			}
		}
		else // normalize
		{
			conditions.last_until_key_tuple = NULL;
			conditions.last_until_key_def = NULL;
			conditions.last_until_key_pos = NULL;
			conditions.last_until_key_element_count = 0;
		}
	}

	operator_resource_counter result = {.buffer_counter = 2 + 2 /* 2 buffers for index iterator and 2 or the start_from_key and last_until_key comparisons*/, .thread_counter = 1};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_BTREE_INDEX_SCAN);
	conditions.start_from_key_pos = deep_clone_positional_accessors(conditions.start_from_key_pos, conditions.start_from_key_element_count);
	conditions.last_until_key_pos = deep_clone_positional_accessors(conditions.last_until_key_pos, conditions.last_until_key_element_count);
	d->params.btree_index_scan = (btree_index_scan_operator_params){findx, deep_clone_uint64_array(partition_indices, partition_indices_count), partition_indices_count, conditions, output_flags};
	d->output_tuple_def = get_index_scan_output_tuple_def(qpd->curr_tx->rdb, findx, output_flags);
	d->resource_counter = result;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

operator_desc* insert_sub_query_injector_operator_descriptor(query_plan_desc* qpd, operator_desc* left_input_operator_desc, const sub_query_plan_descriptor_maker* sqpd_maker)
{
	if(left_input_operator_desc != NULL && !does_query_plan_descriptor_contains_operator_descriptor(qpd, left_input_operator_desc))
	{
		printf("left_input_operator_desc invalid for sub_query_injector_operator_descriptor\n");
		return NULL;
	}

	if(left_input_operator_desc != NULL && left_input_operator_desc->consumers_count > 0)
	{
		printf("left_input_operator_desc already has a consumer for sub_query_injector_operator_descriptor\n");
		return NULL;
	}

	const tuple_def* left_input_tuple_def = NULL;
	if(left_input_operator_desc != NULL)
		left_input_tuple_def = left_input_operator_desc->output_tuple_def;

	sql_expr_eval_context* ec = malloc(sizeof(sql_expr_eval_context));
	(*ec) = get_sql_expr_eval_context_for_rhendb((tuple_def* []){(tuple_def*)left_input_tuple_def}, (left_input_tuple_def == NULL) ? 0 : 1, qpd->curr_tx, qpd->this_sub_query_expr_eval_context);

	// make a sub query plan descriptor
	query_plan_desc* sub_query_qpd = sqpd_maker->make_new_sub_query_plan_descriptor(sqpd_maker->context, qpd->curr_tx, ec);

	// now we have the right side tuple def
	const tuple_def* right_input_tuple_def = sub_query_qpd->output_tuple_def;

	tuple_def* output_tuple_def = (tuple_def*) right_input_tuple_def;
	if(left_input_tuple_def != NULL) // if it has left_tuple_def it is a lateral join kind of thing
	{
		data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(2));
		uint64_t max_output_tuple_size = 8;

		{
			data_type_info* left_dti = left_input_tuple_def->type_info;

			if(left_dti->type == BIT_FIELD)
				max_output_tuple_size += 9;
			else
				max_output_tuple_size += left_dti->is_variable_sized ? (8 + left_dti->max_size) : (1 + left_dti->size);

			strncpy(output_dti->containees[0].field_name, "left", 64);
			output_dti->containees[0].al.type_info = shallow_clone_into_nullable_type(left_dti);
		}

		{
			data_type_info* right_dti = right_input_tuple_def->type_info;

			if(right_dti->type == BIT_FIELD)
				max_output_tuple_size += 9;
			else
				max_output_tuple_size += right_dti->is_variable_sized ? (8 + right_dti->max_size) : (1 + right_dti->size);

			strncpy(output_dti->containees[1].field_name, "right", 64);
			output_dti->containees[1].al.type_info = shallow_clone_into_nullable_type(right_dti);
		}

		if(max_output_tuple_size > MAX_INTERMEDIATE_TUPLE_SIZE)
		{
			printf("too big output tuple for btree_index_nested_loop_join_operator_descriptor\n");
			free((data_type_info*) output_dti->containees[0].al.type_info);
			free((data_type_info*) output_dti->containees[1].al.type_info);
			free(output_dti);
			destroy_query_plan_descriptor(sub_query_qpd);
			delete_context_p_for_sql_expr_eval_context_for_rhendb(ec->context_p);
			free(ec);
			return NULL;
		}

		initialize_tuple_data_type_info(output_dti, "join", 0, max_output_tuple_size, 2);

		output_tuple_def = malloc(sizeof(tuple_def));
		initialize_tuple_def(output_tuple_def, output_dti);
	}

	operator_resource_counter result = {};

	operator_desc* d = get_new_registered_operator_descriptor_for_query_plan_descriptor(qpd, OP_SUB_QUERY_INJECTOR);
	d->params.sub_query_injector = (sub_query_injector_params){left_input_operator_desc != NULL, (left_input_operator_desc != NULL) ? left_input_operator_desc->index : 0, sub_query_qpd};
	d->output_tuple_def = output_tuple_def;
	d->resource_counter = result;
	d->expr_eval_context = ec;

	if(left_input_operator_desc != NULL)
		left_input_operator_desc->consumers_count++;

	qpd->output_tuple_def = d->output_tuple_def;

	return d;
}

// ---------------------------------------------------------------------------------------------------
// destroy : free everything the descriptor owns, like each operator's free_resources() does
// ---------------------------------------------------------------------------------------------------

int destroy_most_recently_inserted_operator_descriptor(query_plan_desc* qpd)
{
	if(qpd == NULL)
		return 0;

	uint64_t count = get_element_count_arraylist(&(qpd->operator_descriptors));
	if(count == 0)
		return 0;

	{
		operator_desc* d = (operator_desc*) get_back_of_arraylist(&(qpd->operator_descriptors));

		tuple_def* output_tuple_def = (tuple_def*) d->output_tuple_def;

		// free the output_tuple_def exactly as the matching operator's free_resources() does
		// (leaves and schema preserving operators borrow their input/param def, so they are not freed here)
		switch(d->type)
		{
			case OP_PROJECTION :
			{
				for(uint32_t c = 0; c < d->params.projection.projection_descriptions_count; c++)
				{
					if(d->params.projection.projection_descriptions[c].type == PROJECT_IDENTITY)
						free((data_type_info*) output_tuple_def->type_info->containees[c].al.type_info);
				}
				free((data_type_info*) output_tuple_def->type_info);
				free(output_tuple_def);
				break;
			}
			case OP_SCALAR_PROJECTION :
			{
				free(output_tuple_def);
				break;
			}
			case OP_ROW_RENAME :
			{
				free((data_type_info*) output_tuple_def->type_info);
				free(output_tuple_def);
				break;
			}
			case OP_SIMPLE_AGGREGATION :
			{
				free((data_type_info*) output_tuple_def->type_info);
				free(output_tuple_def);
				break;
			}
			case OP_SORTED_AGGREGATION :
			{
				for(uint32_t c = 0; c < d->params.sorted_aggregation.key_element_count; c++)
					free((data_type_info*) output_tuple_def->type_info->containees[c].al.type_info);
				free((data_type_info*) output_tuple_def->type_info);
				free(output_tuple_def);
				break;
			}
			case OP_HASH_AGGREGATION :
			{
				for(uint32_t c = 0; c < d->params.hash_aggregation.key_element_count; c++)
					free((data_type_info*) output_tuple_def->type_info->containees[c].al.type_info);
				free((data_type_info*) output_tuple_def->type_info);
				free(output_tuple_def);
				break;
			}
			case OP_SORTED_RUNNING_AGGREGATION :
			{
				free((data_type_info*) output_tuple_def->type_info);
				free(output_tuple_def);
				break;
			}
			case OP_BLOCK_NESTED_LOOP_JOIN :
			case OP_SORT_MERGE_JOIN :
			case OP_HASH_JOIN :
			case OP_BTREE_INDEX_NESTED_LOOP_JOIN :
			{
				free((data_type_info*) output_tuple_def->type_info->containees[0].al.type_info);
				free((data_type_info*) output_tuple_def->type_info->containees[1].al.type_info);
				free((data_type_info*) output_tuple_def->type_info);
				free(output_tuple_def);
				break;
			}
			case OP_SCAN :
			{
				if(output_tuple_def != NULL)
					destroy_scan_dml_output_tuple_def(output_tuple_def, d->params.scan.output_flags);
				break;
			}
			case OP_POINTER_LOOKUP :
			{
				if(output_tuple_def != NULL)
					destroy_scan_dml_output_tuple_def(output_tuple_def, d->params.pointer_lookup.output_flags);
				break;
			}
			case OP_BTREE_INDEX_SCAN :
			{
				if(output_tuple_def != NULL)
					destroy_index_scan_output_tuple_def(output_tuple_def, d->params.btree_index_scan.output_flags);
				break;
			}
			case OP_SUB_QUERY_INJECTOR :
			{
				if(d->params.sub_query_injector.has_left_input_operator_index)
				{
					free((data_type_info*) output_tuple_def->type_info->containees[0].al.type_info);
					free((data_type_info*) output_tuple_def->type_info->containees[1].al.type_info);
					free((data_type_info*) output_tuple_def->type_info);
					free(output_tuple_def);
				}
				break;
			}
			default :
				break;
		}

		// free the deep-cloned positional_accessors / compare_directions / arrays this operator descriptor owns.
		// NOTE : freeing the aggregate_input_element_ids reads aggregate_functions[i]->input_type_infos_count, so it
		// must run before the aggregate_functions are destroyed below.
		switch(d->type)
		{
			case OP_SORT :
				free_positional_accessors(d->params.sort.key_element_ids, d->params.sort.key_element_count);
				free(d->params.sort.key_compare_direction);
				break;
			case OP_MERGE_SORTED_INPUTS :
				free_positional_accessors(d->params.merge_sorted_inputs.key_element_ids, d->params.merge_sorted_inputs.key_element_count);
				free(d->params.merge_sorted_inputs.key_compare_direction);
				break;
			case OP_SIMPLE_AGGREGATION :
				free_aggregate_input_element_ids(d->params.simple_aggregation.aggregate_input_element_ids, d->params.simple_aggregation.aggregate_functions_count, d->params.simple_aggregation.aggregate_functions);
				break;
			case OP_SORTED_AGGREGATION :
				free_positional_accessors(d->params.sorted_aggregation.key_element_ids, d->params.sorted_aggregation.key_element_count);
				free_aggregate_input_element_ids(d->params.sorted_aggregation.aggregate_input_element_ids, d->params.sorted_aggregation.aggregate_functions_count, d->params.sorted_aggregation.aggregate_functions);
				break;
			case OP_HASH_AGGREGATION :
				free_positional_accessors(d->params.hash_aggregation.key_element_ids, d->params.hash_aggregation.key_element_count);
				free_aggregate_input_element_ids(d->params.hash_aggregation.aggregate_input_element_ids, d->params.hash_aggregation.aggregate_functions_count, d->params.hash_aggregation.aggregate_functions);
				break;
			case OP_SORTED_RUNNING_AGGREGATION :
				free_positional_accessors(d->params.sorted_running_aggregation.key_element_ids, d->params.sorted_running_aggregation.key_element_count);
				free_aggregate_input_element_ids(d->params.sorted_running_aggregation.aggregate_input_element_ids, d->params.sorted_running_aggregation.aggregate_functions_count, d->params.sorted_running_aggregation.aggregate_functions);
				break;
			case OP_CARDINALITY_MULTIPLIER :
				free_positional_accessors(d->params.cardinality_multiplier.card_mul_pos, 1);
				break;
			case OP_FILTER_NULLS_AND_ABSENTEES :
				free_positional_accessors(d->params.filter_NULLs_and_absentees.filter_positions, d->params.filter_NULLs_and_absentees.filter_positions_count);
				break;
			case OP_PROJECTION :
				free_projection_descriptions(d->params.projection.projection_descriptions, d->params.projection.projection_descriptions_count);
				break;
			case OP_SCALAR_PROJECTION :
				free_positional_accessors(d->params.scalar_projection.scalar_pos, 1);
				break;
			case OP_SORT_MERGE_JOIN :
				free_positional_accessors(d->params.sort_merge_join.left_key_element_ids, d->params.sort_merge_join.key_element_count);
				free_positional_accessors(d->params.sort_merge_join.right_key_element_ids, d->params.sort_merge_join.key_element_count);
				free(d->params.sort_merge_join.key_compare_direction);
				break;
			case OP_HASH_JOIN :
				free_positional_accessors(d->params.hash_join.left_key_element_ids, d->params.hash_join.key_element_count);
				free_positional_accessors(d->params.hash_join.right_key_element_ids, d->params.hash_join.key_element_count);
				break;
			case OP_SORT_MERGE_SEMI_JOIN :
				free_positional_accessors(d->params.sort_merge_semi_join.left_key_element_ids, d->params.sort_merge_semi_join.key_element_count);
				free_positional_accessors(d->params.sort_merge_semi_join.right_key_element_ids, d->params.sort_merge_semi_join.key_element_count);
				free(d->params.sort_merge_semi_join.key_compare_direction);
				break;
			case OP_HASH_SEMI_JOIN :
				free_positional_accessors(d->params.hash_semi_join.left_key_element_ids, d->params.hash_semi_join.key_element_count);
				free_positional_accessors(d->params.hash_semi_join.right_key_element_ids, d->params.hash_semi_join.key_element_count);
				break;
			case OP_POINTER_LOOKUP :
				free_positional_accessors(d->params.pointer_lookup.partition_id_from_source_positional_accessor, 1);
				free_positional_accessors(d->params.pointer_lookup.tuple_pointer_from_source_positional_accessor, 1);
				break;
			case OP_BTREE_INDEX_SCAN :
				free_positional_accessors(d->params.btree_index_scan.conditions.start_from_key_pos, d->params.btree_index_scan.conditions.start_from_key_element_count);
				free_positional_accessors(d->params.btree_index_scan.conditions.last_until_key_pos, d->params.btree_index_scan.conditions.last_until_key_element_count);
				break;
			default :
				break;
		}

		// undo the consumers_count increments this operator descriptor's insert made on its input operator descriptor(s).
		// deleting most-recent-first guarantees every input descriptor still exists (inputs always have a lower index).
		// NOTE : this reads the cloned input-index arrays, so it must run before they are freed below.
		switch(d->type)
		{
			case OP_IDENTITY :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.identity.input_operator_index))->consumers_count--;
				break;
			case OP_ROW_RENAME :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.row_rename.input_operator_index))->consumers_count--;
				break;
			case OP_OFFSET_LIMIT :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.offset_limit.input_operator_index))->consumers_count--;
				break;
			case OP_SELECTION :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.selection.input_operator_index))->consumers_count--;
				break;
			case OP_CARDINALITY_MULTIPLIER :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.cardinality_multiplier.input_operator_index))->consumers_count--;
				break;
			case OP_FILTER_NULLS_AND_ABSENTEES :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.filter_NULLs_and_absentees.input_operator_index))->consumers_count--;
				break;
			case OP_PROJECTION :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.projection.input_operator_index))->consumers_count--;
				break;
			case OP_SCALAR_PROJECTION :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.scalar_projection.input_operator_index))->consumers_count--;
				break;
			case OP_SIMPLE_AGGREGATION :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.simple_aggregation.input_operator_index))->consumers_count--;
				break;
			case OP_SORT :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.sort.input_operator_index))->consumers_count--;
				break;
			case OP_SORTED_AGGREGATION :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.sorted_aggregation.input_operator_index))->consumers_count--;
				break;
			case OP_HASH_AGGREGATION :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.hash_aggregation.input_operator_index))->consumers_count--;
				break;
			case OP_SORTED_RUNNING_AGGREGATION :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.sorted_running_aggregation.input_operator_index))->consumers_count--;
				break;
			case OP_POINTER_LOOKUP :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.pointer_lookup.input_operator_index))->consumers_count--;
				break;
			case OP_BLOCK_NESTED_LOOP_JOIN :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.block_nested_loop_join.left_input_operator_index))->consumers_count--;
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.block_nested_loop_join.right_input_operator_index))->consumers_count--;
				break;
			case OP_SORT_MERGE_JOIN :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.sort_merge_join.left_input_operator_index))->consumers_count--;
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.sort_merge_join.right_input_operator_index))->consumers_count--;
				break;
			case OP_HASH_JOIN :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.hash_join.left_input_operator_index))->consumers_count--;
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.hash_join.right_input_operator_index))->consumers_count--;
				break;
			case OP_BTREE_INDEX_NESTED_LOOP_JOIN :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.btree_index_nested_loop_join.left_input_operator_index))->consumers_count--;
				break;
			case OP_BLOCK_NESTED_LOOP_SEMI_JOIN :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.block_nested_loop_semi_join.left_input_operator_index))->consumers_count--;
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.block_nested_loop_semi_join.right_input_operator_index))->consumers_count--;
				break;
			case OP_SORT_MERGE_SEMI_JOIN :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.sort_merge_semi_join.left_input_operator_index))->consumers_count--;
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.sort_merge_semi_join.right_input_operator_index))->consumers_count--;
				break;
			case OP_HASH_SEMI_JOIN :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.hash_semi_join.left_input_operator_index))->consumers_count--;
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.hash_semi_join.right_input_operator_index))->consumers_count--;
				break;
			case OP_BTREE_INDEX_NESTED_LOOP_SEMI_JOIN :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.btree_index_nested_loop_semi_join.left_input_operator_index))->consumers_count--;
				break;
			case OP_HASH_SET_OPS :
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.hash_set_ops.left_input_operator_index))->consumers_count--;
				((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.hash_set_ops.right_input_operator_index))->consumers_count--;
				break;
			case OP_UNION :
				for(uint64_t k = 0; k < d->params.union_op.input_operators_count; k++)
					((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.union_op.input_operator_indices[k]))->consumers_count--;
				break;
			case OP_MERGE_SORTED_INPUTS :
				for(uint64_t k = 0; k < d->params.merge_sorted_inputs.input_operators_count; k++)
					((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.merge_sorted_inputs.input_operator_indices[k]))->consumers_count--;
				break;
			case OP_SUB_QUERY_INJECTOR :
				if(d->params.sub_query_injector.has_left_input_operator_index)
					((operator_desc*) get_from_front_of_arraylist(&(qpd->operator_descriptors), d->params.sub_query_injector.left_input_operator_index))->consumers_count--;
				break;
			// leaf operators (constant_dataset, generator, stream_input, scan, btree_index_scan) consume from no input
			default :
				break;
		}

		// delete the aggregate_functions
		if(d->type == OP_SIMPLE_AGGREGATION)
		{
			for(uint32_t a = 0; a < d->params.simple_aggregation.aggregate_functions_count; a++)
			{
				aggregate_function* af = d->params.simple_aggregation.aggregate_functions[a];
				if(af != NULL && af->destroy_aggregate_function != NULL)
					af->destroy_aggregate_function(af);
			}
			free((d->params.simple_aggregation.aggregate_functions));
		}
		else if(d->type == OP_SORTED_AGGREGATION)
		{
			for(uint32_t a = 0; a < d->params.sorted_aggregation.aggregate_functions_count; a++)
			{
				aggregate_function* af = d->params.sorted_aggregation.aggregate_functions[a];
				if(af != NULL && af->destroy_aggregate_function != NULL)
					af->destroy_aggregate_function(af);
			}
			free((d->params.sorted_aggregation.aggregate_functions));
		}
		else if(d->type == OP_HASH_AGGREGATION)
		{
			for(uint32_t a = 0; a < d->params.hash_aggregation.aggregate_functions_count; a++)
			{
				aggregate_function* af = d->params.hash_aggregation.aggregate_functions[a];
				if(af != NULL && af->destroy_aggregate_function != NULL)
					af->destroy_aggregate_function(af);
			}
			free((d->params.hash_aggregation.aggregate_functions));
		}
		else if(d->type == OP_SORTED_RUNNING_AGGREGATION)
		{
			for(uint32_t a = 0; a < d->params.sorted_running_aggregation.aggregate_functions_count; a++)
			{
				aggregate_function* af = d->params.sorted_running_aggregation.aggregate_functions[a];
				if(af != NULL && af->destroy_aggregate_function != NULL)
					af->destroy_aggregate_function(af);
			}
			free((d->params.sorted_running_aggregation.aggregate_functions));
		}

		// free the cloned input index arrays
		if(d->type == OP_UNION)
			free(d->params.union_op.input_operator_indices);
		else if(d->type == OP_MERGE_SORTED_INPUTS)
			free(d->params.merge_sorted_inputs.input_operator_indices);

		if(d->type == OP_PROJECTION)
			free(d->params.projection.output_name);

		if(d->type == OP_ROW_RENAME)
		{
			free(d->params.row_rename.output_name);
			free_string_array(d->params.row_rename.column_names, d->params.row_rename.columns_count);
		}

		if(d->type == OP_SCAN)
		{
			if(d->params.scan.partition_indices != NULL)
				free(d->params.scan.partition_indices);
		}
		else if(d->type == OP_BTREE_INDEX_SCAN)
		{
			if(d->params.btree_index_scan.partition_indices != NULL)
				free(d->params.btree_index_scan.partition_indices);
		}

		if(d->type == OP_BTREE_INDEX_NESTED_LOOP_JOIN)
		{
			destroy_query_plan_descriptor(d->params.btree_index_nested_loop_join.btree_index_lookup_qpd);
		}
		else if(d->type == OP_BTREE_INDEX_NESTED_LOOP_SEMI_JOIN)
		{
			destroy_query_plan_descriptor(d->params.btree_index_nested_loop_semi_join.btree_index_lookup_qpd);
		}
		else if(d->type == OP_SUB_QUERY_INJECTOR)
		{
			destroy_query_plan_descriptor(d->params.sub_query_injector.sub_query_qpd);
		}

		// delete the expression evaluation context template, if this operator built one
		if(d->expr_eval_context != NULL)
		{
			delete_context_p_for_sql_expr_eval_context_for_rhendb(d->expr_eval_context->context_p);
			free(d->expr_eval_context);
		}

		free(d);

		// pop it off the stack only now that d is fully destroyed. do not shrink the arraylist's storage;
		// leave it as it is even if it becomes empty. then reset the descriptor's output_tuple_def to that
		// of the new most-recent operator (or NULL if none remain), undoing the insert's output_tuple_def set.
		pop_back_from_arraylist(&(qpd->operator_descriptors));

		if(get_element_count_arraylist(&(qpd->operator_descriptors)) > 0)
			qpd->output_tuple_def = ((const operator_desc*) get_back_of_arraylist(&(qpd->operator_descriptors)))->output_tuple_def;
		else
			qpd->output_tuple_def = NULL;
	}

	return 1;
}

// ---------------------------------------------------------------------------------------------------
// destroy : free everything the descriptor owns, like each operator's free_resources() does
// ---------------------------------------------------------------------------------------------------

void destroy_query_plan_descriptor(query_plan_desc* qpd)
{
	if(qpd == NULL)
		return;

	// undo the insertion of every operator descriptor, most-recent first, until the stack is empty
	while(destroy_most_recently_inserted_operator_descriptor(qpd));

	deinitialize_arraylist(&(qpd->operator_descriptors));

	free(qpd);
}