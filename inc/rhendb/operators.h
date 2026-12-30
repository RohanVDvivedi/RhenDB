#ifndef OPERATORS_H
#define OPERATORS_H

#include<rhendb/query_plan.h>
#include<rhendb/operator_error_codes.h>

/*
	These functions are only meant to create the state and populate next_tuple() and destroy_state() callbacks in their operator struct
*/

void open_constant_dataset_operator(operator* o);
void open_generator_operator(operator* o);
void open_stream_input_operator(operator* o);

//-------------------------------------

void open_identity_operator(operator* o);
void open_row_rename_operator(operator* o);
void open_offset_limit_operator(operator* o);

//-------------------------------------

void open_selection_operator(operator* o);
void open_cardinality_multiplier_operator(operator* o);
void open_filter_NULLs_and_absentees_operator(operator* o);
void open_projection_operator(operator* o);
void open_scalar_projection_operator(operator* o);

//-------------------------------------

void open_union_operator(operator* o);
void open_merge_sorted_inputs_operator(operator* o);

//-------------------------------------

void open_simple_aggregation_operator(operator* o);

//-------------------------------------

void open_sort_operator(operator* o);

//-------------------------------------

void open_sorted_aggregation_operator(operator* o);
void open_hash_aggregation_operator(operator* o);

//-------------------------------------

void open_sorted_running_aggregation_operator(operator* o);

//-------------------------------------

void open_block_nested_loop_join_operator(operator* o);

//-------------------------------------

void open_sort_merge_join_operator(operator* o);
void open_hash_join_operator(operator* o);

//-------------------------------------

void open_block_nested_loop_semi_join_operator(operator* o);

//-------------------------------------

void open_sort_merge_semi_join_operator(operator* o);
void open_hash_semi_join_operator(operator* o);

//-------------------------------------

void open_hash_set_ops_operator(operator* o);

//-------------------------------------

void open_scan_operator(operator* o);
void open_pointer_lookup_operator(operator* o);

//-------------------------------------

void open_btree_index_scan_operator(operator* o);

//-------------------------------------

void open_btree_index_nested_loop_join_operator(operator* o);
void open_btree_index_nested_loop_semi_join_operator(operator* o);

//-------------------------------------

void open_sub_query_injector_operator(operator* o);

#endif