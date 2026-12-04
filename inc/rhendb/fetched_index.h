#ifndef FETCHED_INDEX_H
#define FETCHED_INDEX_H

#include<rhendb/rhendb.h>
#include<rhendb/transaction.h>
#include<rhendb/fetched_table.h>

#include<tupleindexer/bplus_tree/bplus_tree_tuple_definitions.h>
#include<tupleindexer/hash_table/hash_table_tuple_definitions.h>

typedef struct fetched_index fetched_index;
struct fetched_index
{
	fetched_table* ftabl;

	rhendb_index index_info;

	uint64_t attributes_count;
	rhendb_attribute* index_fragments_attributes_info;

	uint64_t index_fragments_count;
	rhendb_index_fragment* index_fragments;

	tuple_def index_record_def;

	union
	{
		bplus_tree_tuple_defs bpttd;
		hash_table_tuple_defs httd;
	};

	// to be freed if alloctaed by the fetched_index
	uint32_t* key_element_positions;
	positional_accessor* key_element_ids;
	compare_direction* key_cmp_dirs;
};

fetched_index* fetch_index_from_catalog_manager(rhendb* rdb, const mvcc_snapshot* ss_p, fetched_table* ftabl, char* index_name, uint64_t index_id);

void destroy_fetched_index(fetched_index* findx);

// these 3 functions take care of the output of the index_scan
tuple_def* get_index_scan_output_tuple_def(rhendb* rdb, const fetched_index* findx, int output_flags);
void* project_to_index_scan_output_tuple_def(rhendb* rdb, const tuple_def* output_tuple_def, const fetched_index* findx, uint64_t partition_index_in_info, const void* index_record, int output_flags);
void destroy_index_scan_output_tuple_def(tuple_def* output_tuple_def, int output_flags);

// below 2 function only considers the attributes_count as the key itself
int can_make_key_tuple_for_fetched_index(const fetched_index* findx, const tuple_def* src_def, positional_accessor* src_key_pos, uint32_t concerned_key_element_count);
// if the above function succeeds you can call the below function
// the below function only fails on size constraints then, if so such a tuple can not exist in the index for those columns
void* make_key_tuple_for_fetched_index(const fetched_index* findx, const void* src_tuple, const tuple_def* src_def, positional_accessor* src_key_pos, uint32_t concerned_key_element_count, transaction* tx);

#endif