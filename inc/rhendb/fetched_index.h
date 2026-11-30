#ifndef FETCHED_INDEX_H
#define FETCHED_INDEX_H

#include<rhendb/rhendb.h>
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

#endif