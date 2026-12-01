#include<rhendb/fetched_index.h>

fetched_index* fetch_index_from_catalog_manager(rhendb* rdb, const mvcc_snapshot* ss_p, fetched_table* ftabl, char* index_name, uint64_t index_id)
{
	// fetch the index itself, by name if we were given one, else by its id
	rhendb_index* index_info = NULL;
	if(index_name != NULL)
		index_info = get_catalog_object_by_name_from_catalog(&(rdb->cat_mgr), ss_p, RHENDB_INDEX, index_name);
	else
		index_info = get_catalog_object_by_id_from_catalog(&(rdb->cat_mgr), ss_p, RHENDB_INDEX, index_id);

	// no such table is visible to this snapshot
	if(index_info == NULL)
		return NULL;

	// make sure it belongs to the right table
	if(index_info->table_id != ftabl->table_info.id)
	{
		free(index_info);
		return NULL;
	}

	fetched_index* findx = malloc(sizeof(fetched_index));
	if(findx == NULL)
		exit(-1);

	findx->ftabl = ftabl;

	findx->index_info = *index_info;
	free(index_info);

	findx->index_fragments_attributes_info = get_attributes_for_catalog_object_from_catalog(&(rdb->cat_mgr), ss_p, findx->index_info.id, 0, &(findx->attributes_count));

	findx->index_fragments = get_index_fragments_for_index_from_catalog(&(rdb->cat_mgr), ss_p, findx->index_info.table_id, findx->index_info.id, &(findx->index_fragments_count));

	data_type_info* index_type_info = get_data_type_info_for_rhendb_index_from_catalog(&(rdb->cat_mgr), ss_p, &(findx->index_info));
	initialize_tuple_def(&(findx->index_record_def), index_type_info);

	findx->key_element_positions = NULL;
	findx->key_element_ids = NULL;
	findx->key_cmp_dirs = NULL;

	switch(findx->index_info.access_method)
	{
		case RHENDB_BTREE :
		{
			findx->key_element_ids = malloc(sizeof(positional_accessor) * (findx->attributes_count + 1));
			findx->key_element_positions = malloc(sizeof(uint32_t) * 2 * (findx->attributes_count + 1));
			findx->key_cmp_dirs = malloc(sizeof(compare_direction) * (findx->attributes_count + 1));
			for(uint32_t i = 0; i < (findx->attributes_count + 1); i++)
			{
				if(i < findx->attributes_count)
				{
					findx->key_element_positions[2*i+0] = 0;
					findx->key_element_positions[2*i+1] = i;
					findx->key_element_ids[i] = (positional_accessor){.positions = &(findx->key_element_positions[2*i]), .positions_length = 2};
					findx->key_cmp_dirs[i] = findx->index_fragments_attributes_info[i].cmp_dir;
				}
				else
				{
					findx->key_element_positions[2*i+0] = 1;
					findx->key_element_ids[i] = (positional_accessor){.positions = &(findx->key_element_positions[2*i]), .positions_length = 1};
					findx->key_cmp_dirs[i] = ASC;
				}
			}

			if(!init_bplus_tree_tuple_definitions(&(findx->bpttd), &(rdb->persistent_acid_rage_engine.pam_p->pas), &(findx->index_record_def), findx->key_element_ids, findx->key_cmp_dirs, findx->attributes_count+1))
				exit(-1);

			break;
		}
		case RHENDB_HASH :
		{
			findx->key_element_ids = malloc(sizeof(positional_accessor) * findx->attributes_count);
			findx->key_element_positions = malloc(sizeof(uint32_t) * 2 * findx->attributes_count);
			findx->key_cmp_dirs = NULL;
			for(uint32_t i = 0; i < findx->attributes_count; i++)
			{
				findx->key_element_positions[2*i+0] = 0;
				findx->key_element_positions[2*i+1] = i;
				findx->key_element_ids[i] = (positional_accessor){.positions = &(findx->key_element_positions[2*i]), .positions_length = 2};
			}

			if(!init_hash_table_tuple_definitions(&(findx->httd), &(rdb->persistent_acid_rage_engine.pam_p->pas), &(findx->index_record_def), findx->key_element_ids, findx->attributes_count, FNV_64_TUPLE_HASHER))
				exit(-1);

			break;
		}
		default :
		{
			printf("index type not supported\n");
			exit(-1);
		}
	}

	return findx;
}

void destroy_fetched_index(fetched_index* findx)
{
	if(findx->index_info.predicate_expr != NULL)
		free(findx->index_info.predicate_expr);

	for(uint64_t i = 0; i < findx->attributes_count; i++)
		if(findx->index_fragments_attributes_info[i].derived_from_expr != NULL)
			free(findx->index_fragments_attributes_info[i].derived_from_expr);

	free(findx->index_fragments_attributes_info);

	free(findx->index_fragments);

	destroy_type_info_recursively(findx->index_record_def.type_info, NULL);

	switch(findx->index_info.access_method)
	{
		case RHENDB_BTREE :
		{
			deinit_bplus_tree_tuple_definitions(&(findx->bpttd));
			break;
		}
		case RHENDB_HASH :
		{
			deinit_hash_table_tuple_definitions(&(findx->httd));
			break;
		}
		default :
		{
			printf("index type not supported\n");
			exit(-1);
		}
	}

	if(findx->key_element_positions != NULL)
		free(findx->key_element_positions);

	if(findx->key_element_ids != NULL)
		free(findx->key_element_ids);

	if(findx->key_cmp_dirs != NULL)
		free(findx->key_cmp_dirs);

	free(findx);
}

tuple_def* get_index_scan_output_tuple_def(rhendb* rdb, const fetched_index* findx, int output_flags)
{
	if(output_flags == 0)
		return NULL;

	if(MUST_OUTPUT_MVCC_HEADER(output_flags)) // index tuples have no mvcc header
		return NULL;

	tuple_def* output_tuple_def = malloc(sizeof(tuple_def));
	data_type_info* output_dti = malloc(sizeof_tuple_data_type_info(5)); // may be over allocation

	uint32_t output_dti_element_count = 0;
	uint64_t output_tuple_max_size = 8;

	if(MUST_OUTPUT_TABLE_ID(output_flags))
	{
		strncpy(output_dti->containees[output_dti_element_count].field_name, "table_id", 64);
		output_dti->containees[output_dti_element_count].al.type_info = UINT_NON_NULLABLE[8];

		output_tuple_max_size += 8;
		output_dti_element_count++;
	}

	if(MUST_OUTPUT_PARTITION_ID(output_flags))
	{
		strncpy(output_dti->containees[output_dti_element_count].field_name, "partition_id", 64);
		output_dti->containees[output_dti_element_count].al.type_info = UINT_NON_NULLABLE[8];

		output_tuple_max_size += 8;
		output_dti_element_count++;
	}

	if(MUST_OUTPUT_TUPLE_POINTER(output_flags))
	{
		strncpy(output_dti->containees[output_dti_element_count].field_name, "tuple_pointer", 64);
		output_dti->containees[output_dti_element_count].al.type_info = &(rdb->persistent_acid_rage_engine.pam_p->pas.tuple_pointer_type_info);

		output_tuple_max_size += sizeof(tuple_pointer);
		output_dti_element_count++;
	}

	if(MUST_OUTPUT_INDEX_TUPLE(output_flags))
	{
		strncpy(output_dti->containees[output_dti_element_count].field_name, findx->index_info.name, 64);
		output_dti->containees[output_dti_element_count].al.type_info = findx->index_record_def.type_info->containees[0].al.type_info;

		output_tuple_max_size += output_dti->containees[output_dti_element_count].al.type_info->is_variable_sized ? (8 + output_dti->containees[output_dti_element_count].al.type_info->max_size) : (1 + output_dti->containees[output_dti_element_count].al.type_info->size);
		output_dti_element_count++;
	}

	initialize_tuple_data_type_info(output_dti, findx->index_info.name, 0, output_tuple_max_size, output_dti_element_count);

	initialize_tuple_def(output_tuple_def, output_dti);

	return output_tuple_def;
}

void* project_to_index_scan_output_tuple_def(rhendb* rdb, const tuple_def* output_tuple_def, const fetched_index* findx, uint64_t partition_index_in_info, const void* index_record, int output_flags)
{
	void* output_tuple = malloc(get_maximum_tuple_size(output_tuple_def));
	init_tuple(output_tuple_def, output_tuple);

	uint32_t attr_index = 0;

	if(MUST_OUTPUT_TABLE_ID(output_flags))
	{
		set_element_in_tuple(output_tuple_def, STATIC_POSITION(attr_index), output_tuple, &((datum){.uint_value = findx->ftabl->table_info.id}), UINT32_MAX);
		attr_index++;
	}

	if(MUST_OUTPUT_PARTITION_ID(output_flags))
	{
		set_element_in_tuple(output_tuple_def, STATIC_POSITION(attr_index), output_tuple, &((datum){.uint_value = findx->ftabl->table_partitions_info[partition_index_in_info].partition_id}), UINT32_MAX);
		attr_index++;
	}

	if(MUST_OUTPUT_TUPLE_POINTER(output_flags))
	{
		set_element_in_tuple_from_tuple(output_tuple_def, STATIC_POSITION(attr_index), output_tuple, &(findx->index_record_def), STATIC_POSITION(1), index_record, UINT32_MAX);
		attr_index++;
	}

	if(MUST_OUTPUT_INDEX_TUPLE(output_flags))
	{
		set_element_in_tuple_from_tuple(output_tuple_def, STATIC_POSITION(attr_index), output_tuple, &(findx->index_record_def), STATIC_POSITION(0), index_record, UINT32_MAX);
		attr_index++;
	}

	output_tuple = realloc(output_tuple, get_tuple_size(output_tuple_def, output_tuple));
	return output_tuple;
}

void destroy_index_scan_output_tuple_def(tuple_def* output_tuple_def, int output_flags)
{
	if(output_tuple_def == NULL)
		return ;

	free(output_tuple_def->type_info);
	free(output_tuple_def);
}
