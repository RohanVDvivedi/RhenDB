#include<rhendb/fetched_index.h>

fetched_index* fetch_index_from_catalog_manager(rhendb* rdb, const mvcc_snapshot* ss_p, fetched_table* ftabl, uint64_t index_id)
{
	return NULL;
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
		default :
		{
			printf("index type not supported\n");
			exit(-1);
		}
	}

	if(findx->key_element_positions != NULL)
		free(findx->key_element_positions);

	if(findx->key_cmp_dirs != NULL)
		free(findx->key_cmp_dirs);
}