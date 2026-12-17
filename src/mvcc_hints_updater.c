#include<rhendb/mvcc_hints_updater.h>

#define EXPANSION_FACTOR 1.5
function_definitions_value_arraylist(tuple_indices_list, uint32_t, )

int update_mvcc_hints_on_page(uint64_t page_id, const tuple_indices_list* tuple_indices, const tuple_def* tpl_d, rhendb* rdb)
{
	// if there are none in the list, return immediately
	if(tuple_indices != NULL && is_empty_tuple_indices_list(tuple_indices))
		return 1;

	// get the engine to work with
	rage_engine* engine = &(rdb->persistent_acid_rage_engine);

	// init mvcc_def
	tuple_def mvcc_def;
	initialize_tuple_def(&mvcc_def, rdb->mvcc_hdr_type_info);

	// do this changes in a new mini transaction
	uint64_t page_latches_to_be_borrowed = 0;
	int abort_error = 0;
	void* min_tx_id = engine->allot_new_sub_transaction_id(engine->context, page_latches_to_be_borrowed);

	// lock the page to be modified/tested for hint bits updates
	persistent_page ppage = acquire_persistent_page_with_lock(engine->pam_p, min_tx_id, page_id, WRITE_LOCK, &abort_error);;
	if(abort_error)
		goto COMPLETE;

	// do the update for all the requested tuples
	// if tuple_indices is NULL, read and update all of them
	uint32_t tuple_count = get_tuple_count_on_persistent_page(&ppage, engine->pam_p->pas.page_size, &(tpl_d->size_def));
	for(uint32_t i = 0; i < ((tuple_indices == NULL) ? tuple_count : get_element_count_tuple_indices_list(tuple_indices)); i++)
	{
		uint32_t tuple_index = (tuple_indices == NULL) ? i : (*(get_from_front_of_tuple_indices_list(tuple_indices, i)));

		// skip if out of bounds
		if(tuple_index >= tuple_count)
			continue;

		// get the tuple, if NULL skip
		const void* heap_record = get_nth_tuple_on_persistent_page(&ppage, engine->pam_p->pas.page_size, &(tpl_d->size_def), tuple_index);
		if(heap_record == NULL)
			continue;

		// fetch mvcc header from this tuple from it's first position, STATIC_POSITION(1) has the whole tuple in it
		mvcc_header mvcchdr;
		{
			const data_type_info* dti_temp;
			datum datum_temp;
			get_value_from_element_from_tuple(&datum_temp, &dti_temp, tpl_d, STATIC_POSITION(0), heap_record);
			read_mvcc_header(&mvcchdr, datum_temp.tuple_value, &mvcc_def);
		}

		// check if mvcc hints have to be updated, if nothing to update skip this tuple
		if(!requires_mvcc_header_hints_rewrite(&mvcchdr, &(rdb->tsg)))
			continue;

		// serialize the mvcc header
		char mvcc_header_serialized[sizeof(mvcc_header)];
		{
			init_tuple(&mvcc_def, mvcc_header_serialized);
			write_mvcc_header(mvcc_header_serialized, &mvcc_def, &mvcchdr);
		}

		// set new mvcc header on the page
		set_element_in_tuple_in_place_on_persistent_page(engine->pmm_p, min_tx_id, &ppage, engine->pam_p->pas.page_size, tpl_d, tuple_index, STATIC_POSITION(0), &((datum){.tuple_value = mvcc_header_serialized}), &abort_error);
		if(abort_error)
		{
			release_lock_on_persistent_page(engine->pam_p, min_tx_id, &ppage, NONE_OPTION, &abort_error);
			goto COMPLETE;
		}
	}

	// release lock on the page
	release_lock_on_persistent_page(engine->pam_p, min_tx_id, &ppage, NONE_OPTION, &abort_error);
	if(abort_error)
		goto COMPLETE;

	COMPLETE:

	// complete mini transaction
	engine->complete_sub_transaction(engine->context, min_tx_id, 0, NULL, 0, &page_latches_to_be_borrowed);

	// failure is only if abort error was received
	if(abort_error)
		return 0;
	return 1;
}