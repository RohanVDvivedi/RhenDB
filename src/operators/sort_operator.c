#include<rhendb/query_plan.h>
#include<rhendb/operator_error_codes.h>

#include<rhendb/function_compare.h>

#include<rhendb/interim_tuple_store_sort.h>

#include<rhendb/tuples_down_counter.h>

#define MAX_LEVELS 70

typedef struct op_state op_state;
struct op_state
{
	operator* input_operator;

	// a run that is still accumulating tuples, when it reaches or exceeds min_run_size, it is sorted and pushed into sorted_runs at log(unsorted_run->next_tuple_offset)/log(2) position
	interim_tuple_store* unsorted_run;

	// MAX_LEVELS number of linkedlist-s of sorted interim_tuple_storel-s
	linkedlist sorted_runs[MAX_LEVELS];
	uint64_t sorted_runs_count[MAX_LEVELS];

	uint64_t total_sorted_runs_count;

	// once everything is almost merged, put all the remaining runs here to consume and produce outputs
	pheap output_runs;
	uint64_t output_runs_count;
	datum* output_runs_keys;
	unsigned int result_counter_inited:1;
	tuples_down_counter result_counter;

	// derieved information
	const data_type_info** key_dtis;
};

// returns the level it was put in
static uint32_t sort_unsorted_run_and_produce_sorted_run(operator* o)
{
	op_state* this_state = o->state;

	tuples_down_counter result_counter = this_state->result_counter;

	// unsorted_run is always kept in open state, so we do this as a convention
	open_file_for_interim_tuple_store(this_state->unsorted_run);

	interim_tuple_store* ots_p = sort_interim_tuples(this_state->unsorted_run, result_counter, o->desc->output_tuple_def, o->desc->params.sort.key_element_ids, o->desc->params.sort.key_compare_direction, o->desc->params.sort.key_element_count, o->self_query_plan->desc->curr_tx);

	delete_interim_tuple_store(this_state->unsorted_run);
	this_state->unsorted_run = NULL;

	uint32_t level = log2((double)get_total_bytes_in_interim_tuple_store(ots_p));

	// this new run won't be in use for long, so close it's file
	close_file_for_interim_tuple_store(ots_p);

	insert_tail_in_linkedlist(&(this_state->sorted_runs[level]), ots_p);
	this_state->sorted_runs_count[level]++;
	this_state->total_sorted_runs_count++;

	return level;
}

// we materialize, the keys in its_p->embed_ptrs[0], using it as datum[] having key_element_count elements long
static void revise_materialized_keys_in_interim_tuple_store(operator* o, interim_tuple_store* its_p)
{
	for(uint32_t j = 0; j < o->desc->params.sort.key_element_count; j++)
	{
		const data_type_info* dti_temp;
		if(!get_value_from_element_from_tuple(&(((datum*)(its_p->embed_ptrs[0]))[j]), &dti_temp, o->desc->output_tuple_def, o->desc->params.sort.key_element_ids[j], its_p->embed_regions[0].tuple))
			((datum*)(its_p->embed_ptrs[0]))[j] = (*NULL_DATUM);
	}
}

// comparator to compare materialized tuples at its_p->embed_ptrs[0]
static int compare_interim_tuple_stores_for_pheap_runs(const void* o_vp, const void* its1_vp, const void* its2_vp)
{
	const operator* o = o_vp;
	const op_state* this_state = o->state;

	const interim_tuple_store* its1_p = its1_vp;
	const interim_tuple_store* its2_p = its2_vp;

	return compare_datums3_rhendb(its1_p->embed_ptrs[0], its2_p->embed_ptrs[0], this_state->key_dtis, o->desc->params.sort.key_compare_direction, o->desc->params.sort.key_element_count, o->self_query_plan->desc->curr_tx);
}

// returns the level output was put in
// on_success makes input_runs an empty linkedlist
static uint64_t merge_runs_into_run_job(operator* o, linkedlist* input_runs)
{
	op_state* this_state = o->state;

	tuples_down_counter result_counter = this_state->result_counter;

	// malloc keys a datum[], to be used by all the runs existing in pheap until they are all merged and destroyed
	datum* keys = malloc(o->desc->params.sort.N_way_sort * o->desc->params.sort.key_element_count * sizeof(datum));

	// open runs
	pheap mergeable_open_runs;
	initialize_pheap(&mergeable_open_runs, MIN_HEAP, LEFTIST, &contexted_comparator(o, compare_interim_tuple_stores_for_pheap_runs), offsetof(interim_tuple_store, embed_node_php));

	uint64_t total_output_size_in_bytes = 0;
	uint64_t total_input_runs_count = 0;

	// populate runs in mergeable_open_runs
	while(!is_empty_linkedlist(input_runs))
	{
		interim_tuple_store* its_p = (interim_tuple_store*) get_head_of_linkedlist(input_runs);
		remove_head_from_linkedlist(input_runs);

		// we need the run open for merging it, sorter makes sure to open and close runs to reduce file descriptor ulimit usage
		open_file_for_interim_tuple_store(its_p);

		if(!mmap_for_reading_tuple(its_p, &(its_p->embed_regions[0]), 0, &(o->desc->output_tuple_def->size_def), o->desc->params.sort.min_run_size))
			delete_interim_tuple_store(its_p);
		else
		{
			// comes here only if mmap succeeds, will happen always, unless the run is empty

			// embed_ptrs[0] is used to store the materialized keys
			its_p->embed_ptrs[0] = &(keys[(total_input_runs_count++) * (o->desc->params.sort.key_element_count)]);

			// revise materialized keys before pushing it to mergeable_open_runs
			revise_materialized_keys_in_interim_tuple_store(o, its_p);

			push_to_pheap(&mergeable_open_runs, its_p);
			total_output_size_in_bytes += get_total_bytes_in_interim_tuple_store(its_p);
		}
	}

	// create output run
	interim_tuple_store* output_its_p = get_new_interim_tuple_store(total_output_size_in_bytes);

	// merge all one by one from the top into output_its_p or produce them if possible
	while(!is_empty_pheap(&mergeable_open_runs) && can_decrement_tuples_down_counter(&result_counter))
	{
		interim_tuple_store* its_p = (interim_tuple_store*) get_top_of_pheap(&mergeable_open_runs);

		// copy the top tuple of its_p into (append it to) output_its_p
		decrement_tuples_down_counter(&result_counter);
		append_tuple_to_interim_tuple_store2(output_its_p, &(output_its_p->embed_regions[0]), its_p->embed_regions[0].tuple, &(o->desc->output_tuple_def->size_def), o->desc->params.sort.min_run_size);

		// go next on its_p, and insert it back into mergeable_open_runs
		{
			uint64_t next_tuple_offset = next_tuple_offset_for_interim_tuple_region(&(its_p->embed_regions[0]));
			if(!mmap_for_reading_tuple(its_p, &(its_p->embed_regions[0]), next_tuple_offset, &(o->desc->output_tuple_def->size_def), o->desc->params.sort.min_run_size))
			{
				// implies there are no more tuples

				total_input_runs_count--;
				remove_from_pheap(&mergeable_open_runs, its_p);

				unmap_all_embed_regions_in_interim_tuple_store(its_p);
				delete_interim_tuple_store(its_p);
			}
			else
			{
				// revise materialized keys before heapify-ing it in mergeable_open_runs
				revise_materialized_keys_in_interim_tuple_store(o, its_p);

				heapify_for_in_pheap(&mergeable_open_runs, its_p);
			}
		}
	}

	// destroy if any is still remaining
	if(!is_empty_pheap(&mergeable_open_runs))
		remove_all_from_pheap(&mergeable_open_runs, DELETE_ON_NOTIFY_FOR_INTERIM_TUPLE_STORE);

	// free the keys
	free(keys);

	// unmap the write-side region
	unmap_all_embed_regions_in_interim_tuple_store(output_its_p);

	uint32_t level = log2(get_total_bytes_in_interim_tuple_store(output_its_p));

	// this new run won't be in use for long, so close it's file
	close_file_for_interim_tuple_store(output_its_p);

	insert_tail_in_linkedlist(&(this_state->sorted_runs[level]), output_its_p);
	this_state->sorted_runs_count[level]++;
	this_state->total_sorted_runs_count++;

	return level;
}

static void insert_one_in_output_runs(operator* o, interim_tuple_store* its_p)
{
	op_state* this_state = o->state;

	if(this_state->output_runs_keys == NULL)
		this_state->output_runs_keys = malloc(o->desc->params.sort.N_way_sort * o->desc->params.sort.key_element_count * sizeof(datum));

	// we need the run open for merging it, sorter makes sure to open and close runs to reduce file descriptor ulimit usage
	open_file_for_interim_tuple_store(its_p);

	if(!mmap_for_reading_tuple(its_p, &(its_p->embed_regions[0]), 0, &(o->desc->output_tuple_def->size_def), o->desc->params.sort.min_run_size))
		delete_interim_tuple_store(its_p);
	else
	{
		// comes here only if mmap succeeds, will happen always, unless the run is empty

		// embed_ptrs[0] is used to store the materialized keys
		its_p->embed_ptrs[0] = &(this_state->output_runs_keys[this_state->output_runs_count * o->desc->params.sort.key_element_count]);

		// revise materialized keys before pushing it to output_runs
		revise_materialized_keys_in_interim_tuple_store(o, its_p);

		push_to_pheap(&(this_state->output_runs), its_p);

		this_state->output_runs_count++;
	}
}

static void* get_one_from_output_runs(operator* o)
{
	op_state* this_state = o->state;

	if(is_empty_pheap(&(this_state->output_runs)))
		return NULL;

	if(!can_decrement_tuples_down_counter(&(this_state->result_counter)))
		return NULL;

	interim_tuple_store* its_p = (interim_tuple_store*) get_top_of_pheap(&(this_state->output_runs));

	// copy the top tuple of its_p into output_tuple
	decrement_tuples_down_counter(&(this_state->result_counter));
	void* output_tuple = malloc(get_tuple_size(o->desc->output_tuple_def, its_p->embed_regions[0].tuple));
	memmove(output_tuple, its_p->embed_regions[0].tuple, get_tuple_size(o->desc->output_tuple_def, its_p->embed_regions[0].tuple));

	// go next on its_p, and insert it back into mergeable_open_runs
	{
		uint64_t next_tuple_offset = next_tuple_offset_for_interim_tuple_region(&(its_p->embed_regions[0]));
		if(!mmap_for_reading_tuple(its_p, &(its_p->embed_regions[0]), next_tuple_offset, &(o->desc->output_tuple_def->size_def), o->desc->params.sort.min_run_size))
		{
			this_state->output_runs_count--;
			remove_from_pheap(&(this_state->output_runs), its_p);

			unmap_all_embed_regions_in_interim_tuple_store(its_p);
			delete_interim_tuple_store(its_p);
		}
		else
		{
			// revise materialized keys before heapify-ing it in mergeable_open_runs
			revise_materialized_keys_in_interim_tuple_store(o, its_p);

			heapify_for_in_pheap(&(this_state->output_runs), its_p);
		}
	}

	return output_tuple;
}

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	if(!this_state->result_counter_inited)
	{
		if(o->desc->params.sort.result_counter_expr != NULL)
		{
			int expr_error_code = 0;

			data_type_info* counter_dti = infer_projected_type_sql_expr_for_rhendb(o->desc->params.sort.result_counter_expr, o->desc->expr_eval_context, &expr_error_code);
			if(expr_error_code)
			{
				(*error_code) = COUNTER_INVALID_ERROR_IN_OPERATOR;
				o->destroy_state(o);
				return NULL;
			}

			projected_value counter_val = project_using_evaluate_sql_expr_for_rhendb(o->desc->params.sort.result_counter_expr, o->desc->expr_eval_context, counter_dti, &expr_error_code);
			if(expr_error_code)
			{
				(*error_code) = COUNTER_INVALID_ERROR_IN_OPERATOR;
				o->destroy_state(o);
				return NULL;
			}

			if(compare_datum_rhendb(&(counter_val.value), counter_dti, &((const datum){.uint_value = 0}), UINT_NON_NULLABLE[8], o->self_query_plan->desc->curr_tx) <= 0) // NULL or lesser than equal to 0, then start from beginning
			{
				destroy_projected_value(counter_val);
				// so we produce nothing
				o->destroy_state(o);
				return NULL;
			}
			else if(compare_datum_rhendb(&(counter_val.value), counter_dti, &((const datum){.uint_value = UINT64_MAX}), UINT_NON_NULLABLE[8], o->self_query_plan->desc->curr_tx) >= 0) // too big of a number, taken as infinity
				this_state->result_counter = TUPLES_DOWN_COUNTER_INF;
			else
			{
				if(counter_dti->type == BIT_FIELD || counter_dti->type == UINT)
					this_state->result_counter = TUPLES_DOWN_COUNTER_FIN(counter_val.value.uint_value);
				else if(counter_dti->type == INT)
					this_state->result_counter = TUPLES_DOWN_COUNTER_FIN(counter_val.value.int_value);
				else if(counter_dti->type == LARGE_UINT)
					this_state->result_counter = TUPLES_DOWN_COUNTER_FIN(counter_val.value.large_uint_value.limbs[0]);
				else if(counter_dti->type == LARGE_INT)
					this_state->result_counter = TUPLES_DOWN_COUNTER_FIN(counter_val.value.large_int_value.raw_uint_value.limbs[0]);
			}

			destroy_projected_value(counter_val);
		}

		this_state->result_counter_inited = 1;
	}

	if(this_state->input_operator != NULL)
	{
		while(1)
		{
			// get next tuple until we get tuples from input_operator
			// if there is no more tuple break out of the loop
			// on error, destroy state and exit
			void* tuple = this_state->input_operator->next_tuple(this_state->input_operator, error_code);
			if(tuple == NULL)
			{
				if(*error_code)
				{
					o->destroy_state(o);
					return NULL;
				}
				else // input exhausted
				{
					this_state->input_operator->destroy_state(this_state->input_operator);
					this_state->input_operator = NULL;
					break;
				}
			}

			// insert it in unsorted_run
			if(this_state->unsorted_run == NULL)
				this_state->unsorted_run = get_new_interim_tuple_store(o->desc->params.sort.min_run_size);
			append_tuple_to_interim_tuple_store2(this_state->unsorted_run, &(this_state->unsorted_run->embed_regions[0]), tuple, &(o->desc->output_tuple_def->size_def), o->desc->params.sort.min_run_size);
			free(tuple);

			// if the unsorted run exceeds make it sorted and record it's level
			if(this_state->unsorted_run->next_tuple_offset >= o->desc->params.sort.min_run_size)
			{
				uint64_t level = sort_unsorted_run_and_produce_sorted_run(o);

				// now run a merging loop and keep updating the level, until the level in context has more than or equal to the N_way_sort number of runs
				while(this_state->sorted_runs_count[level] >= o->desc->params.sort.N_way_sort)
				{
					linkedlist runs_to_merge;
					initialize_linkedlist(&runs_to_merge, offsetof(interim_tuple_store, embed_node_ll));
					insert_all_at_head_in_linkedlist(&runs_to_merge, &(this_state->sorted_runs[level]));

					this_state->total_sorted_runs_count -= this_state->sorted_runs_count[level];
					this_state->sorted_runs_count[level] = 0;

					level = merge_runs_into_run_job(o, &runs_to_merge);
				}
			}
		}

		// sort the final partial run, if any tuples remain in it
		// and do exactly what you do when unsorted_run overflows
		if(this_state->unsorted_run != NULL)
		{
			uint64_t level = sort_unsorted_run_and_produce_sorted_run(o);

			// now run a merging loop and keep updating the level, until the level in context has more than or equal to the N_way_sort number of runs
			while(this_state->sorted_runs_count[level] >= o->desc->params.sort.N_way_sort)
			{
				linkedlist runs_to_merge;
				initialize_linkedlist(&runs_to_merge, offsetof(interim_tuple_store, embed_node_ll));
				insert_all_at_head_in_linkedlist(&runs_to_merge, &(this_state->sorted_runs[level]));

				this_state->total_sorted_runs_count -= this_state->sorted_runs_count[level];
				this_state->sorted_runs_count[level] = 0;

				level = merge_runs_into_run_job(o, &runs_to_merge);
			}
		}

		// if no tuple was ever produced (this_state->total_sorted_runs_count == 0 and unsorted_run == NULL), destroy and exit
		if(this_state->total_sorted_runs_count == 0)
		{
			o->destroy_state(o);
			return NULL;
		}

		while(this_state->total_sorted_runs_count > o->desc->params.sort.N_way_sort)
		{
			// now run a loop on all levels, and put them in linkedlist and ask to be merged
			// gather at most N_way_sort runs (the keys buffer in a merge job is sized for N_way_sort runs)
			linkedlist runs_to_merge;
			initialize_linkedlist(&runs_to_merge, offsetof(interim_tuple_store, embed_node_ll));

			uint64_t gathered = 0;
			for(uint32_t level = 0; level < MAX_LEVELS && gathered < o->desc->params.sort.N_way_sort; level++)
			{
				while(gathered < o->desc->params.sort.N_way_sort && !is_empty_linkedlist(&(this_state->sorted_runs[level])))
				{
					interim_tuple_store* run = (interim_tuple_store*) get_head_of_linkedlist(&(this_state->sorted_runs[level]));
					remove_head_from_linkedlist(&(this_state->sorted_runs[level]));
					this_state->sorted_runs_count[level]--;
					this_state->total_sorted_runs_count--;
					insert_tail_in_linkedlist(&runs_to_merge, run);
					gathered++;
				}
			}

			// merge job re-inserts the single merged run
			merge_runs_into_run_job(o, &runs_to_merge);
		}

		// now collect them all in output_runs to start producing them
		for(uint32_t level = 0; level < MAX_LEVELS; level++)
		{
			while(!is_empty_linkedlist(&(this_state->sorted_runs[level])))
			{
				interim_tuple_store* run = (interim_tuple_store*) get_head_of_linkedlist(&(this_state->sorted_runs[level]));
				remove_head_from_linkedlist(&(this_state->sorted_runs[level]));
				this_state->sorted_runs_count[level]--;
				this_state->total_sorted_runs_count--;

				insert_one_in_output_runs(o, run);
			}
		}
	}

	void* output_tuple = get_one_from_output_runs(o);
	if(output_tuple == NULL)
	{
		o->destroy_state(o);
		return NULL;
	}

	return output_tuple;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		if(this_state->input_operator != NULL)
			this_state->input_operator->destroy_state(this_state->input_operator);

		if(this_state->unsorted_run != NULL)
		{
			open_file_for_interim_tuple_store(this_state->unsorted_run);
			delete_interim_tuple_store(this_state->unsorted_run);
		}

		for(int i = 0; i < MAX_LEVELS; i++)
			while(!is_empty_linkedlist(&(this_state->sorted_runs[i])))
			{
				interim_tuple_store* its_p = (interim_tuple_store*) get_head_of_linkedlist(&(this_state->sorted_runs[i]));
				remove_head_from_linkedlist(&(this_state->sorted_runs[i]));
				open_file_for_interim_tuple_store(its_p);
				delete_interim_tuple_store(its_p);
			}

		if(!is_empty_pheap(&(this_state->output_runs)))
			remove_all_from_pheap(&(this_state->output_runs), DELETE_ON_NOTIFY_FOR_INTERIM_TUPLE_STORE);

		if(this_state->output_runs_keys != NULL)
			free(this_state->output_runs_keys);

		free(this_state->key_dtis);

		free(this_state);
	}
	o->state = NULL;
}

void open_sort_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.sort.input_operator_index);

	this_state->unsorted_run = NULL;

	for(uint32_t i = 0; i < MAX_LEVELS; i++)
	{
		initialize_linkedlist(&(this_state->sorted_runs[i]), offsetof(interim_tuple_store, embed_node_ll));
		this_state->sorted_runs_count[i] = 0;
	}

	this_state->total_sorted_runs_count = 0;

	initialize_pheap(&(this_state->output_runs), MIN_HEAP, LEFTIST, &contexted_comparator(o, compare_interim_tuple_stores_for_pheap_runs), offsetof(interim_tuple_store, embed_node_php));
	this_state->output_runs_count = 0;
	this_state->output_runs_keys = NULL;
	this_state->result_counter_inited = 0;
	this_state->result_counter = TUPLES_DOWN_COUNTER_INF;

	this_state->key_dtis = malloc(sizeof(data_type_info*) * o->desc->params.sort.key_element_count);
	for(uint32_t j = 0; j < o->desc->params.sort.key_element_count; j++)
		this_state->key_dtis[j] = get_type_info_for_element_from_tuple_def(o->desc->output_tuple_def, o->desc->params.sort.key_element_ids[j]);

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}