#include<rhendb/query_plan.h>

#include<rhendb/cash_table.h>
#include<rhendb/grash_table.h>

#include<rhendb/set_ops_type.h>

#define INIT_BUCKET_COUNT 64
#define MAX_LOAD_FACTOR 1.3

// the whole input tuple is the key for a set operation
static const positional_accessor set_ops_key_element_ids[1] = {SELF};

typedef struct op_state op_state;
struct op_state
{
	operator* right_input_operator;
	operator* left_input_operator;

	const tuple_def* left_tuple_def;
	const tuple_def* right_tuple_def;

	// in_memory state : each distinct row carries its cardinality in state_u

	cash_table* right_cash;
	cash_table* left_cash;

	// spilling state

	grash_table* right_grash;
	grash_table* left_grash;

	cash_table* right_grash_index;
	cash_table* left_grash_index;

	grash_table_node* right_curr_node; // current node being probed
	grash_table_node* left_curr_node; // current node from which keys are selected to be probed

	unsigned int curr_nodes_processed:1; // suggests if right_curr_node and left_curr_node should be advanced

	uint64_t left_curr_node_offset;
	uint64_t right_curr_node_offset;

	// the distinct left row currently being produced, and the number of times it still needs to be produced
	cash_table_entry* left_curr_entry;
	uint64_t left_tuple_remaining_produce_count;
	uint32_t left_curr_entry_tuple_size;

	// probe key

	unsigned int is_valid_left_probe_key:1;
	cash_table_entry left_probe_key;
};

// probe right_table for the current left entry's key and reconcile the counts into the number of times it must be produced
static uint64_t get_left_tuple_produce_count(operator* o, cash_table_entry* left_entry, cash_table* right_table)
{
	op_state* this_state = o->state;

	if(this_state->is_valid_left_probe_key)
		reset_cash_table_key(&(this_state->left_probe_key), right_table, left_entry->as_value.value, this_state->left_tuple_def, set_ops_key_element_ids, left_entry->hash_value);
	else
	{
		this_state->left_probe_key = get_new_cash_table_key(right_table, left_entry->as_value.value, this_state->left_tuple_def, set_ops_key_element_ids, left_entry->hash_value);
		this_state->is_valid_left_probe_key = 1;
	}

	cash_table_entry* right_entry = find_equals_in_cash_table(right_table, &(this_state->left_probe_key));
	uint64_t right_count = (right_entry != NULL) ? right_entry->as_value.state_u : 0;

	return set_ops_count_reconciler(o->desc->params.hash_set_ops.sotype, left_entry->as_value.state_u, right_count);
}

static void* next_tuple(operator* o, int* error_code)
{
	// already dead
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	// build phase : right side
	if(this_state->right_input_operator != NULL)
	{
		while(1)
		{
			// get right side tuple for building the hash table
			void* right_tuple = this_state->right_input_operator->next_tuple(this_state->right_input_operator, error_code);
			if(right_tuple == NULL)
			{
				if(*error_code)
				{
					o->destroy_state(o);
					return NULL;
				}
				this_state->right_input_operator->destroy_state(this_state->right_input_operator);
				this_state->right_input_operator = NULL;

				if(this_state->right_grash != NULL)
				{
					unmap_all_partition_mmaped_regions(this_state->right_grash->root);
					close_all_partition_files(this_state->right_grash->root);
				}
				break;
			}

			// build
			{
				if(this_state->right_cash != NULL)
				{
					cash_table_entry* e = get_new_cash_table_value_own(this_state->right_cash, right_tuple, 0);
					cash_table_entry* f = find_equals_in_cash_table(this_state->right_cash, e);
					if(f == NULL)
					{
						insert_in_cash_table(this_state->right_cash, e);
						e->as_value.state_u++; // first occurrence of this distinct row (state_u was initialized to 0)

						if(o->desc->params.hash_set_ops.min_part_size < this_state->right_cash->memory_utilization)
						{
							// initialize probe side partition also, then create right_grash (that we will be actively inserting to)
							this_state->left_grash = get_new_grash_table(this_state->left_tuple_def, set_ops_key_element_ids, 1, o->desc->params.hash_set_ops.min_part_size, o->self_query_plan->desc->curr_tx);
							// insertions to the left will be done later, so close those files for now
							unmap_all_partition_mmaped_regions(this_state->left_grash->root);
							close_all_partition_files(this_state->left_grash->root);

							this_state->right_grash = get_new_grash_table(this_state->right_tuple_def, set_ops_key_element_ids, 1, o->desc->params.hash_set_ops.min_part_size, o->self_query_plan->desc->curr_tx);

							// flush the counted right rows, replaying each distinct row as many times as its cardinality
							for(const cash_table_entry* ec = find_all_in_cash_table(this_state->right_cash); ec != NULL; ec = next_all_in_cash_table(this_state->right_cash, ec))
								for(uint64_t t = 0; t < ec->as_value.state_u; t++)
									insert_to_grash_table(this_state->right_grash, ec->as_value.value, ec->hash_value);

							delete_cash_table(this_state->right_cash);
							this_state->right_cash = NULL;

							// the in-memory left side will not be used once we have spilled
							delete_cash_table(this_state->left_cash);
							this_state->left_cash = NULL;
						}
					}
					else
					{
						f->as_value.state_u++; // another occurrence of an already seen distinct row
						delete_cash_table_entry(e);
					}
				}
				else // else right grash must be present
				{
					insert_to_grash_table(this_state->right_grash, right_tuple, 0);

					free(right_tuple);
				}
			}
		}
	}

	// build phase : left side
	if(this_state->left_input_operator != NULL)
	{
		while(1)
		{
			// get left side tuple for building the probe table
			void* left_tuple = this_state->left_input_operator->next_tuple(this_state->left_input_operator, error_code);
			if(left_tuple == NULL)
			{
				if(*error_code)
				{
					o->destroy_state(o);
					return NULL;
				}
				this_state->left_input_operator->destroy_state(this_state->left_input_operator);
				this_state->left_input_operator = NULL;

				if(this_state->left_grash != NULL)
				{
					unmap_all_partition_mmaped_regions(this_state->left_grash->root);
					close_all_partition_files(this_state->left_grash->root);
				}
				else // in_memory : set up iteration over the distinct left rows
				{
					this_state->left_curr_entry = find_all_in_cash_table(this_state->left_cash);
					if(this_state->left_curr_entry != NULL)
					{
						this_state->left_tuple_remaining_produce_count = get_left_tuple_produce_count(o, this_state->left_curr_entry, this_state->right_cash);
						this_state->left_curr_entry_tuple_size = get_tuple_size(this_state->left_tuple_def, this_state->left_curr_entry->as_value.value);
					}
				}
				break;
			}

			// build
			{
				if(this_state->left_cash != NULL)
				{
					cash_table_entry* e = get_new_cash_table_value_own(this_state->left_cash, left_tuple, 0);
					cash_table_entry* f = find_equals_in_cash_table(this_state->left_cash, e);
					if(f == NULL)
					{
						insert_in_cash_table(this_state->left_cash, e);
						e->as_value.state_u++; // first occurrence of this distinct row (state_u was initialized to 0)

						if(o->desc->params.hash_set_ops.min_part_size < this_state->left_cash->memory_utilization)
						{
							// left side overflowed while right was still in memory : spill BOTH sides

							// first spill the right side
							this_state->right_grash = get_new_grash_table(this_state->right_tuple_def, set_ops_key_element_ids, 1, o->desc->params.hash_set_ops.min_part_size, o->self_query_plan->desc->curr_tx);
							for(const cash_table_entry* ec = find_all_in_cash_table(this_state->right_cash); ec != NULL; ec = next_all_in_cash_table(this_state->right_cash, ec))
								for(uint64_t t = 0; t < ec->as_value.state_u; t++)
									insert_to_grash_table(this_state->right_grash, ec->as_value.value, ec->hash_value);
							unmap_all_partition_mmaped_regions(this_state->right_grash->root);
							close_all_partition_files(this_state->right_grash->root);

							// then the left
							this_state->left_grash = get_new_grash_table(this_state->left_tuple_def, set_ops_key_element_ids, 1, o->desc->params.hash_set_ops.min_part_size, o->self_query_plan->desc->curr_tx);
							for(const cash_table_entry* ec = find_all_in_cash_table(this_state->left_cash); ec != NULL; ec = next_all_in_cash_table(this_state->left_cash, ec))
								for(uint64_t t = 0; t < ec->as_value.state_u; t++)
									insert_to_grash_table(this_state->left_grash, ec->as_value.value, ec->hash_value);

							// keep left side partitions open as new tuples may be comming in, in the next iteration

							delete_cash_table(this_state->left_cash);
							this_state->left_cash = NULL;

							delete_cash_table(this_state->right_cash);
							this_state->right_cash = NULL;
						}
					}
					else
					{
						f->as_value.state_u++; // another occurrence of an already seen distinct row
						delete_cash_table_entry(e);
					}
				}
				else // else left grash must be present (right had already spilled)
				{
					insert_to_grash_table(this_state->left_grash, left_tuple, 0);

					free(left_tuple);
				}
			}
		}
	}

	// in_memory probe phase : iterate the distinct left rows and produce each the reconciled number of times
	if(this_state->right_cash != NULL)
	{
		while(1)
		{
			if(this_state->left_tuple_remaining_produce_count > 0)
			{
				void* output_tuple = malloc(this_state->left_curr_entry_tuple_size);
				memmove(output_tuple, this_state->left_curr_entry->as_value.value, this_state->left_curr_entry_tuple_size);

				this_state->left_tuple_remaining_produce_count--;
				return output_tuple;
			}

			// current distinct left row is exhausted, advance to the next one
			if(this_state->left_curr_entry == NULL)
			{
				o->destroy_state(o);
				return NULL;
			}
			this_state->left_curr_entry = next_all_in_cash_table(this_state->left_cash, this_state->left_curr_entry);
			if(this_state->left_curr_entry == NULL)
			{
				o->destroy_state(o);
				return NULL;
			}
			this_state->left_tuple_remaining_produce_count = get_left_tuple_produce_count(o, this_state->left_curr_entry, this_state->right_cash);
			this_state->left_curr_entry_tuple_size = get_tuple_size(this_state->left_tuple_def, this_state->left_curr_entry->as_value.value);
		}
	}

	// both sides spilled : recurse on both partition trees just like the hash join / hash semi join
	// every time either side's partition is too big, partition both, until both partitions fit min_part_size
	// then index both partitions and produce from the left index probing the right index

	uint64_t next_child_node = 0;

	if(this_state->right_curr_node == NULL)
	{
		this_state->curr_nodes_processed = 1;

		next_child_node = 0;

		this_state->left_curr_node = this_state->left_grash->root;
		this_state->right_curr_node = this_state->right_grash->root;
	}

	while(1)
	{
		// if the current nodes have been processed advance to the next node
		if(this_state->curr_nodes_processed)
		{
			// remove this particular partition from the current one to be iterated
			if(this_state->right_curr_node->type == PARTITION)
			{
				next_child_node = this_state->right_curr_node->index_in_parent + 1;

				this_state->right_curr_node = this_state->right_curr_node->parent;
				this_state->left_curr_node = this_state->left_curr_node->parent;
			}

			while(this_state->right_curr_node != NULL)
			{
				if(this_state->right_curr_node->type == COLLECTION)
				{
					if(next_child_node == PARTITIONS_PER_COLLECTION)
					{
						next_child_node = this_state->right_curr_node->index_in_parent + 1;

						this_state->right_curr_node = this_state->right_curr_node->parent;
						this_state->left_curr_node = this_state->left_curr_node->parent;
					}
					else
					{
						this_state->right_curr_node = this_state->right_curr_node->partitions[next_child_node];
						this_state->left_curr_node = this_state->left_curr_node->partitions[next_child_node];

						next_child_node = 0;
					}
				}
				else // this is a partition on both sides
				{
					// both sides are small enough, we are done
					if(get_total_bytes_in_interim_tuple_store(this_state->right_curr_node->partition) < o->desc->params.hash_set_ops.min_part_size
						&& get_total_bytes_in_interim_tuple_store(this_state->left_curr_node->partition) < o->desc->params.hash_set_ops.min_part_size)
						break;

					// now atleast 1 of them is too big

					// left is fine right is too big
					if(get_total_bytes_in_interim_tuple_store(this_state->left_curr_node->partition) < o->desc->params.hash_set_ops.min_part_size)
					{
						// partition right side, only it needs it, do not force it
						if(!partition_grash_table_node(this_state->right_grash, this_state->right_curr_node, 0))
							break;

						// partitioning was success, close the resources
						unmap_all_partition_mmaped_regions(this_state->right_curr_node);
						close_all_partition_files(this_state->right_curr_node);

						partition_grash_table_node(this_state->left_grash, this_state->left_curr_node, 1);

						// partitioning has to be a success, close the resources
						unmap_all_partition_mmaped_regions(this_state->left_curr_node);
						close_all_partition_files(this_state->left_curr_node);
					}
					else // left is surely too big
					{
						// partition left side, only it needs it, do not force it
						if(!partition_grash_table_node(this_state->left_grash, this_state->left_curr_node, 0))
							break;

						// partitioning was success, close the resources
						unmap_all_partition_mmaped_regions(this_state->left_curr_node);
						close_all_partition_files(this_state->left_curr_node);

						partition_grash_table_node(this_state->right_grash, this_state->right_curr_node, 1);

						// partitioning has to be a success, close the resources
						unmap_all_partition_mmaped_regions(this_state->right_curr_node);
						close_all_partition_files(this_state->right_curr_node);
					}

					next_child_node = 0;

					continue;
				}
			}

			// both NULL is a terminal state, any 1 being NULL is an error case
			if(this_state->right_curr_node == NULL || this_state->left_curr_node == NULL)
			{
				o->destroy_state(o);
				return NULL;
			}

			this_state->curr_nodes_processed = 0;
		}

		// process both the this_state->right_curr_node and this_state->left_curr_node
		if(this_state->right_grash_index == NULL)
		{
			this_state->right_grash_index = index_grash_table_node(this_state->right_grash, this_state->right_curr_node, 1); // unique index with per-key counts in state_u
			this_state->left_grash_index  = index_grash_table_node(this_state->left_grash,  this_state->left_curr_node,  1); // unique index with per-key counts in state_u

			this_state->left_curr_entry = find_all_in_cash_table(this_state->left_grash_index);
			if(this_state->left_curr_entry != NULL)
			{
				this_state->left_tuple_remaining_produce_count = get_left_tuple_produce_count(o, this_state->left_curr_entry, this_state->right_grash_index);
				this_state->left_curr_entry_tuple_size = get_tuple_size(this_state->left_tuple_def, this_state->left_curr_entry->as_value.value);
			}
		}

		while(this_state->left_curr_entry != NULL)
		{
			if(this_state->left_tuple_remaining_produce_count > 0)
			{
				void* output_tuple = malloc(this_state->left_curr_entry_tuple_size);
				memmove(output_tuple, this_state->left_curr_entry->as_value.value, this_state->left_curr_entry_tuple_size);

				this_state->left_tuple_remaining_produce_count--;
				return output_tuple;
			}

			// current distinct left row is exhausted, advance to the next one in this partition
			this_state->left_curr_entry = next_all_in_cash_table(this_state->left_grash_index, this_state->left_curr_entry);
			if(this_state->left_curr_entry != NULL)
			{
				this_state->left_tuple_remaining_produce_count = get_left_tuple_produce_count(o, this_state->left_curr_entry, this_state->right_grash_index);
				this_state->left_curr_entry_tuple_size = get_tuple_size(this_state->left_tuple_def, this_state->left_curr_entry->as_value.value);
			}
		}

		delete_cash_table(this_state->right_grash_index);
		this_state->right_grash_index = NULL;

		delete_cash_table(this_state->left_grash_index);
		this_state->left_grash_index = NULL;

		unmap_all_partition_mmaped_regions(this_state->right_curr_node);
		close_all_partition_files(this_state->right_curr_node);

		unmap_all_partition_mmaped_regions(this_state->left_curr_node);
		close_all_partition_files(this_state->left_curr_node);

		this_state->curr_nodes_processed = 1;
	}

	o->destroy_state(o);
	return NULL;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		if(this_state->left_input_operator != NULL)
			this_state->left_input_operator->destroy_state(this_state->left_input_operator);

		if(this_state->right_input_operator != NULL)
			this_state->right_input_operator->destroy_state(this_state->right_input_operator);

		if(this_state->right_cash != NULL)
			delete_cash_table(this_state->right_cash);

		if(this_state->left_cash != NULL)
			delete_cash_table(this_state->left_cash);

		if(this_state->right_grash_index != NULL)
			delete_cash_table(this_state->right_grash_index);

		if(this_state->left_grash_index != NULL)
			delete_cash_table(this_state->left_grash_index);

		if(this_state->right_grash != NULL)
			delete_grash_table(this_state->right_grash);

		if(this_state->left_grash != NULL)
			delete_grash_table(this_state->left_grash);

		if(this_state->is_valid_left_probe_key)
			delete_cash_table_entry(&(this_state->left_probe_key));

		free(this_state);
	}
	o->state = NULL;
}

void open_hash_set_ops_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	this_state->left_input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.hash_set_ops.left_input_operator_index);
	this_state->right_input_operator = (operator*) get_from_front_of_arraylist(&(o->self_query_plan->operators), o->desc->params.hash_set_ops.right_input_operator_index);

	this_state->left_tuple_def = this_state->left_input_operator->desc->output_tuple_def;
	this_state->right_tuple_def = this_state->right_input_operator->desc->output_tuple_def;

	this_state->right_cash = get_new_cash_table(INIT_BUCKET_COUNT, this_state->right_tuple_def, set_ops_key_element_ids, 1, o->self_query_plan->desc->curr_tx);
	this_state->left_cash = get_new_cash_table(INIT_BUCKET_COUNT, this_state->left_tuple_def, set_ops_key_element_ids, 1, o->self_query_plan->desc->curr_tx);

	this_state->right_grash = NULL;
	this_state->left_grash = NULL;

	this_state->right_grash_index = NULL;
	this_state->left_grash_index = NULL;

	this_state->right_curr_node = NULL;
	this_state->left_curr_node = NULL;

	this_state->curr_nodes_processed = 0;

	this_state->left_curr_node_offset = 0;
	this_state->right_curr_node_offset = 0;

	this_state->left_curr_entry = NULL;
	this_state->left_tuple_remaining_produce_count = 0;
	this_state->left_curr_entry_tuple_size = 0;

	this_state->is_valid_left_probe_key = 0;

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}