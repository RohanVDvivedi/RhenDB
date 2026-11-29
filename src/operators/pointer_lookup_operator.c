#include<rhendb/query_plan.h>

#include<rhendb/transaction.h>

#include<rhendb/mvcc_header.h>

#include<rhendb/fetched_table.h>

#include<tupleindexer/heap_page/heap_page.h>
#include<tupleindexer/heap_table/heap_table.h>

#include<rhendb/operator_error_codes.h>

#include<cutlery/value_arraylist.h>

typedef struct pending_lookup pending_lookup;
struct pending_lookup
{
	uint64_t partition_id;

	tuple_pointer tptr;
};

data_definitions_value_arraylist(pending_lookups, pending_lookup)
declarations_value_arraylist(pending_lookups, pending_lookup, static inline)
#define EXPANSION_FACTOR 1.5
function_definitions_value_arraylist(pending_lookups, pending_lookup, static inline)

typedef struct op_state op_state;
struct op_state
{
	// the buffer of the tuples that are yet to be looked up, it never grows beyond lookup_batch_size elements
	pending_lookups to_be_looked_up;

	// current heap_page to read tuples from, kept latched accross contiguous sorted lookups
	persistent_page curr_page;
};

static void* next_tuple(operator* o, int* error_code)
{
	if(o->state == NULL)
		return NULL;

	op_state* this_state = o->state;

	transaction* tx = o->self_query_plan->desc->curr_tx;
	rage_engine* engine = &(tx->rdb->persistent_acid_rage_engine);
	const fetched_table* ftabl = o->desc->params.scan.ftabl;

	return NULL;
}

static void destroy_state(operator* o)
{
	if(o->state != NULL)
	{
		op_state* this_state = o->state;

		rage_engine* engine = &(o->self_query_plan->desc->curr_tx->rdb->persistent_acid_rage_engine);
		int abort_error = 0;

		deinitialize_pending_lookups(&(this_state->to_be_looked_up));

		if(!is_persistent_page_NULL(&(this_state->curr_page), engine->pam_p))
			release_lock_on_persistent_page(engine->pam_p, NULL, &(this_state->curr_page), NONE_OPTION, &abort_error);

		free(this_state);
	}
	o->state = NULL;
}

void open_pointer_lookup_operator(operator* o)
{
	o->state = malloc(sizeof(op_state));

	op_state* this_state = o->state;

	rage_engine* engine = &(o->self_query_plan->desc->curr_tx->rdb->persistent_acid_rage_engine);

	if(!initialize_pending_lookups(&(this_state->to_be_looked_up), o->desc->params.pointer_lookup.lookup_batch_size))
		exit(-1);

	this_state->curr_page = get_NULL_persistent_page(engine->pam_p); // no heap page held yet

	o->next_tuple = next_tuple;
	o->destroy_state = destroy_state;
}