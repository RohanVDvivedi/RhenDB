#ifndef TRANSACTION_H
#define TRANSACTION_H

#include<rhendb/mvcc_snapshot.h>
#include<rageengine/rage_engine.h>

#include<lockking/rwlock.h>

#include<tuplestore/data_type_info.h>

#include<tupleindexer/hash_table/hash_table.h>
#include<tupleindexer/linked_page_list/linked_page_list.h>
#include<tupleindexer/common/tuple_pointer.h>

#include<tupleindexer/utils/heap_table_accumulative_notifier.h>

#include<tuplelargetypes/extension_reader_iterator_callback.h>

// extended types when we are working with them, may be stored on disk blob_store using persistent_acid_rage_engine for the corresponding table or in the volatile_rage_engine
// given below sub_type information helps us organize them and store them at the right place
// this type information for this tuplelargetypes itself helps us with that
// this is only used when the extended type is text, numeric, blob or jsonb

typedef struct temporary_extension_store temporary_extension_store;
struct temporary_extension_store
{
	uint64_t blob_store_root_page_id;

	// heap table notifier to notifier for the unused_space fixing in the blob_store
	// note: you must fix with write_lock held
	heap_table_accumulative_notifier htan;

	rwlock blob_store_lock;
};

// this is the number of temporary extension stores that any 1 particular transaction will maintain
#define TEMPORARY_EXTENSION_STORE_COUNT 64

// savepoint log is the place where we store table_id, partition_id and tuple_pointer for the insert and deleted so that rollback to savepoint can undo it

typedef enum savepoint_log_type savepoint_log_type;
enum savepoint_log_type
{
	INSERTION_SAVEPOINT_LOG = 1,
	DELETION_SAVEPOINT_LOG = 2,
	NEW_SAVEPOINT_NAME_LOG = 3,
};

typedef struct savepoint_log savepoint_log;
struct savepoint_log
{
	pthread_mutex_t savepoint_lock;

	uint64_t savepoint_log_root;

	linked_page_list_tuple_defs savepoint_log_defs;

	uint64_t savepoint_logs_count;

	hash_table_handle savepoint_names_set_handle;

	hash_table_tuple_defs savepoint_names_set_tuple_defs;

	uint64_t savepoint_names_count;

	// below are the two tuple definitions that support the above 2 structures

	tuple_def* savepoint_log_def;
	data_type_info* savepoint_log_dti;

	tuple_def* savepoint_name_def;
	data_type_info* savepoint_name_dti;
};

typedef struct rhendb rhendb;

typedef struct transaction transaction;
struct transaction
{
	// database that this transaction belongs to
	rhendb* rdb;

	// mvcc snapshot, for isolation level
	mvcc_snapshot* snapshot;

	// every insert/delete is inserted here to allow undoing upon rollback to savepoint
	savepoint_log savepoint_logs;

	// the array that holds these temporary extension blobs, access them by the hash of the prefix
	temporary_extension_store temp_ext_stores[TEMPORARY_EXTENSION_STORE_COUNT];

	// wake up to be called for deadlock or unblocked from the lock
	pthread_cond_t wait_on_lock_table_for_lock;
};

// additional_flags for the scan and dml operations
#define MVCC_CHECKS_ENABLED         1 // for reads turns on mvcc visibility checks
#define SAVEPOINT_LOGGING_ENABLED   2
// used when there is a savepoint defined prior to this call
// when passed every insertion and deletion is logged in the savepoint_log as (takble_id, partition_id, tuple_pointer), so that it can be rolled back, by null-ing the xmin or xmax

#define IS_MVCC_CHECKS_ENABLED(flags)        ((flags) & MVCC_CHECKS_ENABLED)
#define IS_SAVEPOINT_LOGGING_ENABLED(flags)  ((flags) & SAVEPOINT_LOGGING_ENABLED)

void initialize_transaction(transaction* tx, rhendb* rdb);

// callbacks for lock_manager

void notify_deadlocked(void* context_p, void* transaction_vp);
void notify_unblocked(void* context_p, void* transaction, void* task);

// this function allows only type = INSERTION_SAVEPOINT_LOG or DELETION_SAVEPOINT_LOG
void log_to_savepoint_log(transaction* tx, savepoint_log_type type, uint64_t table_id, uint64_t partition_id, tuple_pointer tptr);

// the below 7 savepoint functions although guarded by savepoint_lock, must be called only while no query plan is active on the transaction

// this function inserts NEW_SAVEPOINT_NAME_LOG, and a savepoint name entry in savepoint_names_set
int insert_new_savepoint(transaction* tx, const dstring* savepoint_name); // fails if the savepoint name is more than 64 bytes long

// below 2 functions are not like the above two functions they only modify/read the savepoint_names_set, and do not touch the savepoint_log
void delete_savepoint(transaction* tx, const dstring* savepoint_name); // and this one only deleted from savepoint_names_set
int exists_savepoint(transaction* tx, const dstring* savepoint_name);

// below 4 functions are not like the insert functions above, they only modify/read the savepoint_log, and do not touch the savepoint_names_set
// if the return value is 1 and returned type is NEW_SAVEPOINT_NAME_LOG on peen, then deinit_dstring must be called on the savepoint_name
int peek_top_of_savepoint_log(transaction* tx, savepoint_log_type* type, dstring* savepoint_name, uint64_t* table_id, uint64_t* partition_id, tuple_pointer* tptr);
int pop_top_of_savepoint_log(transaction* tx);
// same functions as above but work with the bottom
int peek_bottom_of_savepoint_log(transaction* tx, savepoint_log_type* type, dstring* savepoint_name, uint64_t* table_id, uint64_t* partition_id, tuple_pointer* tptr);
int pop_bottom_of_savepoint_log(transaction* tx);

// deletes the old temp_ext_stores and creates new blobs for them
// this needs to be done after completion of the current query, after which the temporary memory for the extended objects produced for this query is no longer needed
void reset_temp_ext_stores_in_transaction(transaction* tx);

// if dti_p is not extended then both the attributes are NULL,
// for persistent store only callback returned is NULL
// and for volatile_rage_engine based temp_ext_stores, everything both the return values are present
extension_reader_iterator_callback* get_callback_and_engine_for_extended_type(transaction* tx, const data_type_info* dti_p, rage_engine** ex_engine, extension_reader_iterator_callback* pass_through);

// utility function to be called with write lock on the store to fix unused space entries
void fix_unused_space_entries_in_store(transaction* tx, temporary_extension_store* temp_ext_store);

void deinitialize_transaction(transaction* tx);

#endif