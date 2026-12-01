#ifndef TABLE_OPERATOR_OUTPUT_TYPE_H
#define TABLE_OPERATOR_OUTPUT_TYPE_H

#define TABLE_ID_IN_OUTPUT           1
#define PARTITION_ID_IN_OUTPUT       2
#define TUPLE_POINTER_IN_OUTPUT      4 // for index scans tuple_pointer of the heap record in the heap table is in the index entry
#define MVCC_HEADER_IN_OUTPUT        8 // index scans will fail if this output_flags is present, index entries have no mvcc header
#define DATA_TUPLE_IN_OUTPUT        16

// helpers below

// approrpiate renamed from index scans and heap table scans
#define HEAP_TUPLE_IN_OUTPUT         DATA_TUPLE_IN_OUTPUT
#define INDEX_TUPLE_IN_OUTPUT        DATA_TUPLE_IN_OUTPUT

// first check this for outputs from scan_operator and DML functions
// not useful for index scans
#define HEAP_TUPLE_ONLY_IN_OUTPUT    DATA_TUPLE_IN_OUTPUT
#define MUST_OUTPUT_HEAP_TUPLE_ONLY(flags)    ((flags) == HEAP_TUPLE_ONLY_IN_OUTPUT)

// checks
#define MUST_OUTPUT_TABLE_ID(flags)           ((flags) & TABLE_ID_IN_OUTPUT)
#define MUST_OUTPUT_PARTITION_ID(flags)       ((flags) & PARTITION_ID_IN_OUTPUT)
#define MUST_OUTPUT_TUPLE_POINTER_ID(flags)   ((flags) & TUPLE_POINTER_IN_OUTPUT)
#define MUST_OUTPUT_MVCC_HEADER(flags)        ((flags) & MVCC_HEADER_IN_OUTPUT)
#define MUST_OUTPUT_HEAP_TUPLE(flags)         ((flags) & HEAP_TUPLE_IN_OUTPUT)
#define MUST_OUTPUT_INDEX_TUPLE(flags)        ((flags) & INDEX_TUPLE_IN_OUTPUT)

#endif