#ifndef MVCC_HINTS_UPDATER_H
#define MVCC_HINTS_UPDATER_H

#include<rhendb/rhendb.h>

#include<cutlery/value_arraylist.h>

data_definitions_value_arraylist(tuple_indices_list, uint32_t)
declarations_value_arraylist(tuple_indices_list, uint32_t, )

int update_mvcc_hints_on_page(uint64_t page_id, const tuple_indices_list* tuple_indices, const tuple_def* tpl_d, rhendb* rdb);

#endif