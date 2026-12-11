#ifndef SET_OPS_TYPE_H
#define SET_OPS_TYPE_H

#include<stdint.h>
#include<cutlery/cutlery_math.h>

typedef enum set_ops_type set_ops_type;
enum set_ops_type
{
	UNION_DISTINCT,
	INTERSECT_DISTINCT,
	EXCEPT_DISTINCT,

	UNION_ALL,
	INTERSECT_ALL,
	EXCEPT_ALL,
};

// when you have a common tuple between both, figure out how any time to produce it using this function
static inline uint64_t set_ops_count_reconciler(set_ops_type type, uint64_t left_count, uint64_t right_count)
{
	switch(type)
	{
		case UNION_DISTINCT :
			return ((left_count > 0) || (right_count > 0)) ? 1 : 0;

		case INTERSECT_DISTINCT :
			return ((left_count > 0) && (right_count > 0)) ? 1 : 0;

		case EXCEPT_DISTINCT :
			return ((left_count > 0) && (right_count == 0)) ? 1 : 0;

		case UNION_ALL :
			return left_count + right_count;

		case INTERSECT_ALL :
			return min(left_count, right_count);

		case EXCEPT_ALL :
			return (left_count > right_count) ? (left_count - right_count) : 0;

		default :
			return 0;
	}
}

#endif