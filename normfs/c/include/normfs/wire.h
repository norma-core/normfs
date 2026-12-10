#ifndef NORMFS_WIRE_H
#define NORMFS_WIRE_H

#include <stddef.h>

/* Codes 0 .. 4 take their values from enum gremlin_error. */
enum normfs_wire_status {
	NORMFS_WIRE_OK = 0,
	NORMFS_WIRE_ERR_TRUNCATED = 1,
	NORMFS_WIRE_ERR_OVERFLOW = 2,
	NORMFS_WIRE_ERR_BAD_WIRE_TYPE = 3,
	NORMFS_WIRE_ERR_BAD_FIELD_NUM = 4,
	NORMFS_WIRE_ERR_NO_SPACE = 5,
	NORMFS_WIRE_ERR_REPEATED = 6
};

/* A bytes or string field left in the decoded buffer. */
struct normfs_wire_span {
	size_t off;
	size_t len;
};

#endif /* NORMFS_WIRE_H */
