#ifndef NORMFS_REQUEST_ENCODE_H
#define NORMFS_REQUEST_ENCODE_H

#include <stddef.h>
#include <stdint.h>

#include "normfs.pb.h"

enum normfs_request_encode_status {
	NORMFS_REQUEST_ENCODE_OK = 0,
	NORMFS_REQUEST_ENCODE_ERR_BAD_LENGTH = 1
};

/* Encoded size of m; fills the _size caches of m and its children. */
size_t normfs_request_size(const normfs_ClientRequest *m);

/* Encodes m, sized by normfs_request_size and unchanged since, into buf when len
 * is its size, else BAD_LENGTH. */
int normfs_request_encode(const normfs_ClientRequest *m, uint8_t *buf, size_t len);

#endif /* NORMFS_REQUEST_ENCODE_H */
