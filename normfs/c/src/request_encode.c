#include "normfs/request_encode.h"

/* proto/request_encode.rs mirrors these structs and asserts the same sizes. */
typedef char normfs_request_encode_sizes_ok[
    sizeof(normfs_SetupRequest) == 24 && sizeof(normfs_MeshShare) == 4 &&
    sizeof(normfs_PingRequest) == 24 &&
    sizeof(normfs_WriteRequest) == 48 && sizeof(normfs_Id) == 24 &&
    sizeof(normfs_Offset) == 24 && sizeof(normfs_ReadRequest) == 72 &&
    sizeof(normfs_ClientRequest) == 40 && sizeof(normfs_Encoding) == 4 ? 1 : -1];

/*@ requires normfs_ClientRequest_valid(m);
    requires normfs_ClientRequest_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size, m->setup->_size, m->ping->_size, m->write->_size, m->read->_size,
            *(m->read != \null ? &m->read->offset->_size : &m->_size),
            *(m->read != \null && m->read->offset != \null ?
                &m->read->offset->id->_size : &m->_size);
    ensures \result == \old(normfs_ClientRequest_tsize(m));
    ensures normfs_ClientRequest_sized(m);
    ensures normfs_ClientRequest_dsame{Pre,Post}(m);
*/
size_t
normfs_request_size(const normfs_ClientRequest *m)
{
	return normfs_ClientRequest_size(m);
}

/*@ requires normfs_ClientRequest_valid(m) && normfs_ClientRequest_sized(m);
    requires len == 0 || \valid(buf + (0 .. len - 1));
    requires normfs_ClientRequest_bufsep(m, buf, 0, len - 1);
    assigns buf[0 .. len - 1];
    ensures \result == NORMFS_REQUEST_ENCODE_OK ||
            \result == NORMFS_REQUEST_ENCODE_ERR_BAD_LENGTH;
    ensures \result == NORMFS_REQUEST_ENCODE_OK <==>
              m->_size == len && len <= 0x7fffffffffffffff;
    ensures \result != NORMFS_REQUEST_ENCODE_OK ==>
              \forall integer i; 0 <= i < len ==> buf[i] == \old(buf[i]);
*/
int
normfs_request_encode(const normfs_ClientRequest *m, uint8_t *buf, size_t len)
{
	if (m->_size != len || len > 0x7fffffffffffffffu)
		return NORMFS_REQUEST_ENCODE_ERR_BAD_LENGTH;
	normfs_ClientRequest_encode_at(m, buf, 0);
	return NORMFS_REQUEST_ENCODE_OK;
}
