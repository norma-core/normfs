#ifndef _NORMFS_SYSTEM_PROTO_PB_H_
#define _NORMFS_SYSTEM_PROTO_PB_H_

#include <stdbool.h>
#include "gremlin.h"
#include "normfs.pb.h"

typedef enum normfs_system_EventType {
	normfs_system_EventType_ET_FILE_ON_DISK = 0,
	normfs_system_EventType_ET_FILE_IN_CLOUD = 1,
	normfs_system_EventType_ET_CLOUD_UPLOAD_FAILED = 2,
	normfs_system_EventType_ET_DISK_FILE_DELETED = 3,
	normfs_system_EventType_ET_DISK_CLEANUP_BLOCKED = 4,
	normfs_system_EventType_ET_QUEUE_WAITING_FOR_MEMORY = 5,
	normfs_system_EventType_ET_QUEUE_OPENED = 6,
	normfs_system_EventType_ET_QUEUE_CLOSED = 7,
	normfs_system_EventType_ET_SENT_UNCOMPRESSED = 8,
	normfs_system_EventType_ET_FOLLOWER_DROPPED = 9,
} normfs_system_EventType;

typedef enum normfs_system_Compression {
	normfs_system_Compression_C_NONE = 0,
	normfs_system_Compression_C_GZIP = 1,
	normfs_system_Compression_C_XZ = 2,
	normfs_system_Compression_C_ZSTD = 3,
} normfs_system_Compression;

typedef enum normfs_system_Encryption {
	normfs_system_Encryption_E_NONE = 0,
	normfs_system_Encryption_E_AES = 1,
} normfs_system_Encryption;

typedef enum normfs_system_FileKind {
	normfs_system_FileKind_FK_WAL = 0,
	normfs_system_FileKind_FK_STORE = 1,
} normfs_system_FileKind;

typedef enum normfs_system_UploadFailure {
	normfs_system_UploadFailure_UF_NETWORK = 0,
	normfs_system_UploadFailure_UF_HTTP_STATUS = 1,
	normfs_system_UploadFailure_UF_MISSING = 2,
	normfs_system_UploadFailure_UF_SIZE_MISMATCH = 3,
	normfs_system_UploadFailure_UF_LOCAL_READ = 4,
} normfs_system_UploadFailure;

typedef enum normfs_system_CleanupBlock {
	normfs_system_CleanupBlock_CB_NOT_IN_CLOUD = 0,
	normfs_system_CleanupBlock_CB_DELETE_FAILED = 1,
	normfs_system_CleanupBlock_CB_NOTHING_TO_FIND = 2,
} normfs_system_CleanupBlock;

typedef enum normfs_system_SignatureType {
	normfs_system_SignatureType_ST_UNSPECIFIED = 0,
	normfs_system_SignatureType_ST_ED25519 = 1,
	normfs_system_SignatureType_ST_ML_DSA_65 = 2,
} normfs_system_SignatureType;

typedef struct normfs_system_File {
	const normfs_Id *	file_id;
	const normfs_Id *	first_id;
	uint64_t	num_entries;
	uint64_t	file_bytes;
	uint64_t	raw_bytes;
	normfs_system_Compression	compression;
	normfs_system_Encryption	encryption;
	struct gremlin_bytes	content_signature;
	normfs_system_SignatureType	signature_type;
	uint64_t	authentication_version;
	size_t	_size;
} normfs_system_File;

static inline size_t
normfs_system_File_cached_size(const normfs_system_File *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_File_size(const normfs_system_File *m)
{
	size_t s = 0;
	if (m->file_id != NULL) {
		size_t _child_size = normfs_Id_size(m->file_id);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->first_id != NULL) {
		size_t _child_size = normfs_Id_size(m->first_id);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->num_entries != 0) {
		s += 1
		   + gremlin_varint_size(m->num_entries);
	}
	if (m->file_bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->file_bytes);
	}
	if (m->raw_bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->raw_bytes);
	}
	if (m->compression != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->compression));
	}
	if (m->encryption != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->encryption));
	}
	if (m->content_signature.len > 0) {
		s += 1
		   + gremlin_varint_size(m->content_signature.len)
		   + m->content_signature.len;
	}
	if (m->signature_type != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->signature_type));
	}
	if (m->authentication_version != 0) {
		s += 1
		   + gremlin_varint_size(m->authentication_version);
	}
	((normfs_system_File *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_File_encode_at(const normfs_system_File *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->file_id != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Id_cached_size(m->file_id));
		_off = normfs_Id_encode_at(m->file_id, _buf, _off);
	}
	if (m->first_id != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Id_cached_size(m->first_id));
		_off = normfs_Id_encode_at(m->first_id, _buf, _off);
	}
	if (m->num_entries != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint_encode_at(_buf, _off, m->num_entries);
	}
	if (m->file_bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint_encode_at(_buf, _off, m->file_bytes);
	}
	if (m->raw_bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 40u);
		_off = gremlin_varint_encode_at(_buf, _off, m->raw_bytes);
	}
	if (m->compression != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 48u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->compression));
	}
	if (m->encryption != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 56u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->encryption));
	}
	if (m->content_signature.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 66u);
		_off = gremlin_varint_encode_at(_buf, _off, m->content_signature.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->content_signature.data, m->content_signature.len);
	}
	if (m->signature_type != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 72u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->signature_type));
	}
	if (m->authentication_version != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 80u);
		_off = gremlin_varint_encode_at(_buf, _off, m->authentication_version);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_File_encode(const normfs_system_File *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_File_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_File_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	file_id : 1;
		unsigned	first_id : 1;
		unsigned	num_entries : 1;
		unsigned	file_bytes : 1;
		unsigned	raw_bytes : 1;
		unsigned	compression : 1;
		unsigned	encryption : 1;
		unsigned	content_signature : 1;
		unsigned	signature_type : 1;
		unsigned	authentication_version : 1;
	} _has;
	struct gremlin_bytes	file_id;
	struct gremlin_bytes	first_id;
	uint64_t	num_entries;
	uint64_t	file_bytes;
	uint64_t	raw_bytes;
	normfs_system_Compression	compression;
	normfs_system_Encryption	encryption;
	struct gremlin_bytes	content_signature;
	normfs_system_SignatureType	signature_type;
	uint64_t	authentication_version;
} normfs_system_File_reader;

/*@ predicate normfs_system_File_reader_spans{L}(normfs_system_File_reader *r, uint8_t *s, integer n) =
      (r->_has.file_id ==> gremlin_span_at((uint8_t *)r->file_id.data, r->file_id.len, s, n)) &&
      (r->_has.first_id ==> gremlin_span_at((uint8_t *)r->first_id.data, r->first_id.len, s, n)) &&
      (r->_has.content_signature ==> gremlin_span_at((uint8_t *)r->content_signature.data, r->content_signature.len, s, n));
*/

/*@ predicate normfs_system_File_reader_ok{L}(normfs_system_File_reader *r, integer n) =
      r->src_len >= n &&
      normfs_system_File_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_File_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_File_reader_init(normfs_system_File_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_File_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_system_File_reader_spans: normfs_system_File_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->file_id.data = d.bytes.data;
			r->file_id.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->file_id.data, r->file_id.len, (uint8_t *)src, len); */
			r->_has.file_id = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->first_id.data = d.bytes.data;
			r->first_id.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->first_id.data, r->first_id.len, (uint8_t *)src, len); */
			r->_has.first_id = 1;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->num_entries = d.value;
			r->_has.num_entries = true;
			continue;
		}
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->file_bytes = d.value;
			r->_has.file_bytes = true;
			continue;
		}
		if (t.value == 40u /* field 5, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->raw_bytes = d.value;
			r->_has.raw_bytes = true;
			continue;
		}
		if (t.value == 48u /* field 6, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->compression = (normfs_system_Compression)(int32_t)(uint32_t)d.value;
			r->_has.compression = 1;
			continue;
		}
		if (t.value == 56u /* field 7, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->encryption = (normfs_system_Encryption)(int32_t)(uint32_t)d.value;
			r->_has.encryption = 1;
			continue;
		}
		if (t.value == 66u /* field 8, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->content_signature.data = d.bytes.data;
			r->content_signature.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->content_signature.data, r->content_signature.len, (uint8_t *)src, len); */
			r->_has.content_signature = 1;
			continue;
		}
		if (t.value == 72u /* field 9, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->signature_type = (normfs_system_SignatureType)(int32_t)(uint32_t)d.value;
			r->_has.signature_type = 1;
			continue;
		}
		if (t.value == 80u /* field 10, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->authentication_version = d.value;
			r->_has.authentication_version = true;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_File_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.file_id ==>
              out->src == r->file_id.data && out->src_len == r->file_id.len;
    ensures r == \null || !r->_has.file_id ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Id_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_File_reader_get_file_id(const normfs_system_File_reader *r, normfs_Id_reader *out)
{
	if (r == NULL || !r->_has.file_id) {
		return normfs_Id_reader_init(out, NULL, 0);
	}
	return normfs_Id_reader_init(out, r->file_id.data, r->file_id.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_File_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.first_id ==>
              out->src == r->first_id.data && out->src_len == r->first_id.len;
    ensures r == \null || !r->_has.first_id ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Id_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_File_reader_get_first_id(const normfs_system_File_reader *r, normfs_Id_reader *out)
{
	if (r == NULL || !r->_has.first_id) {
		return normfs_Id_reader_init(out, NULL, 0);
	}
	return normfs_Id_reader_init(out, r->first_id.data, r->first_id.len);
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.num_entries ==> \result == r->num_entries;
    ensures !(r != \null && r->_has.num_entries) ==> \result == 0;
*/
static inline uint64_t
normfs_system_File_reader_get_num_entries(const normfs_system_File_reader *r)
{
	if (r == NULL || !r->_has.num_entries) return 0;
	return r->num_entries;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.file_bytes ==> \result == r->file_bytes;
    ensures !(r != \null && r->_has.file_bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_File_reader_get_file_bytes(const normfs_system_File_reader *r)
{
	if (r == NULL || !r->_has.file_bytes) return 0;
	return r->file_bytes;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.raw_bytes ==> \result == r->raw_bytes;
    ensures !(r != \null && r->_has.raw_bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_File_reader_get_raw_bytes(const normfs_system_File_reader *r)
{
	if (r == NULL || !r->_has.raw_bytes) return 0;
	return r->raw_bytes;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.compression ==> \result == r->compression;
    ensures !(r != \null && r->_has.compression) ==> \result == 0;
*/
static inline normfs_system_Compression
normfs_system_File_reader_get_compression(const normfs_system_File_reader *r)
{
	if (r == NULL || !r->_has.compression) return 0;
	return r->compression;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.encryption ==> \result == r->encryption;
    ensures !(r != \null && r->_has.encryption) ==> \result == 0;
*/
static inline normfs_system_Encryption
normfs_system_File_reader_get_encryption(const normfs_system_File_reader *r)
{
	if (r == NULL || !r->_has.encryption) return 0;
	return r->encryption;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.content_signature ==> \result == r->content_signature;
    ensures !(r != \null && r->_has.content_signature) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_system_File_reader_get_content_signature(const normfs_system_File_reader *r)
{
	if (r == NULL || !r->_has.content_signature) return (struct gremlin_bytes){ NULL, 0 };
	return r->content_signature;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.signature_type ==> \result == r->signature_type;
    ensures !(r != \null && r->_has.signature_type) ==> \result == 0;
*/
static inline normfs_system_SignatureType
normfs_system_File_reader_get_signature_type(const normfs_system_File_reader *r)
{
	if (r == NULL || !r->_has.signature_type) return 0;
	return r->signature_type;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.authentication_version ==> \result == r->authentication_version;
    ensures !(r != \null && r->_has.authentication_version) ==> \result == 0;
*/
static inline uint64_t
normfs_system_File_reader_get_authentication_version(const normfs_system_File_reader *r)
{
	if (r == NULL || !r->_has.authentication_version) return 0;
	return r->authentication_version;
}

typedef struct normfs_system_InCloud {
	struct gremlin_bytes	key;
	uint64_t	upload_ms;
	const normfs_Id *	in_cloud_through;
	size_t	_size;
} normfs_system_InCloud;

static inline size_t
normfs_system_InCloud_cached_size(const normfs_system_InCloud *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_InCloud_size(const normfs_system_InCloud *m)
{
	size_t s = 0;
	if (m->key.len > 0) {
		s += 1
		   + gremlin_varint_size(m->key.len)
		   + m->key.len;
	}
	if (m->upload_ms != 0) {
		s += 1
		   + gremlin_varint_size(m->upload_ms);
	}
	if (m->in_cloud_through != NULL) {
		size_t _child_size = normfs_Id_size(m->in_cloud_through);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	((normfs_system_InCloud *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_InCloud_encode_at(const normfs_system_InCloud *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->key.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->key.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->key.data, m->key.len);
	}
	if (m->upload_ms != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint_encode_at(_buf, _off, m->upload_ms);
	}
	if (m->in_cloud_through != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Id_cached_size(m->in_cloud_through));
		_off = normfs_Id_encode_at(m->in_cloud_through, _buf, _off);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_InCloud_encode(const normfs_system_InCloud *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_InCloud_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_InCloud_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	key : 1;
		unsigned	upload_ms : 1;
		unsigned	in_cloud_through : 1;
	} _has;
	struct gremlin_bytes	key;
	uint64_t	upload_ms;
	struct gremlin_bytes	in_cloud_through;
} normfs_system_InCloud_reader;

/*@ predicate normfs_system_InCloud_reader_spans{L}(normfs_system_InCloud_reader *r, uint8_t *s, integer n) =
      (r->_has.key ==> gremlin_span_at((uint8_t *)r->key.data, r->key.len, s, n)) &&
      (r->_has.in_cloud_through ==> gremlin_span_at((uint8_t *)r->in_cloud_through.data, r->in_cloud_through.len, s, n));
*/

/*@ predicate normfs_system_InCloud_reader_ok{L}(normfs_system_InCloud_reader *r, integer n) =
      r->src_len >= n &&
      normfs_system_InCloud_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_InCloud_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_InCloud_reader_init(normfs_system_InCloud_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_InCloud_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_system_InCloud_reader_spans: normfs_system_InCloud_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->key.data = d.bytes.data;
			r->key.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->key.data, r->key.len, (uint8_t *)src, len); */
			r->_has.key = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->upload_ms = d.value;
			r->_has.upload_ms = true;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->in_cloud_through.data = d.bytes.data;
			r->in_cloud_through.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->in_cloud_through.data, r->in_cloud_through.len, (uint8_t *)src, len); */
			r->_has.in_cloud_through = 1;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.key ==> \result == r->key;
    ensures !(r != \null && r->_has.key) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_system_InCloud_reader_get_key(const normfs_system_InCloud_reader *r)
{
	if (r == NULL || !r->_has.key) return (struct gremlin_bytes){ NULL, 0 };
	return r->key;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.upload_ms ==> \result == r->upload_ms;
    ensures !(r != \null && r->_has.upload_ms) ==> \result == 0;
*/
static inline uint64_t
normfs_system_InCloud_reader_get_upload_ms(const normfs_system_InCloud_reader *r)
{
	if (r == NULL || !r->_has.upload_ms) return 0;
	return r->upload_ms;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_InCloud_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.in_cloud_through ==>
              out->src == r->in_cloud_through.data && out->src_len == r->in_cloud_through.len;
    ensures r == \null || !r->_has.in_cloud_through ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Id_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_InCloud_reader_get_in_cloud_through(const normfs_system_InCloud_reader *r, normfs_Id_reader *out)
{
	if (r == NULL || !r->_has.in_cloud_through) {
		return normfs_Id_reader_init(out, NULL, 0);
	}
	return normfs_Id_reader_init(out, r->in_cloud_through.data, r->in_cloud_through.len);
}

typedef struct normfs_system_UploadFailed {
	const normfs_Id *	file_id;
	normfs_system_UploadFailure	reason;
	uint32_t	http_status;
	uint64_t	local_bytes;
	uint64_t	remote_bytes;
	struct gremlin_bytes	error;
	size_t	_size;
} normfs_system_UploadFailed;

static inline size_t
normfs_system_UploadFailed_cached_size(const normfs_system_UploadFailed *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_UploadFailed_size(const normfs_system_UploadFailed *m)
{
	size_t s = 0;
	if (m->file_id != NULL) {
		size_t _child_size = normfs_Id_size(m->file_id);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->reason != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->reason));
	}
	if (m->http_status != 0) {
		s += 1 + gremlin_varint32_size(m->http_status);
	}
	if (m->local_bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->local_bytes);
	}
	if (m->remote_bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->remote_bytes);
	}
	if (m->error.len > 0) {
		s += 1
		   + gremlin_varint_size(m->error.len)
		   + m->error.len;
	}
	((normfs_system_UploadFailed *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_UploadFailed_encode_at(const normfs_system_UploadFailed *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->file_id != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Id_cached_size(m->file_id));
		_off = normfs_Id_encode_at(m->file_id, _buf, _off);
	}
	if (m->reason != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->reason));
	}
	if (m->http_status != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->http_status);
	}
	if (m->local_bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint_encode_at(_buf, _off, m->local_bytes);
	}
	if (m->remote_bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 40u);
		_off = gremlin_varint_encode_at(_buf, _off, m->remote_bytes);
	}
	if (m->error.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->error.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->error.data, m->error.len);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_UploadFailed_encode(const normfs_system_UploadFailed *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_UploadFailed_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_UploadFailed_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	file_id : 1;
		unsigned	reason : 1;
		unsigned	http_status : 1;
		unsigned	local_bytes : 1;
		unsigned	remote_bytes : 1;
		unsigned	error : 1;
	} _has;
	struct gremlin_bytes	file_id;
	normfs_system_UploadFailure	reason;
	uint32_t	http_status;
	uint64_t	local_bytes;
	uint64_t	remote_bytes;
	struct gremlin_bytes	error;
} normfs_system_UploadFailed_reader;

/*@ predicate normfs_system_UploadFailed_reader_spans{L}(normfs_system_UploadFailed_reader *r, uint8_t *s, integer n) =
      (r->_has.file_id ==> gremlin_span_at((uint8_t *)r->file_id.data, r->file_id.len, s, n)) &&
      (r->_has.error ==> gremlin_span_at((uint8_t *)r->error.data, r->error.len, s, n));
*/

/*@ predicate normfs_system_UploadFailed_reader_ok{L}(normfs_system_UploadFailed_reader *r, integer n) =
      r->src_len >= n &&
      normfs_system_UploadFailed_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_UploadFailed_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_UploadFailed_reader_init(normfs_system_UploadFailed_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_UploadFailed_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_system_UploadFailed_reader_spans: normfs_system_UploadFailed_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->file_id.data = d.bytes.data;
			r->file_id.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->file_id.data, r->file_id.len, (uint8_t *)src, len); */
			r->_has.file_id = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->reason = (normfs_system_UploadFailure)(int32_t)(uint32_t)d.value;
			r->_has.reason = 1;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->http_status = d.value;
			r->_has.http_status = true;
			continue;
		}
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->local_bytes = d.value;
			r->_has.local_bytes = true;
			continue;
		}
		if (t.value == 40u /* field 5, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->remote_bytes = d.value;
			r->_has.remote_bytes = true;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->error.data = d.bytes.data;
			r->error.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->error.data, r->error.len, (uint8_t *)src, len); */
			r->_has.error = 1;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_UploadFailed_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.file_id ==>
              out->src == r->file_id.data && out->src_len == r->file_id.len;
    ensures r == \null || !r->_has.file_id ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Id_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_UploadFailed_reader_get_file_id(const normfs_system_UploadFailed_reader *r, normfs_Id_reader *out)
{
	if (r == NULL || !r->_has.file_id) {
		return normfs_Id_reader_init(out, NULL, 0);
	}
	return normfs_Id_reader_init(out, r->file_id.data, r->file_id.len);
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.reason ==> \result == r->reason;
    ensures !(r != \null && r->_has.reason) ==> \result == 0;
*/
static inline normfs_system_UploadFailure
normfs_system_UploadFailed_reader_get_reason(const normfs_system_UploadFailed_reader *r)
{
	if (r == NULL || !r->_has.reason) return 0;
	return r->reason;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.http_status ==> \result == r->http_status;
    ensures !(r != \null && r->_has.http_status) ==> \result == 0;
*/
static inline uint32_t
normfs_system_UploadFailed_reader_get_http_status(const normfs_system_UploadFailed_reader *r)
{
	if (r == NULL || !r->_has.http_status) return 0;
	return r->http_status;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.local_bytes ==> \result == r->local_bytes;
    ensures !(r != \null && r->_has.local_bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_UploadFailed_reader_get_local_bytes(const normfs_system_UploadFailed_reader *r)
{
	if (r == NULL || !r->_has.local_bytes) return 0;
	return r->local_bytes;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.remote_bytes ==> \result == r->remote_bytes;
    ensures !(r != \null && r->_has.remote_bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_UploadFailed_reader_get_remote_bytes(const normfs_system_UploadFailed_reader *r)
{
	if (r == NULL || !r->_has.remote_bytes) return 0;
	return r->remote_bytes;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.error ==> \result == r->error;
    ensures !(r != \null && r->_has.error) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_system_UploadFailed_reader_get_error(const normfs_system_UploadFailed_reader *r)
{
	if (r == NULL || !r->_has.error) return (struct gremlin_bytes){ NULL, 0 };
	return r->error;
}

typedef struct normfs_system_DiskFileDeleted {
	normfs_system_FileKind	kind;
	const normfs_Id *	file_id;
	uint64_t	bytes;
	bool	in_cloud;
	uint64_t	queue_bytes;
	size_t	_size;
} normfs_system_DiskFileDeleted;

static inline size_t
normfs_system_DiskFileDeleted_cached_size(const normfs_system_DiskFileDeleted *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_DiskFileDeleted_size(const normfs_system_DiskFileDeleted *m)
{
	size_t s = 0;
	if (m->kind != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->kind));
	}
	if (m->file_id != NULL) {
		size_t _child_size = normfs_Id_size(m->file_id);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->bytes);
	}
	if (m->in_cloud != false) {
		s += 1 + 1;
	}
	if (m->queue_bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->queue_bytes);
	}
	((normfs_system_DiskFileDeleted *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_DiskFileDeleted_encode_at(const normfs_system_DiskFileDeleted *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->kind != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->kind));
	}
	if (m->file_id != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Id_cached_size(m->file_id));
		_off = normfs_Id_encode_at(m->file_id, _buf, _off);
	}
	if (m->bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint_encode_at(_buf, _off, m->bytes);
	}
	if (m->in_cloud != false) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->in_cloud ? 1u : 0u);
	}
	if (m->queue_bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 40u);
		_off = gremlin_varint_encode_at(_buf, _off, m->queue_bytes);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_DiskFileDeleted_encode(const normfs_system_DiskFileDeleted *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_DiskFileDeleted_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_DiskFileDeleted_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	kind : 1;
		unsigned	file_id : 1;
		unsigned	bytes : 1;
		unsigned	in_cloud : 1;
		unsigned	queue_bytes : 1;
	} _has;
	normfs_system_FileKind	kind;
	struct gremlin_bytes	file_id;
	uint64_t	bytes;
	bool	in_cloud;
	uint64_t	queue_bytes;
} normfs_system_DiskFileDeleted_reader;

/*@ predicate normfs_system_DiskFileDeleted_reader_spans{L}(normfs_system_DiskFileDeleted_reader *r, uint8_t *s, integer n) =
      (r->_has.file_id ==> gremlin_span_at((uint8_t *)r->file_id.data, r->file_id.len, s, n));
*/

/*@ predicate normfs_system_DiskFileDeleted_reader_ok{L}(normfs_system_DiskFileDeleted_reader *r, integer n) =
      r->src_len >= n &&
      normfs_system_DiskFileDeleted_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_DiskFileDeleted_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_DiskFileDeleted_reader_init(normfs_system_DiskFileDeleted_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_DiskFileDeleted_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_system_DiskFileDeleted_reader_spans: normfs_system_DiskFileDeleted_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->kind = (normfs_system_FileKind)(int32_t)(uint32_t)d.value;
			r->_has.kind = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->file_id.data = d.bytes.data;
			r->file_id.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->file_id.data, r->file_id.len, (uint8_t *)src, len); */
			r->_has.file_id = 1;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->bytes = d.value;
			r->_has.bytes = true;
			continue;
		}
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->in_cloud = (d.value != 0);
			r->_has.in_cloud = true;
			continue;
		}
		if (t.value == 40u /* field 5, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->queue_bytes = d.value;
			r->_has.queue_bytes = true;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.kind ==> \result == r->kind;
    ensures !(r != \null && r->_has.kind) ==> \result == 0;
*/
static inline normfs_system_FileKind
normfs_system_DiskFileDeleted_reader_get_kind(const normfs_system_DiskFileDeleted_reader *r)
{
	if (r == NULL || !r->_has.kind) return 0;
	return r->kind;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_DiskFileDeleted_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.file_id ==>
              out->src == r->file_id.data && out->src_len == r->file_id.len;
    ensures r == \null || !r->_has.file_id ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Id_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_DiskFileDeleted_reader_get_file_id(const normfs_system_DiskFileDeleted_reader *r, normfs_Id_reader *out)
{
	if (r == NULL || !r->_has.file_id) {
		return normfs_Id_reader_init(out, NULL, 0);
	}
	return normfs_Id_reader_init(out, r->file_id.data, r->file_id.len);
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.bytes ==> \result == r->bytes;
    ensures !(r != \null && r->_has.bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_DiskFileDeleted_reader_get_bytes(const normfs_system_DiskFileDeleted_reader *r)
{
	if (r == NULL || !r->_has.bytes) return 0;
	return r->bytes;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.in_cloud ==> \result == r->in_cloud;
    ensures !(r != \null && r->_has.in_cloud) ==> \result == false;
*/
static inline bool
normfs_system_DiskFileDeleted_reader_get_in_cloud(const normfs_system_DiskFileDeleted_reader *r)
{
	if (r == NULL || !r->_has.in_cloud) return false;
	return r->in_cloud;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.queue_bytes ==> \result == r->queue_bytes;
    ensures !(r != \null && r->_has.queue_bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_DiskFileDeleted_reader_get_queue_bytes(const normfs_system_DiskFileDeleted_reader *r)
{
	if (r == NULL || !r->_has.queue_bytes) return 0;
	return r->queue_bytes;
}

typedef struct normfs_system_DiskCleanupBlocked {
	normfs_system_CleanupBlock	reason;
	const normfs_Id *	held_at;
	uint64_t	queue_bytes;
	uint64_t	limit_bytes;
	size_t	_size;
} normfs_system_DiskCleanupBlocked;

static inline size_t
normfs_system_DiskCleanupBlocked_cached_size(const normfs_system_DiskCleanupBlocked *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_DiskCleanupBlocked_size(const normfs_system_DiskCleanupBlocked *m)
{
	size_t s = 0;
	if (m->reason != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->reason));
	}
	if (m->held_at != NULL) {
		size_t _child_size = normfs_Id_size(m->held_at);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->queue_bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->queue_bytes);
	}
	if (m->limit_bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->limit_bytes);
	}
	((normfs_system_DiskCleanupBlocked *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_DiskCleanupBlocked_encode_at(const normfs_system_DiskCleanupBlocked *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->reason != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->reason));
	}
	if (m->held_at != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Id_cached_size(m->held_at));
		_off = normfs_Id_encode_at(m->held_at, _buf, _off);
	}
	if (m->queue_bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint_encode_at(_buf, _off, m->queue_bytes);
	}
	if (m->limit_bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint_encode_at(_buf, _off, m->limit_bytes);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_DiskCleanupBlocked_encode(const normfs_system_DiskCleanupBlocked *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_DiskCleanupBlocked_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_DiskCleanupBlocked_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	reason : 1;
		unsigned	held_at : 1;
		unsigned	queue_bytes : 1;
		unsigned	limit_bytes : 1;
	} _has;
	normfs_system_CleanupBlock	reason;
	struct gremlin_bytes	held_at;
	uint64_t	queue_bytes;
	uint64_t	limit_bytes;
} normfs_system_DiskCleanupBlocked_reader;

/*@ predicate normfs_system_DiskCleanupBlocked_reader_spans{L}(normfs_system_DiskCleanupBlocked_reader *r, uint8_t *s, integer n) =
      (r->_has.held_at ==> gremlin_span_at((uint8_t *)r->held_at.data, r->held_at.len, s, n));
*/

/*@ predicate normfs_system_DiskCleanupBlocked_reader_ok{L}(normfs_system_DiskCleanupBlocked_reader *r, integer n) =
      r->src_len >= n &&
      normfs_system_DiskCleanupBlocked_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_DiskCleanupBlocked_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_DiskCleanupBlocked_reader_init(normfs_system_DiskCleanupBlocked_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_DiskCleanupBlocked_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_system_DiskCleanupBlocked_reader_spans: normfs_system_DiskCleanupBlocked_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->reason = (normfs_system_CleanupBlock)(int32_t)(uint32_t)d.value;
			r->_has.reason = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->held_at.data = d.bytes.data;
			r->held_at.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->held_at.data, r->held_at.len, (uint8_t *)src, len); */
			r->_has.held_at = 1;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->queue_bytes = d.value;
			r->_has.queue_bytes = true;
			continue;
		}
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->limit_bytes = d.value;
			r->_has.limit_bytes = true;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.reason ==> \result == r->reason;
    ensures !(r != \null && r->_has.reason) ==> \result == 0;
*/
static inline normfs_system_CleanupBlock
normfs_system_DiskCleanupBlocked_reader_get_reason(const normfs_system_DiskCleanupBlocked_reader *r)
{
	if (r == NULL || !r->_has.reason) return 0;
	return r->reason;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_DiskCleanupBlocked_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.held_at ==>
              out->src == r->held_at.data && out->src_len == r->held_at.len;
    ensures r == \null || !r->_has.held_at ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Id_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_DiskCleanupBlocked_reader_get_held_at(const normfs_system_DiskCleanupBlocked_reader *r, normfs_Id_reader *out)
{
	if (r == NULL || !r->_has.held_at) {
		return normfs_Id_reader_init(out, NULL, 0);
	}
	return normfs_Id_reader_init(out, r->held_at.data, r->held_at.len);
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.queue_bytes ==> \result == r->queue_bytes;
    ensures !(r != \null && r->_has.queue_bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_DiskCleanupBlocked_reader_get_queue_bytes(const normfs_system_DiskCleanupBlocked_reader *r)
{
	if (r == NULL || !r->_has.queue_bytes) return 0;
	return r->queue_bytes;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.limit_bytes ==> \result == r->limit_bytes;
    ensures !(r != \null && r->_has.limit_bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_DiskCleanupBlocked_reader_get_limit_bytes(const normfs_system_DiskCleanupBlocked_reader *r)
{
	if (r == NULL || !r->_has.limit_bytes) return 0;
	return r->limit_bytes;
}

typedef struct normfs_system_MemoryWait {
	uint64_t	waits;
	uint64_t	waiting_ms;
	bool	resumed;
	size_t	_size;
} normfs_system_MemoryWait;

static inline size_t
normfs_system_MemoryWait_cached_size(const normfs_system_MemoryWait *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_MemoryWait_size(const normfs_system_MemoryWait *m)
{
	size_t s = 0;
	if (m->waits != 0) {
		s += 1
		   + gremlin_varint_size(m->waits);
	}
	if (m->waiting_ms != 0) {
		s += 1
		   + gremlin_varint_size(m->waiting_ms);
	}
	if (m->resumed != false) {
		s += 1 + 1;
	}
	((normfs_system_MemoryWait *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_MemoryWait_encode_at(const normfs_system_MemoryWait *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->waits != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, m->waits);
	}
	if (m->waiting_ms != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint_encode_at(_buf, _off, m->waiting_ms);
	}
	if (m->resumed != false) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->resumed ? 1u : 0u);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_MemoryWait_encode(const normfs_system_MemoryWait *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_MemoryWait_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_MemoryWait_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	waits : 1;
		unsigned	waiting_ms : 1;
		unsigned	resumed : 1;
	} _has;
	uint64_t	waits;
	uint64_t	waiting_ms;
	bool	resumed;
} normfs_system_MemoryWait_reader;

/*@ predicate normfs_system_MemoryWait_reader_ok{L}(normfs_system_MemoryWait_reader *r, integer n) =
      r->src_len >= n;
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_MemoryWait_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_MemoryWait_reader_init(normfs_system_MemoryWait_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_MemoryWait_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->waits = d.value;
			r->_has.waits = true;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->waiting_ms = d.value;
			r->_has.waiting_ms = true;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->resumed = (d.value != 0);
			r->_has.resumed = true;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.waits ==> \result == r->waits;
    ensures !(r != \null && r->_has.waits) ==> \result == 0;
*/
static inline uint64_t
normfs_system_MemoryWait_reader_get_waits(const normfs_system_MemoryWait_reader *r)
{
	if (r == NULL || !r->_has.waits) return 0;
	return r->waits;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.waiting_ms ==> \result == r->waiting_ms;
    ensures !(r != \null && r->_has.waiting_ms) ==> \result == 0;
*/
static inline uint64_t
normfs_system_MemoryWait_reader_get_waiting_ms(const normfs_system_MemoryWait_reader *r)
{
	if (r == NULL || !r->_has.waiting_ms) return 0;
	return r->waiting_ms;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.resumed ==> \result == r->resumed;
    ensures !(r != \null && r->_has.resumed) ==> \result == false;
*/
static inline bool
normfs_system_MemoryWait_reader_get_resumed(const normfs_system_MemoryWait_reader *r)
{
	if (r == NULL || !r->_has.resumed) return false;
	return r->resumed;
}

typedef struct normfs_system_QueueState {
	const normfs_Id *	last_id;
	bool	readonly;
	bool	wal;
	bool	store;
	bool	cloud;
	size_t	_size;
} normfs_system_QueueState;

static inline size_t
normfs_system_QueueState_cached_size(const normfs_system_QueueState *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_QueueState_size(const normfs_system_QueueState *m)
{
	size_t s = 0;
	if (m->last_id != NULL) {
		size_t _child_size = normfs_Id_size(m->last_id);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->readonly != false) {
		s += 1 + 1;
	}
	if (m->wal != false) {
		s += 1 + 1;
	}
	if (m->store != false) {
		s += 1 + 1;
	}
	if (m->cloud != false) {
		s += 1 + 1;
	}
	((normfs_system_QueueState *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_QueueState_encode_at(const normfs_system_QueueState *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->last_id != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Id_cached_size(m->last_id));
		_off = normfs_Id_encode_at(m->last_id, _buf, _off);
	}
	if (m->readonly != false) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->readonly ? 1u : 0u);
	}
	if (m->wal != false) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->wal ? 1u : 0u);
	}
	if (m->store != false) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->store ? 1u : 0u);
	}
	if (m->cloud != false) {
		_off = gremlin_varint32_encode_at(_buf, _off, 40u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->cloud ? 1u : 0u);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_QueueState_encode(const normfs_system_QueueState *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_QueueState_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_QueueState_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	last_id : 1;
		unsigned	readonly : 1;
		unsigned	wal : 1;
		unsigned	store : 1;
		unsigned	cloud : 1;
	} _has;
	struct gremlin_bytes	last_id;
	bool	readonly;
	bool	wal;
	bool	store;
	bool	cloud;
} normfs_system_QueueState_reader;

/*@ predicate normfs_system_QueueState_reader_spans{L}(normfs_system_QueueState_reader *r, uint8_t *s, integer n) =
      (r->_has.last_id ==> gremlin_span_at((uint8_t *)r->last_id.data, r->last_id.len, s, n));
*/

/*@ predicate normfs_system_QueueState_reader_ok{L}(normfs_system_QueueState_reader *r, integer n) =
      r->src_len >= n &&
      normfs_system_QueueState_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_QueueState_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_QueueState_reader_init(normfs_system_QueueState_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_QueueState_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_system_QueueState_reader_spans: normfs_system_QueueState_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->last_id.data = d.bytes.data;
			r->last_id.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->last_id.data, r->last_id.len, (uint8_t *)src, len); */
			r->_has.last_id = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->readonly = (d.value != 0);
			r->_has.readonly = true;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->wal = (d.value != 0);
			r->_has.wal = true;
			continue;
		}
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->store = (d.value != 0);
			r->_has.store = true;
			continue;
		}
		if (t.value == 40u /* field 5, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->cloud = (d.value != 0);
			r->_has.cloud = true;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_QueueState_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.last_id ==>
              out->src == r->last_id.data && out->src_len == r->last_id.len;
    ensures r == \null || !r->_has.last_id ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Id_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_QueueState_reader_get_last_id(const normfs_system_QueueState_reader *r, normfs_Id_reader *out)
{
	if (r == NULL || !r->_has.last_id) {
		return normfs_Id_reader_init(out, NULL, 0);
	}
	return normfs_Id_reader_init(out, r->last_id.data, r->last_id.len);
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.readonly ==> \result == r->readonly;
    ensures !(r != \null && r->_has.readonly) ==> \result == false;
*/
static inline bool
normfs_system_QueueState_reader_get_readonly(const normfs_system_QueueState_reader *r)
{
	if (r == NULL || !r->_has.readonly) return false;
	return r->readonly;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.wal ==> \result == r->wal;
    ensures !(r != \null && r->_has.wal) ==> \result == false;
*/
static inline bool
normfs_system_QueueState_reader_get_wal(const normfs_system_QueueState_reader *r)
{
	if (r == NULL || !r->_has.wal) return false;
	return r->wal;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.store ==> \result == r->store;
    ensures !(r != \null && r->_has.store) ==> \result == false;
*/
static inline bool
normfs_system_QueueState_reader_get_store(const normfs_system_QueueState_reader *r)
{
	if (r == NULL || !r->_has.store) return false;
	return r->store;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.cloud ==> \result == r->cloud;
    ensures !(r != \null && r->_has.cloud) ==> \result == false;
*/
static inline bool
normfs_system_QueueState_reader_get_cloud(const normfs_system_QueueState_reader *r)
{
	if (r == NULL || !r->_has.cloud) return false;
	return r->cloud;
}

typedef struct normfs_system_SentUncompressed {
	uint64_t	entries;
	uint64_t	bytes;
	size_t	_size;
} normfs_system_SentUncompressed;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
normfs_system_SentUncompressed_cached_size(const normfs_system_SentUncompressed *m)
{
	return m->_size;
}

/*@ axiomatic normfs_system_SentUncompressed_tsize_ax {
    logic integer normfs_system_SentUncompressed_entries_size{L}(normfs_system_SentUncompressed *m) =
      m->entries != 0 ? 1 + varint_size(m->entries) : 0;

    logic integer normfs_system_SentUncompressed_bytes_size{L}(normfs_system_SentUncompressed *m) =
      m->bytes != 0 ? 1 + varint_size(m->bytes) : 0;

    logic integer normfs_system_SentUncompressed_tsize{L}(normfs_system_SentUncompressed *m) =
      normfs_system_SentUncompressed_entries_size(m) +
      normfs_system_SentUncompressed_bytes_size(m);

    predicate normfs_system_SentUncompressed_own{L1,L2}(normfs_system_SentUncompressed *m) =
      \at(m->entries, L1) == \at(m->entries, L2) &&
      \at(m->bytes, L1) == \at(m->bytes, L2);

    predicate normfs_system_SentUncompressed_nown{L1,L2}(normfs_system_SentUncompressed *m) =
      \at(m->entries, L1) == \at(m->entries, L2) &&
      \at(m->bytes, L1) == \at(m->bytes, L2);

    predicate normfs_system_SentUncompressed_dsame{L1,L2}(normfs_system_SentUncompressed *m) =
      normfs_system_SentUncompressed_own{L1,L2}(m);

    predicate normfs_system_SentUncompressed_csame{L1,L2}(normfs_system_SentUncompressed *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate normfs_system_SentUncompressed_sized{L}(normfs_system_SentUncompressed *m) =
      m->_size == normfs_system_SentUncompressed_tsize(m);

    predicate normfs_system_SentUncompressed_valid{L}(normfs_system_SentUncompressed *m) =
      \valid(m);

    predicate normfs_system_SentUncompressed_bufsep{L}(normfs_system_SentUncompressed *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m));

    lemma normfs_system_SentUncompressed_entries_size_frame{L1,L2}: \forall normfs_system_SentUncompressed *m;
      normfs_system_SentUncompressed_dsame{L1,L2}(m) ==> \at(normfs_system_SentUncompressed_entries_size(m), L1) == \at(normfs_system_SentUncompressed_entries_size(m), L2);

    lemma normfs_system_SentUncompressed_bytes_size_frame{L1,L2}: \forall normfs_system_SentUncompressed *m;
      normfs_system_SentUncompressed_dsame{L1,L2}(m) ==> \at(normfs_system_SentUncompressed_bytes_size(m), L1) == \at(normfs_system_SentUncompressed_bytes_size(m), L2);

    lemma normfs_system_SentUncompressed_tsize_frame{L1,L2}: \forall normfs_system_SentUncompressed *m;
      normfs_system_SentUncompressed_dsame{L1,L2}(m) ==> \at(normfs_system_SentUncompressed_tsize(m), L1) == \at(normfs_system_SentUncompressed_tsize(m), L2);

    lemma normfs_system_SentUncompressed_sized_frame{L1,L2}: \forall normfs_system_SentUncompressed *m;
      normfs_system_SentUncompressed_dsame{L1,L2}(m) ==> normfs_system_SentUncompressed_csame{L1,L2}(m) ==> normfs_system_SentUncompressed_sized{L1}(m) ==> normfs_system_SentUncompressed_sized{L2}(m);

    lemma normfs_system_SentUncompressed_dsame_trans{L1,L2,L3}: \forall normfs_system_SentUncompressed *m;
      normfs_system_SentUncompressed_dsame{L1,L2}(m) ==> normfs_system_SentUncompressed_dsame{L2,L3}(m) ==> normfs_system_SentUncompressed_dsame{L1,L3}(m);

    lemma normfs_system_SentUncompressed_bufsep_sub{L}: \forall normfs_system_SentUncompressed *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> normfs_system_SentUncompressed_bufsep(m, b, lo, hi) ==> normfs_system_SentUncompressed_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires normfs_system_SentUncompressed_valid(m);
     assigns \nothing;
     ensures normfs_system_SentUncompressed_entries_size(m) >= 0;
     ensures normfs_system_SentUncompressed_bytes_size(m) >= 0;
     ensures normfs_system_SentUncompressed_tsize(m) >= 0;
  @/
  void normfs_system_SentUncompressed_tsize_nonneg(normfs_system_SentUncompressed *m)
  {
    /@ assert normfs_system_SentUncompressed_entries_size(m) >= 0; @/
    /@ assert normfs_system_SentUncompressed_bytes_size(m) >= 0; @/
  }
*/

/*@ requires normfs_system_SentUncompressed_valid(m);
    requires normfs_system_SentUncompressed_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(normfs_system_SentUncompressed_tsize(m));
    ensures normfs_system_SentUncompressed_sized(m);
    ensures normfs_system_SentUncompressed_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
normfs_system_SentUncompressed_size(const normfs_system_SentUncompressed *m)
{
	size_t s = 0;
	/*@ ghost normfs_system_SentUncompressed_tsize_nonneg((normfs_system_SentUncompressed *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(normfs_system_SentUncompressed_entries_size(m), Pre) <= \at(normfs_system_SentUncompressed_tsize(m), Pre); */
	if (m->entries != 0) {
		s += 1
		   + gremlin_varint_size(m->entries);
	}
	/*@ assert s == \at(s, _A0) + \at(normfs_system_SentUncompressed_entries_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(normfs_system_SentUncompressed_bytes_size(m), Pre) <= \at(normfs_system_SentUncompressed_tsize(m), Pre); */
	if (m->bytes != 0) {
		s += 1
		   + gremlin_varint_size(m->bytes);
	}
	/*@ assert s == \at(s, _A1) + \at(normfs_system_SentUncompressed_bytes_size(m), Pre); */
	/*@ assert s == \at(normfs_system_SentUncompressed_tsize(m), Pre); */
	/*@ assert normfs_system_SentUncompressed_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((normfs_system_SentUncompressed *)m)->_size = s;
	/*@ assert \at(m->entries, _Aw) == m->entries; */
	/*@ assert \at(m->bytes, _Aw) == m->bytes; */
	/*@ assert normfs_system_SentUncompressed_nown{_Aw,Here}((normfs_system_SentUncompressed *)m); */
	/*@ assert normfs_system_SentUncompressed_own{_Aw,Here}((normfs_system_SentUncompressed *)m); */
	/*@ assert normfs_system_SentUncompressed_dsame{_Aw,Here}(m); */
	/*@ assert normfs_system_SentUncompressed_dsame{Pre,Here}(m); */
	/*@ assert normfs_system_SentUncompressed_tsize(m) == \at(normfs_system_SentUncompressed_tsize(m), Pre); */
	return s;
}

/*@ requires normfs_system_SentUncompressed_valid(m) && normfs_system_SentUncompressed_sized(m);
    requires _off + normfs_system_SentUncompressed_entries_size(m) <= 0x7fffffffffffffff;
    requires normfs_system_SentUncompressed_entries_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_system_SentUncompressed_entries_size(m) - 1));
    requires normfs_system_SentUncompressed_bufsep(m, _buf, _off, _off + normfs_system_SentUncompressed_entries_size(m) - 1);
    assigns _buf[_off .. _off + normfs_system_SentUncompressed_entries_size(m) - 1];
    ensures \result == \old(_off + normfs_system_SentUncompressed_entries_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_system_SentUncompressed_encode_entries_at(const normfs_system_SentUncompressed *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_system_SentUncompressed_tsize_nonneg((normfs_system_SentUncompressed *)m); */
	/*@ ghost _A0: ; */
	if (m->entries != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, m->entries);
	}
	return _off;
}

/*@ requires normfs_system_SentUncompressed_valid(m) && normfs_system_SentUncompressed_sized(m);
    requires _off + normfs_system_SentUncompressed_bytes_size(m) <= 0x7fffffffffffffff;
    requires normfs_system_SentUncompressed_bytes_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_system_SentUncompressed_bytes_size(m) - 1));
    requires normfs_system_SentUncompressed_bufsep(m, _buf, _off, _off + normfs_system_SentUncompressed_bytes_size(m) - 1);
    assigns _buf[_off .. _off + normfs_system_SentUncompressed_bytes_size(m) - 1];
    ensures \result == \old(_off + normfs_system_SentUncompressed_bytes_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_system_SentUncompressed_encode_bytes_at(const normfs_system_SentUncompressed *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_system_SentUncompressed_tsize_nonneg((normfs_system_SentUncompressed *)m); */
	/*@ ghost _A1: ; */
	if (m->bytes != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint_encode_at(_buf, _off, m->bytes);
	}
	return _off;
}

/*@ requires normfs_system_SentUncompressed_valid(m) && normfs_system_SentUncompressed_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires normfs_system_SentUncompressed_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
normfs_system_SentUncompressed_encode_at(const normfs_system_SentUncompressed *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_system_SentUncompressed_tsize_nonneg((normfs_system_SentUncompressed *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(normfs_system_SentUncompressed_entries_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_system_SentUncompressed_encode_entries_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(normfs_system_SentUncompressed_entries_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert normfs_system_SentUncompressed_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_system_SentUncompressed_bytes_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_system_SentUncompressed_encode_bytes_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(normfs_system_SentUncompressed_bytes_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(normfs_system_SentUncompressed_tsize(m), Pre); */
	return _off;
}

/*@ requires normfs_system_SentUncompressed_valid(m) && normfs_system_SentUncompressed_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires normfs_system_SentUncompressed_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
normfs_system_SentUncompressed_encode(const normfs_system_SentUncompressed *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_SentUncompressed_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_SentUncompressed_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	entries : 1;
		unsigned	bytes : 1;
	} _has;
	uint64_t	entries;
	uint64_t	bytes;
} normfs_system_SentUncompressed_reader;

/*@ predicate normfs_system_SentUncompressed_reader_ok{L}(normfs_system_SentUncompressed_reader *r, integer n) =
      r->src_len >= n;
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_SentUncompressed_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_SentUncompressed_reader_init(normfs_system_SentUncompressed_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_SentUncompressed_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->entries = d.value;
			r->_has.entries = true;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->bytes = d.value;
			r->_has.bytes = true;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.entries ==> \result == r->entries;
    ensures !(r != \null && r->_has.entries) ==> \result == 0;
*/
static inline uint64_t
normfs_system_SentUncompressed_reader_get_entries(const normfs_system_SentUncompressed_reader *r)
{
	if (r == NULL || !r->_has.entries) return 0;
	return r->entries;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.bytes ==> \result == r->bytes;
    ensures !(r != \null && r->_has.bytes) ==> \result == 0;
*/
static inline uint64_t
normfs_system_SentUncompressed_reader_get_bytes(const normfs_system_SentUncompressed_reader *r)
{
	if (r == NULL || !r->_has.bytes) return 0;
	return r->bytes;
}

typedef struct normfs_system_FollowerDropped {
	const normfs_Id *	first_missed;
	size_t	_size;
} normfs_system_FollowerDropped;

static inline size_t
normfs_system_FollowerDropped_cached_size(const normfs_system_FollowerDropped *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_FollowerDropped_size(const normfs_system_FollowerDropped *m)
{
	size_t s = 0;
	if (m->first_missed != NULL) {
		size_t _child_size = normfs_Id_size(m->first_missed);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	((normfs_system_FollowerDropped *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_FollowerDropped_encode_at(const normfs_system_FollowerDropped *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->first_missed != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Id_cached_size(m->first_missed));
		_off = normfs_Id_encode_at(m->first_missed, _buf, _off);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_FollowerDropped_encode(const normfs_system_FollowerDropped *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_FollowerDropped_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_FollowerDropped_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	first_missed : 1;
	} _has;
	struct gremlin_bytes	first_missed;
} normfs_system_FollowerDropped_reader;

/*@ predicate normfs_system_FollowerDropped_reader_spans{L}(normfs_system_FollowerDropped_reader *r, uint8_t *s, integer n) =
      (r->_has.first_missed ==> gremlin_span_at((uint8_t *)r->first_missed.data, r->first_missed.len, s, n));
*/

/*@ predicate normfs_system_FollowerDropped_reader_ok{L}(normfs_system_FollowerDropped_reader *r, integer n) =
      r->src_len >= n &&
      normfs_system_FollowerDropped_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_FollowerDropped_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_FollowerDropped_reader_init(normfs_system_FollowerDropped_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_FollowerDropped_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_system_FollowerDropped_reader_spans: normfs_system_FollowerDropped_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->first_missed.data = d.bytes.data;
			r->first_missed.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->first_missed.data, r->first_missed.len, (uint8_t *)src, len); */
			r->_has.first_missed = 1;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_FollowerDropped_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.first_missed ==>
              out->src == r->first_missed.data && out->src_len == r->first_missed.len;
    ensures r == \null || !r->_has.first_missed ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Id_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_FollowerDropped_reader_get_first_missed(const normfs_system_FollowerDropped_reader *r, normfs_Id_reader *out)
{
	if (r == NULL || !r->_has.first_missed) {
		return normfs_Id_reader_init(out, NULL, 0);
	}
	return normfs_Id_reader_init(out, r->first_missed.data, r->first_missed.len);
}

typedef struct normfs_system_Event {
	const normfs_Stamp *	stamp;
	normfs_system_EventType	type;
	uint64_t	dropped_before;
	struct gremlin_bytes	queue;
	const normfs_system_File *	file;
	const normfs_system_InCloud *	in_cloud;
	const normfs_system_UploadFailed *	upload_failed;
	const normfs_system_DiskFileDeleted *	disk_file_deleted;
	const normfs_system_DiskCleanupBlocked *	disk_cleanup_blocked;
	const normfs_system_MemoryWait *	memory_wait;
	const normfs_system_QueueState *	queue_state;
	const normfs_system_SentUncompressed *	sent_uncompressed;
	const normfs_system_FollowerDropped *	follower_dropped;
	size_t	_size;
} normfs_system_Event;

static inline size_t
normfs_system_Event_cached_size(const normfs_system_Event *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
normfs_system_Event_size(const normfs_system_Event *m)
{
	size_t s = 0;
	if (m->stamp != NULL) {
		size_t _child_size = normfs_Stamp_size(m->stamp);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->type != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->type));
	}
	if (m->dropped_before != 0) {
		s += 1
		   + gremlin_varint_size(m->dropped_before);
	}
	if (m->queue.len > 0) {
		s += 1
		   + gremlin_varint_size(m->queue.len)
		   + m->queue.len;
	}
	if (m->file != NULL) {
		size_t _child_size = normfs_system_File_size(m->file);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->in_cloud != NULL) {
		size_t _child_size = normfs_system_InCloud_size(m->in_cloud);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->upload_failed != NULL) {
		size_t _child_size = normfs_system_UploadFailed_size(m->upload_failed);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->disk_file_deleted != NULL) {
		size_t _child_size = normfs_system_DiskFileDeleted_size(m->disk_file_deleted);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->disk_cleanup_blocked != NULL) {
		size_t _child_size = normfs_system_DiskCleanupBlocked_size(m->disk_cleanup_blocked);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->memory_wait != NULL) {
		size_t _child_size = normfs_system_MemoryWait_size(m->memory_wait);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->queue_state != NULL) {
		size_t _child_size = normfs_system_QueueState_size(m->queue_state);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->sent_uncompressed != NULL) {
		size_t _child_size = normfs_system_SentUncompressed_size(m->sent_uncompressed);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->follower_dropped != NULL) {
		size_t _child_size = normfs_system_FollowerDropped_size(m->follower_dropped);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	((normfs_system_Event *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
normfs_system_Event_encode_at(const normfs_system_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->stamp != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_Stamp_cached_size(m->stamp));
		_off = normfs_Stamp_encode_at(m->stamp, _buf, _off);
	}
	if (m->type != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->type));
	}
	if (m->dropped_before != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint_encode_at(_buf, _off, m->dropped_before);
	}
	if (m->queue.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->queue.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->queue.data, m->queue.len);
	}
	if (m->file != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 82u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_File_cached_size(m->file));
		_off = normfs_system_File_encode_at(m->file, _buf, _off);
	}
	if (m->in_cloud != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 90u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_InCloud_cached_size(m->in_cloud));
		_off = normfs_system_InCloud_encode_at(m->in_cloud, _buf, _off);
	}
	if (m->upload_failed != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 98u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_UploadFailed_cached_size(m->upload_failed));
		_off = normfs_system_UploadFailed_encode_at(m->upload_failed, _buf, _off);
	}
	if (m->disk_file_deleted != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 106u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_DiskFileDeleted_cached_size(m->disk_file_deleted));
		_off = normfs_system_DiskFileDeleted_encode_at(m->disk_file_deleted, _buf, _off);
	}
	if (m->disk_cleanup_blocked != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 114u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_DiskCleanupBlocked_cached_size(m->disk_cleanup_blocked));
		_off = normfs_system_DiskCleanupBlocked_encode_at(m->disk_cleanup_blocked, _buf, _off);
	}
	if (m->memory_wait != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 122u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_MemoryWait_cached_size(m->memory_wait));
		_off = normfs_system_MemoryWait_encode_at(m->memory_wait, _buf, _off);
	}
	if (m->queue_state != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 130u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_QueueState_cached_size(m->queue_state));
		_off = normfs_system_QueueState_encode_at(m->queue_state, _buf, _off);
	}
	if (m->sent_uncompressed != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 138u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_SentUncompressed_cached_size(m->sent_uncompressed));
		_off = normfs_system_SentUncompressed_encode_at(m->sent_uncompressed, _buf, _off);
	}
	if (m->follower_dropped != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 146u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_system_FollowerDropped_cached_size(m->follower_dropped));
		_off = normfs_system_FollowerDropped_encode_at(m->follower_dropped, _buf, _off);
	}
	return _off;
}

__attribute__((unused)) static void
normfs_system_Event_encode(const normfs_system_Event *m, struct gremlin_writer *w)
{
	w->offset = normfs_system_Event_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_system_Event_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	stamp : 1;
		unsigned	type : 1;
		unsigned	dropped_before : 1;
		unsigned	queue : 1;
		unsigned	file : 1;
		unsigned	in_cloud : 1;
		unsigned	upload_failed : 1;
		unsigned	disk_file_deleted : 1;
		unsigned	disk_cleanup_blocked : 1;
		unsigned	memory_wait : 1;
		unsigned	queue_state : 1;
		unsigned	sent_uncompressed : 1;
		unsigned	follower_dropped : 1;
	} _has;
	struct gremlin_bytes	stamp;
	normfs_system_EventType	type;
	uint64_t	dropped_before;
	struct gremlin_bytes	queue;
	struct gremlin_bytes	file;
	struct gremlin_bytes	in_cloud;
	struct gremlin_bytes	upload_failed;
	struct gremlin_bytes	disk_file_deleted;
	struct gremlin_bytes	disk_cleanup_blocked;
	struct gremlin_bytes	memory_wait;
	struct gremlin_bytes	queue_state;
	struct gremlin_bytes	sent_uncompressed;
	struct gremlin_bytes	follower_dropped;
} normfs_system_Event_reader;

/*@ predicate normfs_system_Event_reader_spans_0{L}(normfs_system_Event_reader *r, uint8_t *s, integer n) =
      (r->_has.stamp ==> gremlin_span_at((uint8_t *)r->stamp.data, r->stamp.len, s, n)) &&
      (r->_has.queue ==> gremlin_span_at((uint8_t *)r->queue.data, r->queue.len, s, n)) &&
      (r->_has.file ==> gremlin_span_at((uint8_t *)r->file.data, r->file.len, s, n)) &&
      (r->_has.in_cloud ==> gremlin_span_at((uint8_t *)r->in_cloud.data, r->in_cloud.len, s, n)) &&
      (r->_has.upload_failed ==> gremlin_span_at((uint8_t *)r->upload_failed.data, r->upload_failed.len, s, n)) &&
      (r->_has.disk_file_deleted ==> gremlin_span_at((uint8_t *)r->disk_file_deleted.data, r->disk_file_deleted.len, s, n));
*/

/*@ predicate normfs_system_Event_reader_spans_1{L}(normfs_system_Event_reader *r, uint8_t *s, integer n) =
      (r->_has.disk_cleanup_blocked ==> gremlin_span_at((uint8_t *)r->disk_cleanup_blocked.data, r->disk_cleanup_blocked.len, s, n)) &&
      (r->_has.memory_wait ==> gremlin_span_at((uint8_t *)r->memory_wait.data, r->memory_wait.len, s, n)) &&
      (r->_has.queue_state ==> gremlin_span_at((uint8_t *)r->queue_state.data, r->queue_state.len, s, n)) &&
      (r->_has.sent_uncompressed ==> gremlin_span_at((uint8_t *)r->sent_uncompressed.data, r->sent_uncompressed.len, s, n)) &&
      (r->_has.follower_dropped ==> gremlin_span_at((uint8_t *)r->follower_dropped.data, r->follower_dropped.len, s, n));
*/

/*@ predicate normfs_system_Event_reader_ok{L}(normfs_system_Event_reader *r, integer n) =
      r->src_len >= n &&
      normfs_system_Event_reader_spans_0(r, (uint8_t *)r->src, n) &&
      normfs_system_Event_reader_spans_1(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_system_Event_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_init(normfs_system_Event_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_system_Event_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_system_Event_reader_spans_0: normfs_system_Event_reader_spans_0(r, (uint8_t *)src, len);
	    loop invariant normfs_system_Event_reader_spans_1: normfs_system_Event_reader_spans_1(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->stamp.data = d.bytes.data;
			r->stamp.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->stamp.data, r->stamp.len, (uint8_t *)src, len); */
			r->_has.stamp = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->type = (normfs_system_EventType)(int32_t)(uint32_t)d.value;
			r->_has.type = 1;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->dropped_before = d.value;
			r->_has.dropped_before = true;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->queue.data = d.bytes.data;
			r->queue.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->queue.data, r->queue.len, (uint8_t *)src, len); */
			r->_has.queue = 1;
			continue;
		}
		if (t.value == 82u /* field 10, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->file.data = d.bytes.data;
			r->file.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->file.data, r->file.len, (uint8_t *)src, len); */
			r->_has.file = 1;
			continue;
		}
		if (t.value == 90u /* field 11, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->in_cloud.data = d.bytes.data;
			r->in_cloud.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->in_cloud.data, r->in_cloud.len, (uint8_t *)src, len); */
			r->_has.in_cloud = 1;
			continue;
		}
		if (t.value == 98u /* field 12, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->upload_failed.data = d.bytes.data;
			r->upload_failed.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->upload_failed.data, r->upload_failed.len, (uint8_t *)src, len); */
			r->_has.upload_failed = 1;
			continue;
		}
		if (t.value == 106u /* field 13, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->disk_file_deleted.data = d.bytes.data;
			r->disk_file_deleted.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->disk_file_deleted.data, r->disk_file_deleted.len, (uint8_t *)src, len); */
			r->_has.disk_file_deleted = 1;
			continue;
		}
		if (t.value == 114u /* field 14, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->disk_cleanup_blocked.data = d.bytes.data;
			r->disk_cleanup_blocked.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->disk_cleanup_blocked.data, r->disk_cleanup_blocked.len, (uint8_t *)src, len); */
			r->_has.disk_cleanup_blocked = 1;
			continue;
		}
		if (t.value == 122u /* field 15, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->memory_wait.data = d.bytes.data;
			r->memory_wait.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->memory_wait.data, r->memory_wait.len, (uint8_t *)src, len); */
			r->_has.memory_wait = 1;
			continue;
		}
		if (t.value == 130u /* field 16, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->queue_state.data = d.bytes.data;
			r->queue_state.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->queue_state.data, r->queue_state.len, (uint8_t *)src, len); */
			r->_has.queue_state = 1;
			continue;
		}
		if (t.value == 138u /* field 17, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->sent_uncompressed.data = d.bytes.data;
			r->sent_uncompressed.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->sent_uncompressed.data, r->sent_uncompressed.len, (uint8_t *)src, len); */
			r->_has.sent_uncompressed = 1;
			continue;
		}
		if (t.value == 146u /* field 18, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->follower_dropped.data = d.bytes.data;
			r->follower_dropped.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->follower_dropped.data, r->follower_dropped.len, (uint8_t *)src, len); */
			r->_has.follower_dropped = 1;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.stamp ==>
              out->src == r->stamp.data && out->src_len == r->stamp.len;
    ensures r == \null || !r->_has.stamp ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_Stamp_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_stamp(const normfs_system_Event_reader *r, normfs_Stamp_reader *out)
{
	if (r == NULL || !r->_has.stamp) {
		return normfs_Stamp_reader_init(out, NULL, 0);
	}
	return normfs_Stamp_reader_init(out, r->stamp.data, r->stamp.len);
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.type ==> \result == r->type;
    ensures !(r != \null && r->_has.type) ==> \result == 0;
*/
static inline normfs_system_EventType
normfs_system_Event_reader_get_type(const normfs_system_Event_reader *r)
{
	if (r == NULL || !r->_has.type) return 0;
	return r->type;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.dropped_before ==> \result == r->dropped_before;
    ensures !(r != \null && r->_has.dropped_before) ==> \result == 0;
*/
static inline uint64_t
normfs_system_Event_reader_get_dropped_before(const normfs_system_Event_reader *r)
{
	if (r == NULL || !r->_has.dropped_before) return 0;
	return r->dropped_before;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.queue ==> \result == r->queue;
    ensures !(r != \null && r->_has.queue) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_system_Event_reader_get_queue(const normfs_system_Event_reader *r)
{
	if (r == NULL || !r->_has.queue) return (struct gremlin_bytes){ NULL, 0 };
	return r->queue;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.file ==>
              out->src == r->file.data && out->src_len == r->file.len;
    ensures r == \null || !r->_has.file ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_File_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_file(const normfs_system_Event_reader *r, normfs_system_File_reader *out)
{
	if (r == NULL || !r->_has.file) {
		return normfs_system_File_reader_init(out, NULL, 0);
	}
	return normfs_system_File_reader_init(out, r->file.data, r->file.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.in_cloud ==>
              out->src == r->in_cloud.data && out->src_len == r->in_cloud.len;
    ensures r == \null || !r->_has.in_cloud ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_InCloud_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_in_cloud(const normfs_system_Event_reader *r, normfs_system_InCloud_reader *out)
{
	if (r == NULL || !r->_has.in_cloud) {
		return normfs_system_InCloud_reader_init(out, NULL, 0);
	}
	return normfs_system_InCloud_reader_init(out, r->in_cloud.data, r->in_cloud.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.upload_failed ==>
              out->src == r->upload_failed.data && out->src_len == r->upload_failed.len;
    ensures r == \null || !r->_has.upload_failed ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_UploadFailed_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_upload_failed(const normfs_system_Event_reader *r, normfs_system_UploadFailed_reader *out)
{
	if (r == NULL || !r->_has.upload_failed) {
		return normfs_system_UploadFailed_reader_init(out, NULL, 0);
	}
	return normfs_system_UploadFailed_reader_init(out, r->upload_failed.data, r->upload_failed.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.disk_file_deleted ==>
              out->src == r->disk_file_deleted.data && out->src_len == r->disk_file_deleted.len;
    ensures r == \null || !r->_has.disk_file_deleted ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_DiskFileDeleted_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_disk_file_deleted(const normfs_system_Event_reader *r, normfs_system_DiskFileDeleted_reader *out)
{
	if (r == NULL || !r->_has.disk_file_deleted) {
		return normfs_system_DiskFileDeleted_reader_init(out, NULL, 0);
	}
	return normfs_system_DiskFileDeleted_reader_init(out, r->disk_file_deleted.data, r->disk_file_deleted.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.disk_cleanup_blocked ==>
              out->src == r->disk_cleanup_blocked.data && out->src_len == r->disk_cleanup_blocked.len;
    ensures r == \null || !r->_has.disk_cleanup_blocked ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_DiskCleanupBlocked_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_disk_cleanup_blocked(const normfs_system_Event_reader *r, normfs_system_DiskCleanupBlocked_reader *out)
{
	if (r == NULL || !r->_has.disk_cleanup_blocked) {
		return normfs_system_DiskCleanupBlocked_reader_init(out, NULL, 0);
	}
	return normfs_system_DiskCleanupBlocked_reader_init(out, r->disk_cleanup_blocked.data, r->disk_cleanup_blocked.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.memory_wait ==>
              out->src == r->memory_wait.data && out->src_len == r->memory_wait.len;
    ensures r == \null || !r->_has.memory_wait ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_MemoryWait_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_memory_wait(const normfs_system_Event_reader *r, normfs_system_MemoryWait_reader *out)
{
	if (r == NULL || !r->_has.memory_wait) {
		return normfs_system_MemoryWait_reader_init(out, NULL, 0);
	}
	return normfs_system_MemoryWait_reader_init(out, r->memory_wait.data, r->memory_wait.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.queue_state ==>
              out->src == r->queue_state.data && out->src_len == r->queue_state.len;
    ensures r == \null || !r->_has.queue_state ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_QueueState_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_queue_state(const normfs_system_Event_reader *r, normfs_system_QueueState_reader *out)
{
	if (r == NULL || !r->_has.queue_state) {
		return normfs_system_QueueState_reader_init(out, NULL, 0);
	}
	return normfs_system_QueueState_reader_init(out, r->queue_state.data, r->queue_state.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.sent_uncompressed ==>
              out->src == r->sent_uncompressed.data && out->src_len == r->sent_uncompressed.len;
    ensures r == \null || !r->_has.sent_uncompressed ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_SentUncompressed_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_sent_uncompressed(const normfs_system_Event_reader *r, normfs_system_SentUncompressed_reader *out)
{
	if (r == NULL || !r->_has.sent_uncompressed) {
		return normfs_system_SentUncompressed_reader_init(out, NULL, 0);
	}
	return normfs_system_SentUncompressed_reader_init(out, r->sent_uncompressed.data, r->sent_uncompressed.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_system_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.follower_dropped ==>
              out->src == r->follower_dropped.data && out->src_len == r->follower_dropped.len;
    ensures r == \null || !r->_has.follower_dropped ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_system_FollowerDropped_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_system_Event_reader_get_follower_dropped(const normfs_system_Event_reader *r, normfs_system_FollowerDropped_reader *out)
{
	if (r == NULL || !r->_has.follower_dropped) {
		return normfs_system_FollowerDropped_reader_init(out, NULL, 0);
	}
	return normfs_system_FollowerDropped_reader_init(out, r->follower_dropped.data, r->follower_dropped.len);
}

#endif
