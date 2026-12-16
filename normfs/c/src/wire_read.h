#ifndef NORMFS_WIRE_READ_H
#define NORMFS_WIRE_READ_H

#include "normfs/wire.h"
#include "normfs.pb.h"

/* The statuses pass gremlin's codes through; c99 has no _Static_assert. */
typedef char normfs_wire_codes_ok[
    (int)GREMLIN_OK == NORMFS_WIRE_OK &&
    (int)GREMLIN_ERROR_TRUNCATED == NORMFS_WIRE_ERR_TRUNCATED &&
    (int)GREMLIN_ERROR_OVERFLOW == NORMFS_WIRE_ERR_OVERFLOW &&
    (int)GREMLIN_ERROR_INVALID_WIRE_TYPE == NORMFS_WIRE_ERR_BAD_WIRE_TYPE &&
    (int)GREMLIN_ERROR_INVALID_FIELD_NUM == NORMFS_WIRE_ERR_BAD_FIELD_NUM ? 1 : -1];

/*@ predicate normfs_wire_span_in(struct normfs_wire_span s, integer n) =
      s.off <= n && s.len <= n - s.off;

    predicate normfs_wire_status(integer s) =
      s == NORMFS_WIRE_OK ||
      s == NORMFS_WIRE_ERR_TRUNCATED ||
      s == NORMFS_WIRE_ERR_OVERFLOW ||
      s == NORMFS_WIRE_ERR_BAD_WIRE_TYPE ||
      s == NORMFS_WIRE_ERR_BAD_FIELD_NUM ||
      s == NORMFS_WIRE_ERR_REPEATED;
*/

/*@ requires b.len == 0 || gremlin_span_in(b, (uint8_t *)buf, len);
    assigns \nothing;
    ensures normfs_wire_span_in(\result, len);
*/
static struct normfs_wire_span
normfs_wire_span_of(const uint8_t *buf, size_t len, struct gremlin_bytes b)
{
	struct normfs_wire_span s = {0u, 0u};

	(void)len;
	if (b.len == 0u) return s;
	s.off = (size_t)(b.data - buf);
	s.len = b.len;
	return s;
}

/* protobuf merges a message field that comes twice; the readers keep only
 * the last, so a second tag is refused. */
/*@ requires n == 0 || \valid_read(p + (0 .. n - 1));
    assigns \nothing;
    ensures \result == 0 || \result == 1;
*/
static int
normfs_wire_repeats(const uint8_t *p, size_t n, uint32_t tag)
{
	int seen = 0;
	size_t offset = 0u;
	/*@ loop invariant 0 <= offset <= n;
	    loop invariant seen == 0 || seen == 1;
	    loop assigns offset, seen;
	    loop variant n - offset;
	*/
	while (offset < n) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(p + offset, n - offset);
		if (t.error != GREMLIN_OK) return 0;
		offset += t.consumed;
		if (t.value == tag) {
			if (seen) return 1;
			seen = 1;
		}
		unsigned wt = (unsigned)(t.value % 8u);
		if (wt == 6u || wt == 7u) return 0;
		struct gremlin_skip_result sk =
			gremlin_skip_data(p + offset, n - offset, (enum gremlin_wire_type)wt);
		if (sk.error != GREMLIN_OK) return 0;
		offset += sk.consumed;
	}
	return 0;
}

/*@ requires len == 0 || \valid_read(buf + (0 .. len - 1));
    requires gremlin_span_in(m, (uint8_t *)buf, len);
    requires \valid(raw);
    assigns *raw;
    ensures normfs_wire_status(\result);
    ensures normfs_wire_span_in(*raw, len);
*/
static inline int
normfs_wire_id(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_wire_span *raw)
{
	normfs_Id_reader id;
	enum gremlin_error err;

	raw->off = 0u;
	raw->len = 0u;
	err = normfs_Id_reader_init(&id, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (id._has.raw)
		*raw = normfs_wire_span_of(buf, len, id.raw);
	return NORMFS_WIRE_OK;
}

#endif /* NORMFS_WIRE_READ_H */
