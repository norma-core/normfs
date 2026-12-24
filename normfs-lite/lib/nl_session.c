#include "nl_session.h"
#include <string.h>
#include "nl_disk.h"
#include "nl_math.h"
#include "normfs.pb.h"
#include "normfs/request.h"
#include "normfs/response.h"

enum { SETUP, PING, WRITE, READ_REFUSED };

struct scratch {
    union {
        struct { struct normfs_request_span spans[NL_PACKETS]; struct nl_record rec[NL_PACKETS]; } in;
        struct { normfs_Id id[NL_PACKETS]; const normfs_Id *ptr[NL_PACKETS]; uint8_t raw[NL_PACKETS][8]; } out;
    };
};

size_t nl_scratch_size(void) { return sizeof(struct scratch); }

void nl_conn_init(struct nl_conn *c, struct nl_store *s, const struct nl_clock *clock)
{
    memset(c, 0, sizeof *c);
    c->store = s;
    c->clock = clock;
    c->seeking = c->holding = -1;
}

static struct nl_reply *reply(struct nl_conn *c, uint8_t kind, uint64_t id)
{
    struct nl_reply *r = &c->replies[(c->reply_head + c->reply_count++) % NL_PENDING];
    *r = (struct nl_reply){.kind = kind, .id = id};
    return r;
}

static void do_write(struct nl_conn *c, const uint8_t *msg, const struct normfs_request *q, struct scratch *sc)
{
    struct nl_reply *r = reply(c, WRITE, q->write_id);
    if (q->write_packets == 0) return;                   // done, with no ids
    int queue = -1;
    if (q->write_packets <= NL_PACKETS) queue = nl_queue_open(c->store, (const char *)msg + q->write_queue_id.off, q->write_queue_id.len);
    if (queue < 0 || queue + 1 == c->store->reserved) { r->error = normfs_WriteResponse_Result_WR_SERVER_ERROR; return; }
    for (size_t i = 0; i < q->write_packets; i++)        // the last to the first is not needed: rec does not overlap spans
        sc->in.rec[i] = (struct nl_record){msg + sc->in.spans[i].off, (uint32_t)sc->in.spans[i].len};
    if (nl_append(c->store, queue, sc->in.rec, q->write_packets, &r->a)) r->count = (uint32_t)q->write_packets;
    else r->error = normfs_WriteResponse_Result_WR_SERVER_ERROR;
}

static void do_read(struct nl_conn *c, const uint8_t *msg, const struct normfs_request *q)
{
    bool follow = q->read_limit == 0;
    int follows = 0;
    struct nl_read *r = NULL;
    for (int i = 0; i < c->top; i++) {
        if (!c->reads[i].used) { if (!r) r = &c->reads[i]; }
        else if (c->reads[i].follow) follows++;
    }
    int queue = -1;
    if (!(follow && follows >= NL_FOLLOWS)) queue = nl_queue_open(c->store, (const char *)msg + q->read_queue_id.off, q->read_queue_id.len);
    if (queue < 0) { reply(c, READ_REFUSED, q->read_id)->error = normfs_ReadResponse_Result_RR_SERVER_ERROR; return; }

    if (!r) r = &c->reads[c->top++];                     // nl_conn_input made sure there is one
    uint64_t offset = q->has_read_offset_id ? nl_id_read(msg + q->read_offset_id_raw.off, q->read_offset_id_raw.len) : 0;
    bool tail = q->has_read_offset && q->read_offset_type == normfs_OffsetType_OT_SHIFT_FROM_TAIL;
    uint64_t last = 0, first = 0;
    bool any = nl_last_id(c->store, queue, &last);
    *r = (struct nl_read){.used = true, .follow = follow, .queue = (int16_t)queue, .read_id = q->read_id,
                          .step = q->read_step ? q->read_step : 1, .end = NL_NEVER};
    if (!tail) r->next = offset;
    else if (follow && offset == 0) r->next = any ? last + 1 : 0;        // only what comes from now on
    else r->next = any ? nl_tail_start(last, offset) : 0;
    if (follow && tail && offset != 0 && !any) { r->fail = normfs_ReadResponse_Result_RR_QUEUE_NOT_FOUND; return; }
    // As in NormFS: with step 1 a follow from beyond the end does not wait for that id, it takes the very next record.
    if (follow && r->step == 1 && r->next > (any ? last + 1 : 0)) r->next = any ? last + 1 : 0;
    if (!follow) {
        r->end = nl_read_end(r->next, q->read_limit, r->step);
        if (r->end > last) r->end = last;
        if (!any || r->next > last) { r->next = 1; r->end = 0; return; } // nothing to send
    }
    if (any && r->next <= last && !nl_disk_first(c->store, queue, &first) && (!nl_first_id(c->store, queue, &first) || r->next < first)) r->fail = normfs_ReadResponse_Result_RR_NOT_FOUND;
}

enum nl_input nl_conn_input(struct nl_conn *c, const uint8_t *msg, size_t len, void *scratch)
{
    struct scratch *sc = scratch;
    struct normfs_request q;
    int32_t enc[8];
    int st = normfs_request_decode(msg, len, &q, sc->in.spans, NL_PACKETS, enc, 8);
    if (st != NORMFS_REQUEST_OK && st != NORMFS_REQUEST_ERR_NO_SPACE) return NL_BAD;
    if (c->reply_count + 4 > NL_PENDING) return NL_BUSY;
    if (q.has_read) {
        int i = 0;
        while (i < c->top && c->reads[i].used) i++;
        if (i == NL_READS) return NL_BUSY;               // follows alone cannot fill all places, so this passes
    }
    if (q.has_setup) reply(c, SETUP, q.setup_version);
    if (q.has_ping) {
        struct nl_reply *r = reply(c, PING, q.ping_sequence);
        r->a = q.ping_client_timestamp_ns;
    }
    if (q.has_write) do_write(c, msg, &q, sc);
    if (q.has_read) do_read(c, msg, &q);
    return NL_OK;
}

static size_t encode(const normfs_ServerResponse *m, uint8_t *out, size_t cap)
{
    size_t n = normfs_response_size(m);
    if (n <= cap) normfs_response_encode(m, out, n);
    return n;
}

static size_t put_reply(struct nl_conn *c, const struct nl_reply *r, uint8_t *out, size_t cap, struct scratch *sc)
{
    normfs_ServerResponse m = {0};
    normfs_SetupResponse setup = {0};
    normfs_PingRequest preq = {0};
    normfs_PingResponse ping = {0};
    normfs_WriteResponse write = {0};
    normfs_ReadResponse read = {0};
    switch (r->kind) {
    case SETUP:
        setup.version = r->id;
        setup.instance_id_bytes = (struct gremlin_bytes){c->store->instance_id, 32};
        setup.instance_id = (struct gremlin_bytes){(const uint8_t *)c->store->instance_hex, 64};
        setup.mesh_status = c->store->mesh_id ? normfs_MeshStatus_MS_ENABLED : normfs_MeshStatus_MS_DISABLED;
        if (c->store->mesh_id) setup.mesh_peer_id = (struct gremlin_bytes){c->store->mesh_id, 48};
        m.setup = &setup;
        break;
    case PING:
        preq.sequence = r->id;
        preq.client_timestamp_ns = r->a;
        ping.local_stamp_ns = c->clock->wall_ns();
        ping.monotonic_stamp_ns = c->clock->mono_ns();
        ping.request = &preq;
        m.ping = &ping;
        break;
    case WRITE:
        write.write_id = r->id;
        write.result = (normfs_WriteResponse_Result)r->error;
        for (uint32_t i = 0; i < r->count; i++) {
            nl_id_bytes(r->a + i, sc->out.raw[i]);
            sc->out.id[i] = (normfs_Id){.raw = {sc->out.raw[i], nl_id_size(r->a + i)}};
            sc->out.ptr[i] = &sc->out.id[i];
        }
        write.ids = sc->out.ptr;
        write.ids_count = r->count;
        m.write = &write;
        break;
    default:
        read.read_id = r->id;
        read.result = (normfs_ReadResponse_Result)r->error;
        m.read = &read;
    }
    return encode(&m, out, cap);
}

static size_t put_state(uint64_t read_id, normfs_ReadResponse_Result result, uint8_t *out, size_t cap)
{
    normfs_ReadResponse read = {.read_id = read_id, .result = result};
    normfs_ServerResponse m = {.read = &read};
    return encode(&m, out, cap);
}

#define HOLD_NS 300000000ull             // a read keeps the disk this long before the next one gets it

// The record goes straight to its place in the message: everything before it has a size known in advance.
enum entry { SENT, WAIT, GONE };
static size_t put_entry(struct nl_conn *c, int i, uint8_t *out, size_t cap, enum entry *what, uint64_t *avail)
{
    struct nl_read *r = &c->reads[i];
    int64_t len = nl_read_copy(c->store, r->queue, r->next, out, 0);
    bool disk = len < 0;
    *what = SENT;
    if (disk) {
        if ((c->seeking >= 0 && c->seeking != i) || (c->holding >= 0 && c->holding != i)) { *what = WAIT; return 0; }
        uint32_t size;
        enum nl_find f = nl_disk_find(c->store, r->queue, r->next, &size, avail);
        c->seeking = f == NL_GONE ? -1 : i;
        if (f != NL_FOUND) { *what = f == NL_GONE ? GONE : WAIT; return 0; }
        len = size;
    }
    uint8_t raw[8];
    nl_id_bytes(r->next, raw);
    normfs_Id id = {.raw = {raw, nl_id_size(r->next)}};
    static const uint8_t none[1];
    normfs_ReadResponse read = {.read_id = r->read_id, .result = normfs_ReadResponse_Result_RR_ENTRY, .id = &id,
                                .data = {none, (size_t)len}, .data_source = !disk ? normfs_ReadResponse_DataSource_DS_MEMORY :
                                               c->store->disk->from_store ? normfs_ReadResponse_DataSource_DS_DISK_STORE : normfs_ReadResponse_DataSource_DS_DISK_WAL};
    normfs_ServerResponse m = {.read = &read};
    size_t n = normfs_response_size(&m);
    if (n > cap) return n;
    // data (field 11) is followed only by data_source: two bytes. Copy the record there first, then encode around it.
    uint8_t *at = out + n - 2 - (size_t)len;
    if (disk) c->seeking = -1;
    enum nl_copy got = disk ? nl_disk_copy(c->store, r->queue, r->next, at, (uint32_t)len)
                            : nl_read_copy(c->store, r->queue, r->next, at, (size_t)len) == len ? NL_COPIED : NL_AGAIN;  // it left memory just now
    if (got != NL_COPIED) {
        *what = GONE;
        *avail = got == NL_AGAIN ? r->next : nl_add(r->next, 1);
        return 0;
    }
    if (disk && c->holding != i) { c->holding = i; c->held_ns = c->clock->mono_ns(); }
    read.data.data = at;
    normfs_response_encode(&m, out, n);
    return n;
}

size_t nl_conn_output(struct nl_conn *c, uint8_t *out, size_t cap, void *scratch)
{
    if (c->reply_count > 0) {
        size_t n = put_reply(c, &c->replies[c->reply_head], out, cap, scratch);
        if (n <= cap) {
            c->reply_head = (uint8_t)((c->reply_head + 1) % NL_PENDING);
            c->reply_count--;
        }
        return n;
    }
    while (c->top > 0 && !c->reads[c->top - 1].used) c->top--;
    if (c->seeking >= c->top || (c->seeking >= 0 && !c->reads[c->seeking].used)) c->seeking = -1;
    c->waiting = false;
    // To find a place on disk costs much more than to go on from it, above all in a packed file: there is one decoder, and it
    // begins at the start of the file. If the reads took turns after every record, they would only ever search.
    if (c->holding >= 0) {
        const struct nl_read *h = &c->reads[c->holding];
        uint64_t last;
        if (c->holding >= c->top || !h->used || h->fail || h->next > h->end || c->clock->mono_ns() - c->held_ns > HOLD_NS ||
            !nl_last_id(c->store, h->queue, &last) || h->next > last || nl_read_copy(c->store, h->queue, h->next, out, 0) >= 0) c->holding = -1;      // it needs no more from disk
    }
    for (int k = 0; k < c->top; k++) {
        int i = (c->turn + k) % c->top;
        struct nl_read *r = &c->reads[i];
        if (!r->used) continue;
        size_t n = 0;
        bool over = false;
        if (!r->started) {
            n = put_state(r->read_id, normfs_ReadResponse_Result_RR_START, out, cap);
            if (n <= cap) r->started = true;
        } else if (r->fail) {
            n = put_state(r->read_id, (normfs_ReadResponse_Result)r->fail, out, cap);
            over = true;
        } else if (r->next > r->end) {
            n = put_state(r->read_id, normfs_ReadResponse_Result_RR_END, out, cap);
            over = true;
        } else {
            uint64_t last;
            if (!nl_last_id(c->store, r->queue, &last) || r->next > last) continue;      // a follow that has caught up
            enum entry what;
            uint64_t avail = 0, first;
            n = put_entry(c, i, out, cap, &what, &avail);
            if (what == WAIT) { c->waiting = true; continue; }
            bool gone = what == GONE;
            if (gone && (r->follow || nl_disk_first(c->store, r->queue, &first))) {      // go on with the next one there is
                uint64_t to = nl_catch_up(r->next, r->step, avail);
                if (to != r->next) c->skipped++;
                r->next = to;
                k--;
                continue;
            }
            if (gone) {
                n = put_state(r->read_id, normfs_ReadResponse_Result_RR_NOT_FOUND, out, cap);
                over = true;
            } else if (n <= cap) {
                r->next = nl_add(r->next, r->step);
                if (r->next == NL_NEVER && !r->follow) r->end = 0;
            }
        }
        if (n <= cap) {
            if (over) r->used = false;
            c->turn = i + 1;
        }
        return n;
    }
    return 0;
}
