#pragma once
// Entry-id arithmetic of the lite NormFS. Pure functions; ids stop at UINT64_MAX, which stands for "never".
#include <stddef.h>
#include <stdint.h>

#define NL_NEVER UINT64_MAX

/*@ assigns \nothing;
    ensures \result == 1 || \result == 2 || \result == 4 || \result == 8;
    ensures \result == 1 <==> v <= 0xFF;
    ensures \result <= 2 <==> v <= 0xFFFF;
    ensures \result <= 4 <==> v <= 0xFFFFFFFF;
*/
size_t nl_id_size(uint64_t v);

/*@ requires \valid(out + (0 .. 7));
    assigns out[0 .. 7];
    ensures out[0] == (v / 0x1) % 256;
    ensures out[1] == (v / 0x100) % 256;
    ensures out[2] == (v / 0x10000) % 256;
    ensures out[3] == (v / 0x1000000) % 256;
    ensures out[4] == (v / 0x100000000) % 256;
    ensures out[5] == (v / 0x10000000000) % 256;
    ensures out[6] == (v / 0x1000000000000) % 256;
    ensures out[7] == (v / 0x100000000000000) % 256;
*/
void nl_id_bytes(uint64_t v, uint8_t *out);

/*@ requires len == 0 || \valid_read(p + (0 .. len - 1));
    assigns \nothing;
    ensures len == 0 ==> \result == 0;
    ensures len == 1 ==> \result == p[0];
    ensures (\exists integer i; 8 <= i < len && p[i] != 0) ==> \result == NL_NEVER;
*/
uint64_t nl_id_read(const uint8_t *p, size_t len);

/*@ assigns \nothing;
    ensures a + b <= UINT64_MAX ==> \result == a + b;
    ensures a + b > UINT64_MAX ==> \result == NL_NEVER;
*/
uint64_t nl_add(uint64_t a, uint64_t b);

/*@ requires step >= 1 && limit >= 1;
    assigns \nothing;
    ensures start + (limit - 1) * step <= UINT64_MAX ==> \result == start + (limit - 1) * step;
    ensures start + (limit - 1) * step > UINT64_MAX ==> \result == NL_NEVER;
*/
uint64_t nl_read_end(uint64_t start, uint64_t limit, uint64_t step);

/*@ assigns \nothing;
    ensures offset > last ==> \result == 0;
    ensures offset <= last ==> \result == last - offset;
*/
uint64_t nl_tail_start(uint64_t last, uint64_t offset);

// The first id at or after min that a reader at cursor with this step would ask for.
/*@ requires step >= 1;
    assigns \nothing;
    ensures cursor >= min ==> \result == cursor;
    ensures cursor < min ==> \result >= min;
    ensures cursor < min && \result != NL_NEVER ==>
              \result - min < step && \exists integer k; k >= 1 && \result == cursor + k * step;
*/
uint64_t nl_catch_up(uint64_t cursor, uint64_t step, uint64_t min);
