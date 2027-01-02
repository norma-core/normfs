#pragma once
// WebSocket pieces without any input or output: the handshake answer and the frame header.
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

void nl_ws_accept(const char *key, size_t key_len, char out[29]);        // key_len up to 64

struct nl_ws_head { bool fin; uint8_t opcode; uint8_t mask[4]; uint64_t len; size_t size; };
// 1: header read. 0: more bytes needed. -1: not allowed from a client.
int nl_ws_head_read(const uint8_t *p, size_t n, struct nl_ws_head *h);
size_t nl_ws_head_write(uint8_t *out, uint8_t opcode, uint64_t len);     // up to 10 bytes; returns the size
