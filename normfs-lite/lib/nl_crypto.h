#pragma once
// The keys and ciphers of a NormFS folder. Everything comes from 32 secret bytes, the file .crypto_seed in the folder.
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "mbedtls/aes.h"

#define NL_SIG 3309                      // an ML-DSA-65 signature

struct nl_shake { uint64_t a[25]; uint32_t at; };        // SHAKE256
void nl_shake_init(struct nl_shake *s);
void nl_shake_in(struct nl_shake *s, const void *data, size_t len);
void nl_shake_out(struct nl_shake *s, uint8_t *out, size_t len);         // once, at most 136 bytes

void nl_instance_id(const uint8_t seed[32], uint8_t id[32]);
void nl_file_key(const uint8_t seed[32], const char *queue, size_t queue_len, uint64_t file, uint8_t key[32], uint8_t nonce[12]);
void nl_sign_seed(const uint8_t seed[32], uint8_t out[32]);      // the ML-DSA-65 key is made from this

// AES-256-GCM in two halves: the cipher works from any place in the file, the tag only from the beginning to the end.
struct nl_cipher { mbedtls_aes_context aes; uint8_t nonce[12]; };
void nl_cipher_start(struct nl_cipher *c, const uint8_t key[32], const uint8_t nonce[12]);
void nl_cipher_do(struct nl_cipher *c, uint32_t at, uint8_t *data, uint32_t len);        // both ways, in place
struct nl_tag { uint64_t hi[16], lo[16], y[2]; uint8_t part[16]; uint32_t have; };
void nl_tag_start(struct nl_tag *t, struct nl_cipher *c);
void nl_tag_in(struct nl_tag *t, const uint8_t *data, uint32_t len);
void nl_tag_out(struct nl_tag *t, struct nl_cipher *c, uint32_t total, uint8_t out[16]);
