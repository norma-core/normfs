#pragma once
// Copies finished store files to an S3 bucket, under the names and in the order of the real NormFS: <prefix><instance id>/<queue>/001.store.
// The files are signed and encrypted already. Only queues whose rule says `archive` have store files. Nothing is read back from the bucket.
// This part knows no sockets: the caller brings the HTTP client.
#include "nl_disk.h"

struct nl_s3_config {
    char endpoint[100];                  // https://host or http://host:port
    char region[32], bucket[64], prefix[64];
    char access[132], secret[132];       // SECRET
};
struct nl_s3_body { bool (*read)(void *arg, uint32_t off, uint8_t *to, uint32_t n); void *arg; };       // false: the file is gone, give the request up
struct nl_s3_port {
    // One request, with the header "Host: <host>". Returns the HTTP status, 0: no connection, -1: given up because body.read said false.
    // *size is what the answer's Content-Length says.
    int (*request)(void *arg, const char *method, const char *url, const char *host, uint32_t len, struct nl_s3_body body, uint64_t *size);
    void *arg;
    uint64_t (*wall_s)(void);            // seconds since 1970: a signature holds for 1 hour around it
};
struct nl_s3 {
    struct nl_s3_config cfg;
    struct nl_s3_port port;
    char place[17];                      // which bucket the remembered positions belong to
    bool checked;                        // the bucket took a small test file
    bool look;                           // an upload failed: it may have arrived all the same
    uint32_t files, already, errors, wait_ms;
    uint64_t bytes, saved_ms;
    bool unsaved;
    char problem[120];                   // "": all is well
    char url[900], key[NL_NAME_MAX + 100];
};

const char *nl_s3_wrong(const struct nl_s3_config *c);  // NULL, or what is wrong with it, in words
// A signed address (AWS Signature Version 4, valid for an hour). False: too long.
bool nl_s3_url(const struct nl_s3_config *c, const char *method, const char *key, uint64_t unix_s, char *out, size_t cap);
void nl_s3_init(struct nl_s3 *u, const struct nl_s3_config *c, const struct nl_s3_port *p, struct nl_store *s);
// Does one file and blocks that long. Returns after how many ms to call again. One task only.
uint32_t nl_s3_step(struct nl_s3 *u, struct nl_store *s);
