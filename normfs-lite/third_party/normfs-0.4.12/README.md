C sources of NormFS 0.4.12 (MIT, https://github.com/norma-core/normfs), copied from the crates.io packages normfs, normfs-wal,
normfs-types and uintn. Two lines differ, each marked by `sizeof(void *) != 8 ||`: the struct-size checks at the top of
`request.c` and `response.c` compare with the Rust side, so they are skipped on a 32-bit chip.
Their crc32c.c is left out: it needs a CPU instruction the ESP32-S3 lacks. `lib/crc32c_soft.c` replaces it.
