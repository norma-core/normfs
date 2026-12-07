# ML-DSA interoperability fixtures

The public key and signature were produced independently by Cloudflare CIRCL
v1.6.5 (`sign/mldsa/mldsa65`), using Go 1.26 and the following construction:

- Public test root: 32 bytes, each `0x07`; never an application credential.
- ML-DSA seed: HKDF-SHA256 with empty salt and info
  `normfs.signing.mldsa65.v1`, output length 32 bytes.
- `NewKeyFromSeed` with that seed; raw `PublicKey.Bytes()` encoding.
- Message: `norm-cloud.station.register.v2\x00interop-evaluation`.
- Pure ML-DSA-65, empty FIPS context, `SignTo` with randomized signing.

The test checks independent seed derivation and Go-to-Rust verification, not
protobuf serialization. Both directions were also exercised locally against
AWS-LC-RS 1.19.0 / AWS-LC-SYS 0.47.0. No private key file is included.
