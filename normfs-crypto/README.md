# Signing migration

The post-quantum migration covers station registration and every asymmetric
signature written by NormFS, including persisted store files. This change is the
primitive layer; the file-format and station-protocol rollout is still pending.

## Typed signing

`CryptoContext::public_signing_key`, `sign_typed` and `verify_typed` use
ML-DSA-65 from AWS-LC-RS 1.19.0 / AWS-LC-SYS 0.47.0. The root seed derives a
separate 32-byte signing seed through HKDF-SHA256 with info
`normfs.signing.mldsa65.v1`. The temporary derived seed is wiped. The root seed
has a hand-written destructor; opaque private keys are released by the libraries
that own them. The reviewed AWS-LC allocation path wipes memory in `OPENSSL_free`.
No application allocator hooks are installed.

Keys and signatures carry an explicit type. ML-DSA public keys and signatures
must be exactly 1,952 and 3,309 bytes respectively. Unknown types, mismatched
types and wrong lengths fail closed. The typed verifier accepts ML-DSA-65 only;
existing Ed25519 verification remains an explicit legacy path.

The operation builds its domain-separated message before signing. This uses pure
ML-DSA with an empty FIPS context, not a bespoke prehash construction. Store and
station callers must bind the algorithm/version and operation-specific identity
in their signed input when they adopt this API.

## Compatibility work still required

- The current instance ID hashes the legacy Ed25519 public key. Queue paths and
  encryption derivation depend on that identity. Decide and implement a versioned
  identity transition before changing it; a different key must not silently
  orphan existing queues or make data undecryptable.
- Store authentication V0 has a fixed 152-byte layout. Introduce a versioned
  authentication envelope and retain explicit old-format readers. Update all
  writers, range-read bounds, landed-file metadata and event consumers.
- The C store pack layout reserves that authentication size. Its changed bounds
  must pass the Frama-C proof and smoke-test checks before delivery.
- Provide an explicit, restart-safe path to verify and re-sign existing store
  data. A new signer alone does not migrate archived signatures.
- The inspected WAL paths use CRC/AEAD rather than Ed25519 signatures. Symmetric
  encryption and S3 HMAC request signing are outside this asymmetric migration.
- Station/cloud contracts still need typed keys, the new proof format and Go
  verification before enrollment can use this layer.

## Evidence

Tests cover reopening, wrong keys, altered payloads/signatures, downgrade attempts,
invalid lengths, and independent CIRCL seed derivation/signature verification.
See [test fixtures](testdata/README.md) for the public inputs and provenance.

A local release-mode trial on an AMD Ryzen AI 9 HX 370 used 100 small-message
operations: AWS-LC signing averaged 103–107 microseconds, AWS-LC verification
28 microseconds, and CIRCL verification 17 microseconds. Both cross-language
directions passed. These are exploratory host measurements, not target-device
benchmarks or latency guarantees.

References:

- [NIST FIPS 204](https://csrc.nist.gov/pubs/fips/204/final).
- [AWS-LC-RS key API](https://docs.rs/aws-lc-rs/1.19.0/aws_lc_rs/signature/struct.PqdsaKeyPair.html).
- [AWS-LC-RS platforms](https://aws.github.io/aws-lc-rs/platform_support.html).
- [CIRCL ML-DSA-65](https://pkg.go.dev/github.com/cloudflare/circl/sign/mldsa/mldsa65).

NIST lists potential errata dated 2026-07-31; the linked workbook returned HTTP
403 during this review. Its contents have not been independently checked here.
No FIPS certification claim is made for this application build.
