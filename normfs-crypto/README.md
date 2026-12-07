# Signing migration

The post-quantum migration covers station registration and every asymmetric
signature written by NormFS, including persisted store files. This change is the
primitive and store-format layers; the station-protocol rollout is still pending.
Existing stored files are not rewritten: legacy signatures remain readable, while
all new store files use ML-DSA-65.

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

## Store authentication V1

New files start with a 6,634-byte authentication block: little-endian u64
version (1), little-endian u64 signing-key type (2, ML-DSA-65), then 3,309-byte
header and content signatures. Both signatures bind the queue, file ID and
header; the content signature also binds the stored body. The signing input is
`normfs.store.authentication.v1\0`, the little-endian u64 key type, one part
byte (0 for header, 1 for content), then queue UTF-8 bytes, `file_id.value_to_bytes()`,
header bytes and, for part 1, body bytes. Each variable field has a little-endian
u64 byte-length prefix. The FIPS context is empty.

V0's 152-byte authentication block remains an explicit legacy read path. No
existing file is converted, re-encrypted or re-signed. Queue/file identities and
encryption derivation remain unchanged. Landed-file events carry the signature
type and authentication version alongside the raw content signature. Historical
events lack these new fields; their zero type means unspecified.

The larger envelope adds 6,482 bytes per file and increases header range reads.
Signing/verification currently builds a contiguous signed input, including a
copy of the body for the content signature; this is temporary memory proportional
to the stored file size. ML-DSA signatures are randomized, so separately sealing
the same content does not produce identical authentication bytes.

## Compatibility work still required

- The NormFS instance ID hashes the legacy Ed25519 public key and remains the
  storage namespace and encryption input. The cloud relay derives its own station
  ID from the typed ML-DSA public key. It uses that ID in relay URLs while NormFS
  continues to resolve queues with the existing instance ID.
- The inspected WAL paths use CRC/AEAD rather than Ed25519 signatures. Symmetric
  encryption and S3 HMAC request signing are outside this asymmetric migration.
- Station/cloud contracts still need typed keys, the new proof format and Go
  verification before enrollment can use this layer.

## Evidence

The store-format change passed the workspace suite (746 tests). After removing
the unused conversion helper and adding range-read substitution coverage, the
affected library suites passed again (128 NormFS + 68 store tests). The C pack
layout report passes `verify/check-proved.sh`: 135 records, including 39 smoke
checks, all passing (96 non-smoke obligations).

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
