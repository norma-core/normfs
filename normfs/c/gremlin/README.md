`gremlin.h`, `normfs.pb.h`, `normfs_system.pb.h` and `normfs_connections.pb.h` come from
[gremlin.c](https://github.com/norma-core/gremlin.c), commit 882ff43. The
generated code normfs calls is proved here, with two exceptions; the `gremlin.h`
runtime under it is proved by gremlin.c's `verify-runtime`.

The first is the write side of `normfs_system.pb.h`. gremlin.c emits
write-side contracts only for a message whose message fields come from its own
file and that has no singular `bool`, which among the system messages leaves
`SentUncompressed`. `src/event_encode.c` therefore has no proof target, and
`tests/test_event.c` checks its bytes instead.

`src/event_decode.c` has none either, though the readers it calls carry
contracts: with ten optional parts in one function the provers do not settle
its postcondition in their time limit. The same test and
`normfs/src/proto/event_test.rs`, which decodes what prost wrote, check it.

With `SetupResponse.mesh_peer_id` and `mesh_status`, the generator rates `ServerResponse` at
weight 22 and cost 462. The defaults (21 and 420) silently omit its encoder
contracts. Build the generator from a temporary copy of the pinned commit
with those two limits raised. From the NormFS root, with `GREMLIN_C` pointing
to a gremlin.c checkout, regenerate both headers together so their logic
names stay apart.

```sh
tmp=$(mktemp -d)
git -C "$GREMLIN_C" archive 882ff43 | tar -x -C "$tmp"
sed -i.bak -e '/^#define WEIGHT_MAX/s/21$/22/' -e '/^#define COST_MAX/s/420$/462/' \
    "$tmp/gremlinc/src/emit_encode_spec.c"
cmake -S "$tmp" -B "$tmp/build"
cmake --build "$tmp/build" --target gremlinc-gen
"$tmp/build/gremlinc-gen/gremlinc-gen" -R normfs/proto -o normfs/c/gremlin \
    normfs.proto normfs_system.proto
"$tmp/build/gremlinc-gen/gremlinc-gen" -R normfs/proto -o normfs/c/gremlin \
    normfs_connections.proto
```

The `verify-connection` and `verify-connection-size` targets check the
connection reader, writer, encoded length and C entry points used by Rust. The schema keeps the path
and the optional probe measurement in this file so that the generated
encoder has contracts for both. The first three fields of `Event`
match `normfs.Stamp` in name, type and number. Declaring them directly
preserves the write-side contracts and lets a Station timestamp reader
decode a record without knowing the connection fields.

Two of the proofs over these headers run on a workstation, not in CI:
`verify-request-encode` and `verify-response-decode`.
After regenerating, run each from the repository root and rule on it by the
exit status, not the console summary:

```sh
make -f verify/Makefile verify-request-encode
make -f verify/Makefile verify-response-decode
```
