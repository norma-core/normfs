`gremlin.h`, `normfs.pb.h` and `normfs_system.pb.h` come from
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

Regenerate after a change to either `.proto`, both in one run so their logic
names stay apart:

```sh
gremlinc-gen -R normfs/proto -o normfs/c/gremlin normfs.proto normfs_system.proto
```

Two of the proofs over these headers run on a workstation, not in CI:
`verify-request-encode` and `verify-response-decode`.
After regenerating, run each from the repository root and rule on it by the
exit status, not the console summary:

```sh
make -f verify/Makefile verify-request-encode
make -f verify/Makefile verify-response-decode
```
