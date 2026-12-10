`gremlin.h`, `normfs.pb.h` and `normfs_system.pb.h` come from
[gremlin.c](https://github.com/norma-core/gremlin.c), commit 882ff43. The
generated code normfs calls is proved here, with one exception; the `gremlin.h`
runtime under it is proved by gremlin.c's `verify-runtime`.

The exception is the write side of `normfs_system.pb.h`. gremlin.c emits
write-side contracts only for a message whose message fields come from its own
file and that has no singular `bool`, which among the system messages leaves
`SentUncompressed`. `src/event_encode.c` therefore has no proof target, and
`tests/test_event.c` checks its bytes instead.

Regenerate after a change to either `.proto`, both in one run so their logic
names stay apart:

```sh
gremlinc-gen -R normfs/proto -o normfs/c/gremlin normfs.proto normfs_system.proto
```
