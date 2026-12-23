#!/usr/bin/env python3
"""Log files on disk: the real NormFS opens folders of the lite one and the other way round. Also hard kills, damaged files, old files.
Without store files: store.py has those.
Usage in WSL: python3 test/disk.py [seed]"""
from servers import *
os.environ["NO_PACK"] = "1"

try:
    setup()

    # 1. The lite one writes over several starts, the real one reads it all
    d = new("a"); recs = {"/x": {}, "/deep/er/q": {}}
    for start in range(4):
        s = Server(d)
        for q in recs: fill(s, q, recs[q], 40)
        for q in recs: got, src = s.read(q); same(recs[q], got, f"lite reads its own {q}, start {start}")
        ok(3 in src, "some came from disk")
        for _ in range(30):
            q = rnd.choice(list(recs)); a = rnd.randrange(len(recs[q])); n = rnd.randrange(1, 30); st = rnd.choice((1, 2, 5)); got, _ = s.read(q, a, n, st)
            same({i: recs[q][i] for i in range(a, a + n * st, st) if i < len(recs[q])}, got, f"piece {a} {n} {st}")
        e = s.stop(rnd.choice((signal.SIGTERM, signal.SIGTERM))); ok(" 0 lost, 0 errors" in e, "nothing lost: " + e)
    ok(len(wal(d, "x")) > 4, "more files than starts")
    shutil.copytree(d, T + "/a2"); r = Server(T + "/a2", True)
    for q in recs: got, _ = r.read(q); same(recs[q], got, f"the real one reads {q}")
    ids = r.write("/x", [b"next"]); ok(ids == [len(recs["/x"])], f"the real one goes on: {ids}"); r.stop()

    # 2. The real one writes and is killed, the lite one goes on, then the real one again
    d = new("b"); all = {}; r = Server(d, True); fill(r, "/y", all, 60); time.sleep(0.3); r.stop(signal.SIGKILL)
    s = Server(d); got, _ = s.read("/y"); same(all, got, "lite reads files of the real one"); fill(s, "/y", all, 30); s.stop()
    r = Server(d, True); got, _ = r.read("/y"); same(all, got, "the real one reads both"); r.stop()

    # 3. Killed while it writes: what is left is a beginning of what was sent, and ids go on
    d = new("c"); all = {}
    for k in range(8):
        s = Server(d)
        have, _ = s.read("/k"); same({i: all[i] for i in range(len(have))}, have, f"after kill {k}")
        all = dict(have); m = b""; n = len(all)
        for w in range(60):
            b = batch(); m += (lambda x: struct.pack("<Q", len(x)) + x)(pb.write(w, "/k", b))
            for x in b: all[n] = x; n += 1
        try: s.s.sendall(m[:rnd.randrange(len(m))])
        except OSError: pass
        time.sleep(rnd.random() * 0.03); s.stop(signal.SIGKILL)

    # 4. A damaged end: both must find the same last record
    d = new("e"); all = {}; s = Server(d, size=60000); fill(s, "/t", all, 30); s.stop()
    for k in range(12):
        x, y = f"{T}/e-lite", f"{T}/e-real"; shutil.copytree(d, x); f = wal(x, "t")[-1]; n = os.path.getsize(f)
        if k == 0: open(f, "w").close(); how = "empty last file"
        elif k == 1: os.truncate(f, 9); how = "half a header"
        elif k == 2: os.truncate(f, 15); how = "only a header"
        elif k < 8: c = rnd.randrange(16, n); os.truncate(f, c); how = f"cut at {c} of {n}"
        else:
            c = rnd.randrange(16, n); b = bytearray(open(f, "rb").read()); b[c] ^= 1 << rnd.randrange(8); open(f, "wb").write(b); how = f"changed at {c} of {n}"
        shutil.copytree(x, y); s, r = Server(x), Server(y, True); a, b = s.write("/t", [b"more"]), r.write("/t", [b"more"])
        ok(a == b, f"{how}: next id lite {a}, real {b}"); g, h = s.read("/t")[0], r.read("/t")[0]; same(h, g, how)
        s.stop(); s = Server(x); h, src = s.read("/t"); same(g, h, how + ", from disk only"); ok(src == {3}, f"sources {src}")
        for i in g: ok(g[i] == (all[i] if i != a[0] else b"more"), f"{how}: record {i}")
        s.stop(); r.stop(); shutil.rmtree(x); shutil.rmtree(y)

    # 5. Old files go away; reading starts with the oldest there is
    d = new("f"); s = Server(d, size=50000, files=5); all = {}; fill(s, "/o", all, 150); f = sum(map(os.path.getsize, wal(d, "o"))); ok(100000 < f <= 250000, f"{f} bytes"); got, _ = s.read("/o")
    low = min(got); ok(low > 0, "the beginning is gone"); same({i: all[i] for i in all if i >= low}, got, "what is left")
    s.stop(); s = Server(d, size=50000, files=5); got, _ = s.read("/o"); ok(low <= min(got) < low + 30, "the end of the writing may have pushed out one more file"); low = min(got); same({i: all[i] for i in all if i >= low}, got, "what is left after a start"); fill(s, "/o", all, 5); s.stop()
    r = Server(d, True); got, _ = r.read("/o"); low = min(got); same({i: all[i] for i in all if i >= low}, got, "the real one reads what is left"); r.stop()

    # 6. More than 4095 files: the folders get a level more
    d = new("g"); n = 4120
    for i in range(4090):                                    # the first ones are made here, by hand
        h = struct.pack("<Q", 1) + b"\x08\x04" + pb.vi(i); e = b"%d" % i; e = pb.vi(len(e)) + e; f = d + "/n/wal/%03x.wal" % (i + 1); os.makedirs(d + "/n/wal", exist_ok=True)
        open(f, "wb").write(h + struct.pack("<I", crc(h)) + e + struct.pack("<I", crc(e)))
    s = Server(d, size=16, env={"GATHER": "0"})          # a file for every record
    for i in range(4090, n): ok(s.write("/n", [b"%d" % i]) == [i], f"file {i + 1}")
    ok(os.path.exists(d + "/n/wal/001/000.wal"), "the folder 001 begins with 000"); got, _ = s.read("/n", 4000, 100); same({i: b"%d" % i for i in range(4000, 4100)}, got, "many files"); s.stop(); nf = len(wal(d, "n")); ok(nf == n, f"{nf} files")
    s = Server(d, size=16); ok(s.write("/n", [b"z"]) == [n], "goes on after many files"); ok(len(s.read("/n", 0)[0]) == n + 1, "all of many"); s.stop()
    passed(f", {nf} files in the last folder test")
finally:
    end()
