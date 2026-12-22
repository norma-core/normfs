#!/usr/bin/env python3
"""Log files on disk: the real NormFS opens folders of the lite one and the other way round. Also hard kills, damaged files, old files.
Usage in WSL: python3 test/disk.py [seed]"""
import glob, os, random, shutil, signal, socket, struct, subprocess, sys, tempfile, time
import pb
B = os.path.expanduser("~/normfs-lite-ref/"); REF = B + "normfs-0.7.10/target/release/normfs-server"; LITE = B + "lite_server"
seed = int(sys.argv[1]) if len(sys.argv) > 1 else 1
rnd = random.Random(seed); T = tempfile.mkdtemp(prefix="normfs-disk-"); checks = 0; procs = []; inst = None
port = 21000 + seed % 9 * 1000             # every seed has its own ports: they run at the same time

class Server:
    def __init__(s, d, real=False, page=65536, pages=2, size=100000, files=1000000):
        global port
        port += 1; s.port = port; s.d = d; s.log = f"{T}/log{port}"
        a = [REF, "--addr", f"127.0.0.1:{port}", "--data-dir", d] if real else [LITE, str(port), "0", inst, "", str(page), str(pages), d, str(size), str(files)]
        s.p = subprocess.Popen(a, stdout=subprocess.DEVNULL, stderr=open(s.log, "w")); procs.append(s.p)
        for _ in range(400):
            try: s.s = socket.create_connection(("127.0.0.1", port), 5); break
            except OSError: time.sleep(0.02)
        else: sys.exit("no server: " + open(s.log).read()[-2000:])
        s.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); s.s.settimeout(20); s.buf = b""; s.id = 0
    def send(s, m): s.s.sendall(struct.pack("<Q", len(m)) + m)
    def get(s):
        while True:
            if len(s.buf) >= 8:
                n = struct.unpack("<Q", s.buf[:8])[0]
                if len(s.buf) >= 8 + n: m, s.buf = s.buf[8:8 + n], s.buf[8 + n:]; return m
            d = s.s.recv(1 << 20)
            if not d: sys.exit("closed: " + open(s.log).read()[-3000:])
            s.buf += d
    def write(s, q, recs):
        """The ids the records got"""
        s.id += 1; s.send(pb.write(s.id, q, recs)); f = pb.fields(pb.fields(s.get())[0][1])
        assert dict(f).get(2, 0) == 0, f"write refused: {f[:3]}"
        return [int.from_bytes(dict(pb.fields(v))[1], "little") for a, v in f if a == 10 or a == 3]
    def read(s, q, start=0, limit=10 ** 9, step=1):
        """{id: record}, and the sources"""
        s.id += 1; s.send(pb.read(s.id, q, offset=start.to_bytes(8, "little"), limit=limit, step=step)); out, src = {}, set()
        while True:
            f = dict(pb.fields(pb.fields(s.get())[0][1])); r = f.get(2, 0)
            if r == 1 or 10 in f: out[int.from_bytes(dict(pb.fields(f[10]))[1], "little")] = f.get(11, b""); src.add(f.get(12, 0))
            elif r >= 2: s.end = r; return out, src
    def stop(s, how=signal.SIGTERM):
        s.s.close(); s.p.send_signal(how); r = s.p.wait(20); e = open(s.log).read()
        if "Sanitizer" in e or "runtime error" in e: sys.exit(e[:4000])
        return e

TAB = []
for i in range(256):
    for _ in range(8): i = i >> 1 ^ (0x82F63B78 if i & 1 else 0)
    TAB.append(i)
def crc(b):
    c = 0xFFFFFFFF
    for x in b: c = c >> 8 ^ TAB[(c ^ x) & 255]
    return c ^ 0xFFFFFFFF
def ok(c, what):
    global checks
    checks += 1
    if not c: print(f"FAIL seed {seed}: {what}\nfolder kept: {T}", flush=True); [p.kill() for p in procs if p.poll() is None]; os._exit(1)
def rec(): return rnd.randbytes(rnd.choice((0, 1, 5, 100, 127, 128, 1000, 9000, 40000)))
def batch(): return [rec() for _ in range(rnd.choice((1, 1, 2, 7)))]
def same(a, b, what):
    if a != b:
        k = sorted(set(a) ^ set(b))[:5]; w = [i for i in a if i in b and a[i] != b[i]][:5]
        ok(False, f"{what}: {len(a)} records expected, {len(b)} came; only on one side {k}, different {w}")
    ok(True, what)
def wal(d, q): return sorted(glob.glob(f"{d}/{q}/wal/**/*.wal", recursive=True), key=lambda p: (len(p), p))
def new(n): d = f"{T}/{n}"; os.mkdir(d); shutil.copy(T + "/key", d + "/.crypto_seed"); return d
def fill(s, q, all, n):
    for _ in range(n):
        b = batch(); ids = s.write(q, b); ok(ids == list(range(len(all), len(all) + len(b))), f"ids go on after {len(all)}: {ids[:3]}"); all.update(zip(ids, b))

try:
    os.mkdir(T + "/seed"); r = Server(T + "/seed", True); r.send(pb.setup(1)); inst = dict(pb.fields(pb.fields(r.get())[0][1]))[2].hex(); r.stop()
    shutil.copy(T + "/seed/.crypto_seed", T + "/key")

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
    d = new("f"); s = Server(d, size=50000, files=5); all = {}; fill(s, "/o", all, 150); f = wal(d, "o"); ok(len(f) <= 5, f"{len(f)} files"); got, _ = s.read("/o")
    low = min(got); ok(low > 0, "the beginning is gone"); same({i: all[i] for i in all if i >= low}, got, "what is left")
    s.stop(); s = Server(d, size=50000, files=5); got, _ = s.read("/o"); same({i: all[i] for i in all if i >= low}, got, "what is left after a start"); fill(s, "/o", all, 5); s.stop()
    r = Server(d, True); got, _ = r.read("/o"); low = min(got); same({i: all[i] for i in all if i >= low}, got, "the real one reads what is left"); r.stop()

    # 6. More than 4095 files: the folders get a level more
    d = new("g"); n = 4120
    for i in range(4090):                                    # the first ones are made here, by hand
        h = struct.pack("<Q", 1) + b"\x08\x04" + pb.vi(i); e = b"%d" % i; e = pb.vi(len(e)) + e; f = d + "/n/wal/%03x.wal" % (i + 1); os.makedirs(d + "/n/wal", exist_ok=True)
        open(f, "wb").write(h + struct.pack("<I", crc(h)) + e + struct.pack("<I", crc(e)))
    s = Server(d, size=16)
    for i in range(4090, n): ok(s.write("/n", [b"%d" % i]) == [i], f"file {i + 1}")
    ok(os.path.exists(d + "/n/wal/001/000.wal"), "the folder 001 begins with 000"); got, _ = s.read("/n", 4000, 100); same({i: b"%d" % i for i in range(4000, 4100)}, got, "many files"); s.stop(); nf = len(wal(d, "n")); ok(nf == n, f"{nf} files")
    s = Server(d, size=16); ok(s.write("/n", [b"z"]) == [n], "goes on after many files"); ok(len(s.read("/n", 0)[0]) == n + 1, "all of many"); s.stop()
    print(f"seed {seed}: {checks} checks passed, {nf} files in the last folder test"); shutil.rmtree(T)
finally:
    [p.kill() for p in procs if p.poll() is None]
