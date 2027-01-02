#!/usr/bin/env python3
"""Sends the same requests to the real NormFS 0.7.10 and to the lite one and compares every answer byte by byte.
Usage in WSL: python3 test/compare.py [seed] [random operations]. Starts both servers on fresh data, stops them at the end."""
import os, random, select, shutil, socket, struct, subprocess, sys, tempfile, time
import pb
REF = os.path.expanduser("~/normfs-lite-ref/normfs-0.7.10/target/release/normfs-server")
LITE = os.environ.get("LITE") or os.path.expanduser("~/normfs-lite-ref/lite_server")
seed = int(sys.argv[1]) if len(sys.argv) > 1 else 1
rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 400
rnd = random.Random(seed)
DISK = "memory" not in sys.argv[4:]          # default: the lite one keeps 2 pages in memory and the rest in files

class Client:
    disk = lite_disk = 0
    def __init__(s, port):
        s.port = port
        s.s = socket.create_connection(("127.0.0.1", port), 3); s.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.buf = b""; s.log = {}; s.open = True; s.n = 0
    def send(s, m):
        try: s.s.sendall(struct.pack("<Q", len(m)) + m)
        except OSError: s.open = False
    def pump(s, wait):
        if not s.open: return False
        if not select.select([s.s], [], [], wait)[0]: return False
        try: d = s.s.recv(1 << 20)
        except OSError: d = b""
        if not d: s.open = False; return False
        s.buf += d
        while len(s.buf) >= 8:
            n = struct.unpack("<Q", s.buf[:8])[0]
            if len(s.buf) < 8 + n: break
            m, s.buf = s.buf[8:8 + n], s.buf[8 + n:]
            if n:
                k = pb.key(m); s.n += 1
                # The real one also has files. A record it took from there says source 3 (disk) instead of 4 (memory): count it, compare the rest.
                if k[0] == "read" and m[-2:] == b"\x60\x03" and dict(pb.fields(pb.fields(m)[0][1])).get(12) == 3: m = m[:-1] + b"\4"; Client.disk += s.port == PA; Client.lite_disk += s.port == PB
                if k[0] == "setup": m = no_peer(m)
                s.log.setdefault(k, []).append(b"ping" if k[0] == "ping" else m)
        return True

def no_peer(m):
    """The real one also tells its 48-byte mesh id; the lite one has none yet. Everything else must be equal."""
    f = pb.fields(pb.fields(m)[0][1]); assert all(len(v) == 48 for a, v in f if a == 4)
    return pb.ln(1, b"".join(pb.num(a, v) if isinstance(v, int) else pb.ln(a, v) for a, v in f if a != 4))

class Pair:
    """One client on each server"""
    names = {}
    def __init__(s): s.a, s.b = Client(PA), Client(PB)
    def send(s, m): s.a.send(m); s.b.send(m)
    def settle(s, k, name, done=False):
        """Waits until both logs for k are equal and, with done, finished; then looks for extra messages."""
        end = time.time() + 3
        while time.time() < end:
            s.a.pump(0.001); s.b.pump(0.001)
            x, y = s.a.log.get(k, []), s.b.log.get(k, [])
            if x == y and x and (not done or finished(x[-1])): return True
            if s.a.open != s.b.open and not s.a.pump(0.05) and not s.b.pump(0.05): break
        fail(name, k, s); return False
    def quiet(s, name):
        t = time.time()
        while time.time() - t < 0.06:
            if s.a.pump(0.002) or s.b.pump(0.002): t = time.time()
        for k in set(s.a.log) | set(s.b.log):
            if s.a.log.get(k) != s.b.log.get(k): fail(f"{name} (at the end, {k[0]} {s.names.get(k[1], k[1])})", k, s)
        if s.a.open != s.b.open: bad.append(name); print("FAIL", name, "connection: real", s.a.open, "lite", s.b.open)
    def close(s): s.a.s.close(); s.b.s.close()
def finished(m): return m == b"ping" or pb.key(m)[0] != "read" or dict(pb.fields(pb.fields(m)[0][1])).get(2, 0) >= 2
bad, good = [], 0
def fail(name, k, p):
    if name in bad: return
    bad.append(name); x, y = p.a.log.get(k, []), p.b.log.get(k, [])
    i = next((i for i in range(min(len(x), len(y))) if x[i] != y[i]), min(len(x), len(y)))
    f = lambda l: pb.show(l[i]) if i < len(l) and l[i] != b"ping" else "nothing" if i >= len(l) else "ping"
    print(f"FAIL {name} {k}: real {len(x)} messages, lite {len(y)}; first difference at {i}\n   real: {f(x)}\n   lite: {f(y)}")
def idb(v): return v.to_bytes(1 if v < 256 else 2 if v < 65536 else 4 if v < 1 << 32 else 8, "little")
rid = 100
def one(p, name, m, kind, i, done=True):
    global good
    p.names[i] = name; p.send(m); good += p.settle((kind, i), name, done)
def rd(p, name, q, done=True, **a):
    global rid
    rid += 1; one(p, name, pb.read(rid, q, **a), "read", rid, done); return rid
def wr(p, name, q, packets):
    global rid
    rid += 1; one(p, name, pb.write(rid, q, packets), "write", rid)

def fixed():
    p = Pair()
    one(p, "setup v1", pb.setup(1), "setup", 1); one(p, "setup v7", pb.setup(7), "setup", 7); one(p, "ping", pb.ping(5, 99), "ping", 0)
    for name, off in (("no offset", None), ("empty id", b""), ("id 0", b"\0"), ("id 5", b"\5")):
        for tail in (False, True):
            for lim in (1, 10): rd(p, f"missing queue {name} tail={tail} limit={lim}", f"none/{name}{tail}{lim}".replace(" ", "_"), offset=off, tail=tail, limit=lim)
    wr(p, "write nothing", "e", []); wr(p, "write nothing, bad name", "../x", []); wr(p, "empty name", "", [b"x"])
    for q in ("wal", "a/wal", "a/../b", ".", "/", "a//b/", "/abs", "tmp", "/tmp/x", "a/store", "Closed", ".hid", "a/.hid", "a\\b", "a:b", "x.", "ſtore", "é/ü", "system", "normfs-system", "a/tmp", "STORE1"):
        wr(p, f"write name {q!r}", q, [b"n"]); rd(p, f"read name {q!r}", q, limit=3)
    rd(p, "same queue, other spelling", "a/b", limit=5)
    wr(p, "first record", "q", [b"zero"]); wr(p, "empty record", "q", [b""]); wr(p, "batch", "q", [b"two", b"three", b"", b"five"])
    for lim in (1, 2, 5, 6, 7, 1000):
        for st in (0, 1, 2, 5, 6, 100):
            for off in (0, 1, 4, 5, 6, 300): rd(p, f"absolute {off} limit {lim} step {st}", "q", offset=idb(off), limit=lim, step=st)
            for off in (0, 1, 5, 6, 300): rd(p, f"tail {off} limit {lim} step {st}", "q", offset=idb(off), tail=True, limit=lim, step=st)
    rd(p, "tail without id", "q", tail=True, limit=1); rd(p, "zstd asked", "q", limit=6, enc=(0, 1))
    for raw in (b"\1\0\0", b"\1\0\0\0\0", b"\0" * 16, b"\1" * 16, b"\2" + b"\0" * 20, b"\xff" * 8, b"\3\0"): rd(p, f"id bytes {raw.hex()}", "q", offset=raw, limit=2)
    big = bytes(range(256)) * 1024
    for n in (1023, 1024, 65535, 200000, 262144 - 13, 262144 - 12, 262144 - 11, 262144 - 4, 262144): wr(p, f"record of {n}", "big", [big[:n]])
    wr(p, "batch with one too big", "big", [b"a", big + big, b"b"]); rd(p, "big back", "big", limit=20)
    wr(p, "ids get two bytes", "w", [bytes([i & 255]) for i in range(300)]); rd(p, "over 255", "w", offset=idb(250), limit=12)
    rd(p, "tail over 255", "w", offset=idb(40), tail=True, limit=100, step=7)
    m = pb.setup(3) + pb.ping(1) + pb.write(9001, "multi", [b"m"]); p.send(m); p.settle(("write", 9001), "three in one")
    p.quiet("fixed"); p.close()

def follows():
    p = Pair(); live = []
    wr(p, "f seed", "f", [b"%d" % i for i in range(10)])
    for off, tail, st in ((None, False, 0), (0, False, 3), (4, False, 1), (9, False, 2), (10, False, 1), (15, False, 1), (12, False, 4), (0, True, 1), (0, True, 3), (1, True, 1), (3, True, 2), (50, True, 1)):
        live.append(rd(p, f"follow {off} tail={tail} step {st}", "f", done=False, offset=None if off is None else idb(off), tail=tail, step=st))
    for off, st in ((7, 1), (7, 3), (0, 2)): rd(p, f"follow an empty queue from {off} step {st}", "f-new", done=False, offset=idb(off), step=st)
    live.append(rd(p, "follow a missing queue", "f-new", done=False)); live.append(rd(p, "follow a missing queue from the tail", "f-new", done=False, tail=True))
    p.quiet("follows opened")
    for k in range(6):
        wr(p, "f more", "f", [b"r%d-%d" % (k, i) for i in range(k + 1)]); wr(p, "f-new more", "f-new", [b"n%d" % k])
    p.quiet("follows"); p.close()
    p = Pair(); rd(p, "follow from tail 3, missing queue", "f-new2", done=False, tail=True, offset=b"\3")
    p.quiet("follow tail 3 missing opened"); wr(p, "f-new2 write", "f-new2", [b"a", b"b"]); p.quiet("follow from tail 3, missing queue, then a write"); p.close()

def broken():
    for name, m in (("garbage", b"\xff\xff\xff"), ("cut", b"\x52\x7f\x08"), ("unknown field", pb.num(99, 5)), ("two reads", pb.read(1, "q", limit=1) + pb.read(2, "q", limit=1)),
                    ("wrong wire type", b"\x50\x01"), ("group", b"\x53\x54")):
        p = Pair(); p.send(m); p.send(pb.ping(3)); p.quiet("broken request: " + name); p.close()
    p = Pair(); p.send(b""); p.send(b""); one(p, "empty frames", pb.ping(1), "ping", 0); p.close()

def randomly():
    p, qs, size = Pair(), ["r%d" % i for i in range(5)], {}
    side = [Pair() for _ in range(3)]
    for k in range(rounds):
        q = rnd.choice(qs); c = rnd.choice([p] + side); r = rnd.random()
        if r < 0.45:
            n = rnd.choice((1, 1, 1, 2, 5, 40)); wr(c, "random write", q, [rnd.randbytes(rnd.choice((0, 1, 20, 127, 128, 900, 5000))) for _ in range(n)]); size[q] = size.get(q, 0) + n
        else:
            last = size.get(q, 0); off = rnd.choice((None, 0, 1, last, last + 1, max(last - 1, 0), rnd.randrange(last + 5)))
            fol = r > 0.93
            rd(c, f"random read #{k}", q, done=not fol, offset=None if off is None else idb(off), tail=rnd.random() < 0.5 and size.get(q, 0) > 0,
               limit=0 if fol else rnd.choice((1, 2, 10, 100)), step=rnd.choice((0, 1, 1, 2, 3, 17)))
        if bad: break
    for c in [p] + side: c.quiet("random"); c.close()

tmp = tempfile.mkdtemp(prefix="normfs-cmp-"); os.mkdir(tmp + ".d"); base = 30000 + (os.getpid() * 4) % 2700; PA, PB = base, base + 1; procs = []
def up(port):
    for _ in range(200):
        try: socket.create_connection(("127.0.0.1", port), 1).close(); return
        except OSError: time.sleep(0.05)
    sys.exit(f"port {port} does not open")
try:
    procs.append(subprocess.Popen([REF, "--addr", f"127.0.0.1:{PA}", "--data-dir", tmp], stderr=open(tmp + ".log", "w"))); up(PA)
    c = Client(PA); c.send(pb.setup(1))
    while not c.log: c.pump(0.1)
    inst = dict(pb.fields(pb.fields(c.log[("setup", 1)][0])[0][1]))[2].hex()
    procs.append(subprocess.Popen([LITE, str(PB), "0", inst, "", "262144", *(["2", tmp + ".d"] if DISK else ["16"])], stdout=subprocess.DEVNULL, stderr=open(tmp + ".lite", "w"))); up(PB)
    t = time.time(); parts = sys.argv[3].split(",") if len(sys.argv) > 3 else ["fixed", "follows", "broken", "randomly"]
    for part in parts: globals()[part]()
    if procs[1].poll() is not None: bad.append("lite died"); print("LITE DIED\n" + open(tmp + ".lite").read()[:3000])
    print(f"seed {seed}: {good} requests answered the same, {len(bad)} failed, {Client.disk} records came from disk on the real side, {Client.lite_disk} on the lite side, {time.time() - t:.0f} s")
finally:
    for x in procs: x.terminate(); x.wait()
    shutil.rmtree(tmp, ignore_errors=True); shutil.rmtree(tmp + ".d", ignore_errors=True); [os.path.exists(tmp + e) and os.remove(tmp + e) for e in (".log", ".lite")]
sys.exit(1 if bad else 0)
