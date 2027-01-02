"""Both servers for the disk tests, and the usual questions to them."""
import glob, os, random, shutil, signal, socket, struct, subprocess, sys, tempfile, time
import pb
B = os.path.expanduser("~/normfs-lite-ref/"); REF = B + "normfs-0.7.10/target/release/normfs-server"; LITE = B + "lite_server"
seed = int(sys.argv[1]) if len(sys.argv) > 1 else 1
rnd = random.Random(seed); T = tempfile.mkdtemp(prefix="normfs-disk-"); checks = 0; procs = []; inst = None
port = 10000 + seed % 22 * 1000             # every seed has its own ports: they run at the same time

class Server:
    def __init__(s, d, real=False, page=65536, pages=2, size=100000, files=1000000000, args=(), env={}):
        global port
        while True:                          # a free one: other programs have ports too
            port += 1
            try: socket.create_server(("127.0.0.1", port)).close(); break
            except OSError: pass
        s.port = port; s.d = d; s.log = f"{T}/log{port}"
        a = [REF, "--addr", f"127.0.0.1:{port}", "--data-dir", d, *args] if real else [LITE, str(port), "0", inst, "", str(page), str(pages), d, str(size), str(files)]
        s.p = subprocess.Popen(a, stdout=subprocess.DEVNULL, stderr=open(s.log, "w"), env={**os.environ, **env}); procs.append(s.p)
        for _ in range(400):
            try: s.s = socket.create_connection(("127.0.0.1", port), 5); break
            except OSError: time.sleep(0.02)
        else: sys.exit("no server: " + open(s.log).read()[-2000:])
        time.sleep(0.01); s.p.poll() is None or sys.exit("somebody else has this port: " + open(s.log).read()[-300:])
        s.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); s.s.settimeout(20); s.buf = b""; s.id = 0
    def send(s, m): s.s.sendall(struct.pack("<Q", len(m)) + m)
    def get(s):
        while True:
            if len(s.buf) >= 8:
                n = struct.unpack("<Q", s.buf[:8])[0]
                if len(s.buf) >= 8 + n: m, s.buf = s.buf[8:8 + n], s.buf[8 + n:]; return m
            try: d = s.s.recv(1 << 20)
            except ConnectionResetError: d = b""
            if not d: sys.exit(f"closed, server {s.p.args[:12]}, ended {s.p.poll()}: " + open(s.log).read()[-3000:])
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
def stores(d, q): return sorted(glob.glob(f"{d}/{q}/store/**/*.store", recursive=True), key=lambda p: (len(p), p))
def new(n): d = f"{T}/{n}"; os.mkdir(d); shutil.copy(T + "/key", d + "/.crypto_seed"); return d
def fill(s, q, all, n):
    for _ in range(n):
        b = batch(); ids = s.write(q, b); ok(ids == list(range(len(all), len(all) + len(b))), f"ids go on after {len(all)}: {ids[:3]}"); all.update(zip(ids, b))

def setup():
    """One key for all folders of a test, made by the real NormFS"""
    global inst
    os.mkdir(T + "/seed"); r = Server(T + "/seed", True); r.send(pb.setup(1)); inst = dict(pb.fields(pb.fields(r.get())[0][1]))[2].hex(); r.stop()
    shutil.copy(T + "/seed/.crypto_seed", T + "/key"); return inst
def passed(more=""): print(f"seed {seed}: {checks} checks passed{more}"); shutil.rmtree(T)
def end(): [p.kill() for p in procs if p.poll() is None]
