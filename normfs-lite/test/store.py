#!/usr/bin/env python3
"""Store files: packed by the lite NormFS, checked with the code of the real one (signatures, keys, contents), opened by the real server and back.
Also hard kills, damaged files, little memory. Usage in WSL: python3 test/store.py [seed]"""
from servers import *
import threading
CHECK = os.path.expanduser("~/store-checker/target/release/store-checker"); inst = ""
def full(q): return q.strip("/") if q[0] == "/" else f"{inst}/{q}"        # its folder
def number(p): return int("".join(p.split("/store/" if "/store/" in p else "/wal/")[1].split(".")[0].split("/")), 16)
def packed(s, d, q, n, t=15):
    """Waits until there are n store files"""
    end = time.time() + t
    while len(stores(d, q)) < n and time.time() < end: time.sleep(0.05); s.send(b"")       # an empty frame: still here
    return stores(d, q)
def verify(d, name, all, least=1):
    """The real NormFS code: both signatures, decryption, contents"""
    files = stores(d, full(name)); ok(len(files) >= least, f"{len(files)} store files of {name}")
    for f in files:
        r = subprocess.run([CHECK, "check", d, name, str(number(f)), f, T + "/out"], capture_output=True, text=True); ok(r.returncode == 0, f"{f}: {r.stderr[-600:]}")
        a, n, how = r.stdout.split(" ", 2); a, n = int(a), int(n); ok(how == "Zstd Aes\n", how); b = open(T + "/out", "rb").read(); at = 8; k = 0
        def vi():
            nonlocal at
            v = s = 0
            while True:
                c = b[at]; at += 1; v |= (c & 127) << s; s += 7
                if c < 128: return v
        at = head(b)
        while at < len(b) and k < n: z = vi(); ok(b[at:at + z] == all[a + k], f"{f}: record {a + k}"); at += z + 4; k += 1
        ok(k == n, f"{f}: {k} of {n} records")
def head(b):
    for n in range(9, 30):
        if struct.unpack("<I", b[n:n + 4])[0] == crc(b[:n]): return n + 4
    ok(False, "no log header inside")
def text(): return b"".join(rnd.choice((b"position ", b"speed ", b"0x00 ", b"servo ")) for _ in range(rnd.choice((0, 3, 40, 900))))
def put(s, q, all, n):
    for _ in range(n):
        b = [rnd.choice((rec, text))() for _ in range(rnd.choice((1, 3, 9)))]; ids = s.write(q, b); ok(ids == list(range(len(all), len(all) + len(b))), f"ids after {len(all)}: {ids[:2]}"); all.update(zip(ids, b))
def pieces(s, q, all, n):
    for _ in range(n):
        a = rnd.randrange(len(all)); m = rnd.randrange(1, 30); st = rnd.choice((1, 2, 5)); got, _ = s.read(q, a, m, st)
        same({i: all[i] for i in range(a, a + m * st, st) if i in all}, got, f"piece {a} {m} {st}")
only = sys.argv[2] if len(sys.argv) > 2 else "1234567"
more = ""
try:
    inst = setup(); S = {"env": {"SMALL": "1"}}

    if "1" in only:                                      # they open each other's folders, again and again
        d = new("a"); all = {"/x": {}, "deep/er/q": {}}
        for turn in range(4):
            s = Server(d, **(S if turn < 1 else {}))
            for q in all: got, src = s.read(q); same(all[q], got, f"lite reads {q}, turn {turn}")
            for q in all: put(s, q, all[q], 60)
            for q in all: pieces(s, q, all[q], 10)
            s.stop(); s = Server(d)
            for q in all: s.read(q, 0, 1); n = len(wal(d, full(q))) + len(stores(d, full(q))); packed(s, d, full(q), n - 1)
            for q in all: got, src = s.read(q); same(all[q], got, f"lite reads its own {q}, turn {turn}"); ok(2 in src, f"some from store files: {src}")
            e = s.stop(); ok(" 0 lost, 0 errors" in e, e[-300:])
            for q in all: ok(len(wal(d, full(q))) <= 1, f"log files left: {wal(d, full(q))}"); verify(d, q, all[q])
            r = Server(d, True, args=("--persist", rnd.choice(("store", "wal-store")), "--mem-page-size", "65536"))
            for q in all: got, _ = r.read(q); same(all[q], got, f"the real one reads {q}, turn {turn}"); put(r, q, all[q], 40)
            time.sleep(0.3); r.stop()

    if "2" in only:                                      # killed at any moment: what was read once is never lost, nothing is there twice
        d = new("b"); all = {}
        for k in range(14):
            s = Server(d, size=40000); have, _ = s.read("/k"); same({i: all[i] for i in range(len(have))}, have, f"after kill {k}"); ok(len(have) >= len(all) - 400, "most is there")
            all = dict(have); put(s, "/k", all, rnd.choice((5, 40))); time.sleep(rnd.random() * 0.15); s.stop(signal.SIGKILL)
        s = Server(d, size=40000); all, _ = s.read("/k"); packed(s, d, full("/k"), len(wal(d, full("/k"))) + len(stores(d, full("/k"))) - 1); s.stop(); verify(d, "/k", all, 3)
        r = Server(d, True); got, _ = r.read("/k"); same(all, got, "the real one after the kills"); r.stop()

        # the power went between publishing and deleting; and a store file that is only half there
        f = stores(d, full("/k")); raw = subprocess.run([CHECK, "check", d, "/k", str(number(f[1])), f[1], T + "/w"], capture_output=True); ok(raw.returncode == 0, "unpack")
        for p in (f[1], f[2]):
            subprocess.run([CHECK, "check", d, "/k", str(number(p)), p, T + "/w"], check=True, capture_output=True); shutil.copy(T + "/w", p.replace("/store/", "/wal/").replace(".store", ".wal"))
        os.truncate(f[2], rnd.choice((0, 5, 6640, 6660, os.path.getsize(f[2]) - 1, os.path.getsize(f[2]) // 2))); s = Server(d, size=40000); s.read("/k"); end_ = time.time() + 10
        while wal(d, full("/k")) and time.time() < end_: time.sleep(0.05); s.send(b"")
        ok(not wal(d, full("/k")), "tidied up"); got, _ = s.read("/k"); same(all, got, "after tidying"); s.stop(); verify(d, "/k", all, 3)

    if "3" in only:                                      # changed or cut store files: never a wrong record, never a crash, the rest is there
        d = new("c"); all = {}; s = Server(d, size=60000); put(s, "/t", all, 80); s.stop(); s = Server(d, size=60000); s.read("/t", 0, 1); packed(s, d, full("/t"), len(wal(d, full("/t"))) + len(stores(d, full("/t"))) - 1); s.stop()
        for k in range(16):
            x = f"{T}/c{k}"; shutil.copytree(d, x); f = rnd.choice(stores(x, full("/t"))); b = bytearray(open(f, "rb").read()); c = rnd.choice((0, 9, 6634, 6642, 6643, rnd.randrange(6634, len(b)), rnd.randrange(len(b))))
            if k % 4 == 3: b = b[:c]
            else: b[c] ^= 1 << rnd.randrange(8)
            open(f, "wb").write(b); s = Server(x); got, _ = s.read("/t"); bad = [i for i in got if got[i] != all.get(i)]; ok(not bad, f"wrong records {bad[:4]}, {f} changed at {c}")
            i = subprocess.run([CHECK, "check", d, "/t", str(number(f)), f.replace(x, d), T + "/w"], capture_output=True, text=True).stdout.split(); i = range(int(i[0]), int(i[0]) + int(i[1]))
            ok(all.keys() - got.keys() <= set(i), f"other files lost records too: {f} at {c}"); s.stop(); shutil.rmtree(x)

    if "4" in only:                                      # old files go away, packed or not
        d = new("f"); s = Server(d, size=50000, files=5); all = {}
        for _ in range(4): put(s, "/o", all, 50); time.sleep(0.1)
        f = sum(map(os.path.getsize, wal(d, full("/o")) + stores(d, full("/o")))); ok(100000 < f <= 250000, f"{f} bytes"); got, _ = s.read("/o"); low = min(got); ok(low > 0, "the beginning is gone")
        same({i: all[i] for i in all if i >= low}, got, "what is left"); s.stop(); r = Server(d, True); got, _ = r.read("/o"); same({i: all[i] for i in all if i >= min(got)}, got, "the real one"); r.stop()

    if "5" in only:                                      # many readers at once, in many files, with the least memory, while it packs
        d = new("g"); all = {}; s = Server(d, size=300000, **S); put(s, "/m", all, 150); know = dict(all); fails = []
        def reader(n):
            rr = random.Random(seed * 100 + n); c = Server.__new__(Server); c.log = s.log; c.s = socket.create_connection(("127.0.0.1", s.port)); c.s.settimeout(40); c.buf = b""; c.id = 0
            for _ in range(12):
                m = rr.choice((1, 5, 60)); st = rr.choice((1, 7)); a = rr.randrange(max(1, len(know) - m * st)); got, _ = c.read("/m", a, m, st)
                if got != {i: know[i] for i in range(a, a + m * st, st) if i in know}: fails.append((n, a, m, st, len(got)))
        t = [threading.Thread(target=reader, args=(n,)) for n in range(6)]; [x.start() for x in t]; put(s, "/m", all, 40); [x.join(60) for x in t]
        ok(not any(x.is_alive() for x in t), "a reader hangs"); ok(not fails, f"readers {fails[:3]}"); got, _ = s.read("/m"); same(all, got, "all"); e = s.stop(); ok(" 0 errors" in e, e[-300:])

        # a reader that comes back just while a file is packed: the packer gives way, but not for ever
        d = new("g2"); all = {}; s = Server(d, size=1500000, page=262144, pages=4, env={"SMALL": "1"}); w = [rnd.randbytes(60000) + bytes(60000) for _ in range(8)]; n = 0; stop = False
        for _ in range(16): ids = s.write("/r", w); all.update(zip(ids, w))
        packed(s, d, full("/r"), 5); fails = []
        def visitor(k):
            c = Server.__new__(Server); c.p = s.p; c.log = s.log; c.s = socket.create_connection(("127.0.0.1", s.port)); c.s.settimeout(40); c.buf = b""; c.id = 0; rr = random.Random(k)
            while not stop:
                a = rr.randrange(60); got, _ = c.read("/r", a, 2)
                if got != {i: know[i] for i in (a, a + 1)}: fails.append(a)
                if k: time.sleep(0.3 + rr.random() * 0.1)
        know = dict(all); t = [threading.Thread(target=visitor, args=(1,))]; [x.start() for x in t]; end_ = time.time() + 9
        while time.time() < end_: ids = s.write("/r", w); all.update(zip(ids, w)); time.sleep(0.02)
        before = len(stores(d, full("/r"))); t.append(threading.Thread(target=visitor, args=(0,))); t[-1].start(); end_ = time.time() + 6     # and one that never pauses
        while time.time() < end_: ids = s.write("/r", w); all.update(zip(ids, w)); time.sleep(0.05)
        after = len(stores(d, full("/r"))); stop = True; [x.join(20) for x in t]; ok(not fails and not any(x.is_alive() for x in t), f"visitors {fails[:4]}"); ok(after > before, f"nothing packed beside a reader: {before} {after}")
        got, _ = s.read("/r"); same(all, got, "all"); e = s.stop(); up = int(e.split(" given up")[0].split()[-1]); ok(up > 0 and " 0 errors" in e, e[-300:]); more = f", {up} times given way"

    if "6" in only:                                      # more than 4095 store files; files made by the real one with a page as a file
        d = new("h"); n = 4110
        s = Server(d, size=16, env={"FAST": "1", "GATHER": "0"}); [ok(s.write("/n", [b"%d" % (i * 50 + j) for j in range(50)])[0] == i * 50, "id") for i in range(n)]
        packed(s, d, full("/n"), n - 1, 40); f = stores(d, full("/n")); ok(len(f) >= n - 1, f"{len(f)} store files"); ok(os.path.exists(f"{d}/{full('/n')}/store/001/000.store"), "001/000")
        got, _ = s.read("/n", 4090 * 50, 1000); same({i: b"%d" % i for i in range(4090 * 50, 4110 * 50)}, got, "many files"); s.stop(); s = Server(d, size=16); ok(s.write("/n", [b"z"]) == [n * 50], "goes on"); s.stop()
        d = new("i"); all = {}; r = Server(d, True, args=("--persist", "store", "--mem-page-size", "1MiB")); put(r, "/p", all, 250); r.stop(); s = Server(d); got, src = s.read("/p"); all = {i: all[i] for i in range(len(got))}
        ok(len(got) > 100 and src == {2}, f"{len(got)} {src}"); same(all, got, "store mode"); pieces(s, "/p", all, 20); s.stop()
    if "7" in only:                                      # one client reads a part of one packed queue and keeps asking for single records of three others, as the station viewer does
        d = new("j"); s = Server(d, size=200000); qs = ["/a", "/b", "/c", "/e"]; w = [b"%06d " % i + rnd.randbytes(60) * 3 for i in range(4000)]
        for q in qs:
            for i in range(0, 4000, 100): s.write(q, w[i:i + 100])
        for q in qs: packed(s, d, full(q), len(wal(d, full(q))) + len(stores(d, full(q))) - 1)
        s.stop(); s = Server(d, size=200000); s.send(pb.read(1, "/a", offset=(500).to_bytes(8, "little"), limit=300, step=1)); t = time.time(); got = {}; asked = {}; n = 0; waits = []
        def single(q):
            global n
            n += 1; asked[n + 10] = q, time.time(); s.send(pb.read(n + 10, q, offset=(700 + n).to_bytes(8, "little"), limit=1, step=1))
        for q in qs[1:]: single(q)
        while time.time() - t < 20:
            f = dict(pb.fields(pb.fields(s.get())[0][1])); i = f[1]
            if i == 1 and 10 in f: got[int.from_bytes(dict(pb.fields(f[10]))[1], "little")] = f.get(11, b"")
            elif f.get(2, 0) >= 2:
                if i == 1: break
                q, a = asked.pop(i); waits.append(time.time() - a); single(q)
        took = time.time() - t; more = f", 300 records beside {len(waits)} single reads in {took:.2f} s, longest single {max(waits, default=0):.2f} s"
        ok(took < 4, f"too slow{more}: {len(got)}"); same({i: w[i] for i in range(500, 800)}, got, "the part"); s.stop()
    passed(more)
finally:
    end()
