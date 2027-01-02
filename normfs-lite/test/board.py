"""Checks the records on a running board's card: board.py <ip[:port]> [check <file> [all] | save <file>]
Reads old pictures while the camera is live, checks every one, and measures how long a random old record takes.
save/check: writes known records and remembers them; after a restart, check finds them again."""
import json, random, socket, struct, sys, threading, time
import pb
ip, port = (sys.argv[1].split(":") + [8888])[:2]; sys.stdout.reconfigure(line_buffering=True)
class C:
    def __init__(s): s.s = socket.create_connection((ip, int(port)), 5); s.s.settimeout(30); s.b = b""; s.n = 0; threading.Thread(target=s.alive, daemon=True).start()
    def alive(s):                                            # NormFS closes a client that is silent for 10 s
        while True:
            time.sleep(3)
            try: s.s.sendall(bytes(8))
            except OSError: return
    def send(s, m): s.s.sendall(struct.pack("<Q", len(m)) + m)
    def get(s):
        while len(s.b) < 8 or len(s.b) < 8 + struct.unpack("<Q", s.b[:8])[0]:
            d = s.s.recv(1 << 18)
            if not d: raise SystemExit("connection closed")
            s.b += d
        n = struct.unpack("<Q", s.b[:8])[0]; m, s.b = s.b[8:8 + n], s.b[8 + n:]; return m
    def one(s):
        f = dict(pb.fields(pb.fields(s.get())[0][1])); return f.get(2, 0), int.from_bytes(dict(pb.fields(f[10]))[1], "little") if 10 in f else None, f.get(11, b""), f.get(12, 0)
    def read(s, q, off=0, limit=1, tail=False, step=1):
        s.n += 1; s.send(pb.read(s.n, q, offset=off.to_bytes(8, "little"), limit=limit, tail=tail, step=step)); out = []
        while True:
            r, i, d, src = s.one()
            if i is not None: out.append((i, d, src))
            elif r >= 2: return out
    def write(s, q, recs):
        s.n += 1; s.send(pb.write(s.n, q, recs)); return [int.from_bytes(dict(pb.fields(v))[1], "little") for a, v in pb.fields(pb.fields(s.get())[0][1]) if a == 10]
c = C(); st = dict(pb.fields(c.read("inference-states", tail=True)[0][1]))
qs = {}
for a, v in pb.fields(c.read("inference-states", tail=True)[0][1]):
    if a == 10: e = dict(pb.fields(v)); qs[e[1].decode()] = int.from_bytes(e[2], "little")
def oldest_of(q):                                            # the first ones may be deleted already
    k = C(); k.n += 1; k.send(pb.read(k.n, q, offset=b"\0", limit=10 ** 9))
    while True:
        r, i, _, _ = k.one()
        if i is not None or r >= 2: k.s.close(); return i
for q, last in qs.items(): print(q[66:], "last id", last, ", oldest", oldest_of(q))
video = next(q for q in qs if "usbvideo" in q); last = qs[video]; oldest = oldest_of(video)
if len(sys.argv) > 3 and sys.argv[2] == "save":
    recs = [random.randbytes(random.choice((0, 5, 300, 9000, 30000))) for _ in range(12)]; ids = [c.write("test/board", [r])[0] for r in recs]
    json.dump({"ids": ids, "recs": [r.hex() for r in recs], "last": last, "oldest": oldest}, open(sys.argv[3], "w")); print("saved ids", ids[0], "-", ids[-1]); time.sleep(1.5); sys.exit()
if len(sys.argv) > 3:
    j = json.load(open(sys.argv[3])); got = {i: d for i, d, _ in c.read("test/board", j["ids"][0], len(j["ids"]))}
    ok = got == {i: bytes.fromhex(r) for i, r in zip(j["ids"], j["recs"])}; print("known records after the restart:", "all there" if ok else "WRONG", "; pictures go on after", j["last"], "->", last, "; oldest", oldest, "was", j["oldest"]); assert ok and last > j["last"]
sq = next(q for q in qs if "system" in q); s0 = c.read(sq, 0, 1)[0][0]; t = time.time(); iq = sq.rsplit("/", 2)[0] + "/inference-states"; top = c.read(iq, tail=True)[0][0]; states = [i for i, _, _ in c.read(iq, 0 if "all" in sys.argv else max(0, top - 30000), 10 ** 9)]
miss = [i for i, k in zip(states, states[1:]) if k != i + 1]; print(f"{len(states)} state records in order in {time.time() - t:.0f} s, ids missing after: {miss or 'none'}")
live = [0, 0, None]; stop = False
def follow():
    k = C(); k.send(pb.read(1, video, tail=True)); k.one()
    while not stop:
        _, i, d, _ = k.one()
        if live[2] is not None and i != live[2] + 1: live[1] += 1
        live[2] = i; live[0] += 1
threading.Thread(target=follow, daemon=True).start(); time.sleep(1); t0 = time.time(); n0 = live[0]
def picture(d): j = dict(pb.fields(dict(pb.fields(d))[10]))[12]; return j[:2] == b"\xff\xd8" and b"\xff\xd9" in j[-32:]
bad = 0; took = []; src = {}
for _ in range(30):
    i = random.randrange(oldest, last - 200); t = time.time(); r = c.read(video, i, 1); took.append(time.time() - t); bad += not (r and r[0][0] == i and picture(r[0][1])); src[r[0][2] if r else None] = src.get(r[0][2] if r else None, 0) + 1
a = max(oldest, last - 900); t = time.time(); r = c.read(video, a, 200); dt = time.time() - t; bad += [i for i, _, _ in r] != list(range(a, a + 200)) or not all(picture(d) for _, d, _ in r)
took.sort(); T = time.time() - t0
print(f"30 random old pictures: middle {took[15] * 1000:.0f} ms, slowest {took[-1] * 1000:.0f} ms, sources {src}; 200 in a row: {sum(len(d) for _, d, _ in r) / dt / 1024:.0f} kB/s, {200 / dt:.0f} pictures/s; wrong {bad}")
print(f"live at the same time: {(live[0] - n0) / T:.1f} pictures/s, {live[1]} gaps"); stop = True
