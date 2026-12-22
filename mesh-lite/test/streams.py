"""Real ncmesh <-> our endpoint: byte streams. streams.py <loss in %, both ways> [seed]
local program -> mesh-client (Rust) -> [this script loses, swaps and doubles packets] -> mesh_server (C) -> a small TCP server here."""
import hashlib, os, random, shutil, signal, socket, subprocess, sys, tempfile, threading, time
loss = float(sys.argv[1]) / 100; seed = int(sys.argv[2]) if len(sys.argv) > 2 else 1; rnd = random.Random(seed)
H = os.path.expanduser("~"); B = os.environ.get("B", H + "/mesh-lite-build"); C = os.environ.get("C", H + "/mesh-client/target/release/mesh-client")
P = 24000 + (seed * 20 + int(loss * 100) * 200) % 6000; d = tempfile.mkdtemp(prefix="mesh-str-"); os.mkdir(d + "/s"); os.mkdir(d + "/c"); checks = 0
def ok(c, what):
    global checks
    checks += 1
    if not c: print("FAIL", what, flush=True); stop(); os._exit(1)
def data(n, s): return random.Random(s).randbytes(n)
# the far end: first 8 bytes say how much we want back; the rest is checked by hash
def serve(c):
    def full(n):
        b = b""
        while len(b) < n:
            x = c.recv(n - len(b))
            if not x: raise OSError
            b += x
        return b
    try:
        want = int.from_bytes(full(8), "big"); h = hashlib.sha256()
        def reader():
            while x := c.recv(65536): h.update(x)
        t = threading.Thread(target=reader); t.start(); c.sendall(data(want, want)); t.join(); c.sendall(h.digest())
    except OSError: pass
    c.close()
def listen(port):
    l = socket.create_server(("127.0.0.1", port), backlog=50)
    def loop():
        while True: threading.Thread(target=serve, args=(l.accept()[0],), daemon=True).start()
    threading.Thread(target=loop, daemon=True).start()
listen(P + 1)
# the bad network
up = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); up.bind(("127.0.0.1", P + 3)); down = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); down.bind(("127.0.0.1", 0))
for s in (up, down): s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
client = [None]; cut = [False]; count = [0, 0]
def pump(a, b, to):
    held = None
    while True:
        try: x, frm = a.recvfrom(2000)
        except OSError: return
        if a is up: client[0] = frm
        dst = to(); count[0] += 1
        if cut[0] or dst is None or rnd.random() < loss: count[1] += 1; continue
        out = [x]
        if held: out.append(held); held = None
        elif loss and rnd.random() < 0.03: held = x; continue
        if loss and rnd.random() < 0.01: out.append(x)
        for y in out: b.sendto(y, dst)
threading.Thread(target=pump, args=(up, down, lambda: ("127.0.0.1", P)), daemon=True).start()
threading.Thread(target=pump, args=(down, up, lambda: client[0]), daemon=True).start()
procs = {}
def stop():
    for p in procs.values(): p.kill()
def start_server():
    procs["s"] = subprocess.Popen([B + "/mesh_server", str(P), str(P + 1), "0", d + "/s"], stdout=subprocess.DEVNULL, stderr=open(d + "/s.log", "a"))
    while not os.path.exists(d + "/s/invite"): time.sleep(0.05)
    time.sleep(0.3); t = open(d + "/s/invite").read(); open(d + "/invite", "w").write(t.split("?")[0] + f"?direct=127.0.0.1:{P + 3}")
def start_client():
    procs["c"] = subprocess.Popen([C, d + "/c", d + "/invite", f"{P + 2}:1", f"{P + 4}:2"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    lines = []
    for l in procs["c"].stdout:
        lines.append(l.strip())
        if l.startswith("ready"): break
    ok(lines and lines[-1] == "ready", lines); return lines[0]
def talk(send, want, port=None, timeout=60):
    s = socket.create_connection(("127.0.0.1", port or P + 2), 5); s.settimeout(timeout); x = data(send, send + 1); got = []
    def reader():
        try:
            while y := s.recv(65536): got.append(y)
        except OSError: pass
    t = threading.Thread(target=reader); t.start()
    try: s.sendall(want.to_bytes(8, "big") + x); s.shutdown(socket.SHUT_WR)
    except OSError: pass
    t.join(timeout); s.close(); return b"".join(got) == data(want, want) + hashlib.sha256(x).digest()
start_server(); print(start_client()); big = 6_000_000 if not loss else 700_000
for s, w in ((0, 0), (1, 1), (984, 983), (985, 16 * 984), (100, 63 * 984 + 1), (70000, 70000)): ok(talk(s, w), f"send {s} want {w}")
t = time.time(); ok(talk(10, big), "much to the client"); a = time.time() - t
t = time.time(); ok(talk(big, 10), "much to the server"); b = time.time() - t
print(f"to the client {big / a / 1e6:.1f} MB/s, to the server {big / b / 1e6:.1f} MB/s")
r = []; ts = [threading.Thread(target=lambda k: r.append(talk(20000 + k, 200000 + k)), args=(k,)) for k in range(5)]
[t.start() for t in ts]; [t.join() for t in ts]; ok(r == [True] * 5, f"five at once {r}")
n = 0; t = time.time()                                        # the protocol lets a peer open 32 at once and 20 a second: more are refused, politely
while n < 60 and talk(1, 1): n += 1
ok(n < 60 if time.time() - t < 1.0 else True, "the limit works"); ok(n >= 5, f"refused after {n}"); time.sleep(1); print(f"{n} streams in {time.time() - t - 1:.2f} s until refused")
for k in range(40): ok(talk(k, k * 7), f"short {k}"); time.sleep(0.055)
r = []; ts = [threading.Thread(target=lambda k: r.append(talk(1000 + k, 100000 + k)), args=(k,)) for k in range(12)]; time.sleep(1.5)
[t.start() for t in ts]; [t.join() for t in ts]; ok(r == [True] * 12, f"twelve at once, twice as many as there are places {r}")
ok(not talk(5, 5, P + 4, 10), "port 2 is off and must be refused")
# a reader that stops must not stop the others
slow = socket.create_connection(("127.0.0.1", P + 2)); slow.sendall((3_000_000).to_bytes(8, "big")); time.sleep(0.5); ok(talk(1000, 100000), "next to a reader that stopped"); slow.close()
cut[0] = True; time.sleep(1.5); cut[0] = False; ok(talk(1000, 100000), "after a short cut")
procs["c"].kill(); procs["c"].wait(); t = time.time(); start_client(); ok(talk(1000, 100000), "client started again"); print(f"client back after {time.time() - t:.1f} s")
procs["s"].send_signal(signal.SIGTERM); procs["s"].wait(); start_server(); t = time.time()
while not talk(100, 1000, timeout=4): ok(time.time() - t < 45, "server started again: no connection")
print(f"server back after {time.time() - t:.1f} s")
ok(procs["s"].poll() is None, "server alive"); procs["s"].send_signal(signal.SIGTERM); procs["s"].wait(); procs["c"].kill()
log = open(d + "/s.log").read(); ok("ERROR" not in log and "runtime error" not in log, log[:1500])
print(f"loss {loss:.0%} seed {seed}: {checks} checks passed, {count[0]} packets, {count[1]} lost"); shutil.rmtree(d); sys.stdout.flush(); os._exit(0)
