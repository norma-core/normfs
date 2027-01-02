"""Who gets in, and what stays: more peers than places, wrong invites, lost storage, junk. peers.py [seed]"""
import base64, os, random, re, shutil, signal, socket, subprocess, sys, tempfile, threading, time
seed = int(sys.argv[1]) if len(sys.argv) > 1 else 1; rnd = random.Random(seed); H = os.path.expanduser("~")
B = os.environ.get("B", H + "/mesh-lite-build"); C = os.environ.get("C", H + "/mesh-client/target/release/mesh-client")
P = 12000 + seed * 50; d = tempfile.mkdtemp(prefix="mesh-peers-"); os.mkdir(d + "/s"); checks = 0; server = None; clients = []
def ok(c, what):
    global checks
    checks += 1
    if not c:
        print("FAIL", what); print(open(d + "/s.log").read()[-1500:]); [p.kill() for p in clients + [server]]; os._exit(1)
def echo():
    l = socket.create_server(("127.0.0.1", P + 1), backlog=50)
    def one(c):
        try:
            while x := c.recv(65536): c.sendall(x)
        except OSError: pass
        c.close()
    while True: threading.Thread(target=one, args=(l.accept()[0],), daemon=True).start()
threading.Thread(target=echo, daemon=True).start()
def start():
    global server
    server = subprocess.Popen([B + "/mesh_server", str(P), str(P + 1), "0", d + "/s"], stdout=subprocess.DEVNULL, stderr=open(d + "/s.log", "a"))
    for _ in range(100):
        if os.path.exists(d + "/s/invite") and open(d + "/s/invite").read().endswith("\n"): break
        time.sleep(0.05)
    time.sleep(0.3)
def restart(kill=False): server.send_signal(signal.SIGKILL if kill else signal.SIGTERM); server.wait(); start()
def client(k, wait=22, invite=None):
    os.makedirs(f"{d}/c{k}", exist_ok=True)
    p = subprocess.Popen([C, f"{d}/c{k}", invite or d + "/s/invite", f"{P + 10 + k}:1"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True); clients.append(p)
    t = threading.Timer(wait, p.kill); t.start(); out = []
    for l in p.stdout:
        out.append(l)
        if l.startswith("ready"): break
    t.cancel(); p.side = "calling" if "calling" in "".join(out) else "called"
    return p if out and out[-1].startswith("ready") else None
def talk(k):
    try:
        s = socket.create_connection(("127.0.0.1", P + 10 + k), 3); s.settimeout(8); x = rnd.randbytes(5000); s.sendall(x); b = b""
        while len(b) < len(x):
            y = s.recv(9000)
            if not y: break
            b += y
        s.close(); return b == x
    except OSError: return False
def soon(k, sec):
    t = time.time()
    while time.time() - t < sec:
        if talk(k): return True
        time.sleep(0.3)
    return False
def end(p): p.kill(); p.wait()
def stage(s): print(f"{time.time() - T0:5.1f} s {s}", flush=True)
T0 = time.time(); start()
c = [client(k) for k in range(4)]; ok(all(c), "four peers"); ok(all(talk(k) for k in range(4)), "four talk"); stage("four at once, " + " ".join(p.side for p in c))
ok(client(9, 6) is None, "a fifth while four are connected must wait"); ok(all(talk(k) for k in range(4)), "the four are not disturbed"); stage("fifth refused")
# junk while they talk
u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); inv = base64.urlsafe_b64decode(open(d + "/s/invite").read()[9:].split("?")[0] + "==")
for i in range(6000):
    n = rnd.choice((1, 8, 9, 10, 13, 20, 191, 700, 1200, 1209, 1210, 1400)); x = bytearray(rnd.randbytes(n))
    if i % 2: x[0] = 0x41 | (x[0] & 0x38)
    if i % 4 == 3 and n > 14: x[9] = rnd.choice((1, 3, 5, 0x0a, 0x12, 0x1a, 0x22, 0x2a, 0x32, 0x3a, 0x42, 8, 16)); x[10] = rnd.choice((x[10], n - 11 & 127)); x[11] = rnd.choice((x[11], 0xff))
    u.sendto(x, ("127.0.0.1", P))
    if i % 100 == 0: time.sleep(0.002)
ok(all(talk(k) for k in range(4)), "talk after junk"); ok(server.poll() is None, "alive after junk"); stage("6000 junk packets")
# a wrong invite: right shape, other secret
bad = bytearray(inv); bad[-1] ^= 1; open(d + "/bad", "w").write("ncmesh://" + base64.urlsafe_b64encode(bad).decode().rstrip("=") + f"?direct=127.0.0.1:{P}")
end(c[0]); time.sleep(11); ok(client(8, 5, d + "/bad") is None, "a wrong invite must not get in"); stage("wrong invite refused")
c[0] = client(9); ok(c[0] and talk(9), "a new peer takes the place of the one that left"); stage("new peer in the free place")
ok(all(talk(k) for k in (1, 2, 3)), "the others stay")
end(c[1]); time.sleep(11); c[1] = client(0); ok(c[1] and talk(0), "the first one, forgotten, pairs again"); stage("forgotten peer is back")
# our side is killed hard, then again and at once
for i in range(3): restart(True); time.sleep(rnd.random())
restart(True); live = (9, 0, 2, 3); ok(all([soon(k, 30) for k in live]), "all four back after hard kills"); stage("four back after 4 hard kills")
# our side loses its saved peers, but not its identity
server.kill(); server.wait(); [os.remove(f"{d}/s/{f}") for f in os.listdir(d + "/s") if re.fullmatch(r"slot[0-4]", f)]; start(); stage("storage lost")
for i, k in enumerate(live): end(c[i]); c[i] = client(k); ok(c[i] and talk(k), f"peer {k} pairs again after our storage was lost")
stage("four back after lost storage"); restart(); ok(all([soon(k, 30) for k in live]), "and after a restart")
[end(p) for p in clients]; server.send_signal(signal.SIGTERM); server.wait(); log = open(d + "/s.log").read(); ok("ERROR" not in log and "runtime error" not in log, log[:1500])
stage(f"seed {seed}: {checks} checks passed"); shutil.rmtree(d); os._exit(0)
