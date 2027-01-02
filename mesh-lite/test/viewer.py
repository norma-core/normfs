"""A browser that comes through the cloud: both played by the real ncmesh (client/src/bin/cloud-viewer.rs), through our test relay, against pc/mesh_server.c
and the PC NormFS server. Eight stations at the same time, about 40 s. viewer.py"""
import os, re, signal, socket, struct, subprocess, sys, tempfile, threading, time
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)) + "/../../normfs-lite/test"]; import pb
H = os.path.expanduser("~"); B = os.environ.get("B", H + "/mesh-lite-build"); C = os.environ.get("CV", H + "/mesh-client/target/release/cloud-viewer"); L = os.environ.get("LITE_SERVER", H + "/normfs-lite-ref/lite_server")
k = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); k.connect(("10.255.255.255", 1)); ME = k.getsockname()[0]; bad = []; lock = threading.Lock(); checks = 0
class Station:
    def __init__(s, n, name):
        s.name, s.P, s.d, s.procs = name, 15000 + os.getpid() % 40 * 200 + n * 20, tempfile.mkdtemp(prefix="mesh-viewer-"), {}
        os.makedirs(s.d + "/s"); w = s.d + "/www"; os.makedirs(w + "/mesh/assets"); s.big = os.urandom(3000000)
        for f, b in (("index.html", b"<own>"), ("mesh/index.html", b"<mesh>"), ("mesh/assets/a.js", s.big), ("secret.txt", b"no")): open(f"{w}/{f}", "wb").write(b)
        P = s.P; s.R = f"{ME}:{P + 2}"; s.id = subprocess.run([C, s.d + "/c", "id"], capture_output=True, text=True, timeout=20).stdout.strip(); assert len(s.id) == 96
        s.run("r", [B + "/mesh_relay", str(P + 2)], {"DELAY": "70"} if name == "slow" else {}); s.run("l", [L, str(P + 3), str(P + 4), "ab" * 32, w, "262144", "4"], {"FILES": str(P + 5), "LOCAL_IS_MESH": "1"}); who = "11" * 48 if name == "other peer" else s.id
        s.run("s", [B + "/mesh_server", str(P), str(P + 3), str(P + 4), s.d + "/s", s.R], {"VIEWER": who, "VIEWER_PORT": str(P + 6), "VIEWER_FILES": str(P + 5), **({"SLOW": "450"} if name == "slow" else {})}); assert s.said("s", "ready", 30), "no station"
        open(s.d + "/invite", "w").write(open(s.d + "/s/invite").read().split("?")[0] + "?relay=" + s.R); time.sleep(0.5)
    def ok(s, c, what, more=""):
        global checks
        with lock:
            checks += 1; print("ok  " if c else "FAIL", f"{s.name}: {what}", more, flush=True)
            if not c: bad.append(what); [print("---", n, open(f"{s.d}/{n}.log").read()[-900:]) for n in s.procs if n in "sc"]
    def run(s, n, a, env={}): s.procs[n] = subprocess.Popen(a, stdin=subprocess.DEVNULL, stdout=open(f"{s.d}/{n}.log", "a"), stderr=subprocess.STDOUT, env={**os.environ, **env})
    def go(s, what): s.run("c", [C, s.d + "/c", s.d + "/invite", s.R, what, f"{s.P + 11}:1", f"{s.P + 12}:2"])
    def log(s, n): return open(f"{s.d}/{n}.log").read()
    def said(s, n, what, sec):
        t = time.time()
        while time.time() - t < sec:
            if re.search(what, s.log(n)): return True
            time.sleep(0.05)
        return False
    def end(s):
        for n in ("c", "s", "l", "r"):
            if n in s.procs and s.procs[n].poll() is None: s.procs[n].send_signal(signal.SIGTERM)
        for p in s.procs.values(): p.wait(10)
        s.ok(not re.search("Sanitizer|runtime error", s.log("s") + s.log("l")), "no memory error")
def http(port, path, head=""):
    c = socket.create_connection(("127.0.0.1", port), 5); c.settimeout(20); c.sendall(f"GET {path} HTTP/1.1\r\nHost: x\r\n{head}\r\n".encode()); d = b""
    while x := c.recv(65536): d += x
    h, b = d.split(b"\r\n\r\n", 1); return int(h.split()[1]), b
class Queue:
    def __init__(s, port): s.s = socket.create_connection(("127.0.0.1", port), 5); s.s.settimeout(15); s.b = b""
    def ask(s, m):
        s.s.sendall(struct.pack("<Q", len(m)) + m)
        while len(s.b) < 8 or len(s.b) < 8 + struct.unpack("<Q", s.b[:8])[0]:
            x = s.s.recv(65536)
            if not x: raise EOFError
            s.b += x
        n = struct.unpack("<Q", s.b[:8])[0]; m, s.b = s.b[8:8 + n], s.b[8 + n:]; return m
def stay(s):
    s.go("stay"); s.ok(s.said("c", "ready", 40), "the browser comes in", s.log("c").replace("\n", "; ")); t = s.log("c"); f, q = s.P + 12, s.P + 11
    s.ok("plain true, not the station's own true" in t, "a temporary address without places"); s.ok("port 3 for the browser: false" in t and "port 9 for the browser: false" in t, "it may use ports 1 and 2 only")
    s.ok(http(f, "/")[1] == b"<mesh>", "the page made for the cloud"); s.ok(http(f, "/secret.txt")[0] == 404 and http(f, "/api/cloud-setup")[0] == 404, "no other files")
    s.ok(http(f, "/api", "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n")[0] == 404, "no WebSocket on port 2")
    got = []; t = [threading.Thread(target=lambda: got.append(http(f, "/assets/a.js")[1] == s.big)) for _ in range(8)]; b = time.time(); [x.start() for x in t]; c = Queue(q)
    a = pb.key(c.ask(pb.write(5, "x", [b"from outside"]))); s.ok(a == ("write", 5), "a command goes in beside 8 downloads", a); [x.join(40) for x in t]; s.ok(got == [True] * 8, "8 files of 3 MB at a time, with 4 places", f"{time.time() - b:.1f} s")
    quiet = Queue(q); quiet.ask(pb.ping(1)); time.sleep(12); s.ok(pb.key(quiet.ask(pb.ping(2)))[0] == "ping", "a stream that was silent for 12 s is still open"); s.ok(pb.key(Queue(q).ask(pb.write(6, "x", [b"later"]))) == ("write", 6) and "ended" not in s.log("s"), "renewed: still in after more than 10 s")
    s.procs["s"].send_signal(signal.SIGUSR1); s.ok(s.said("s", "access ended.*link with the cloud changed", 3) and s.said("c", "the station ended it", 5), "a change of the link with the cloud ends it")
    time.sleep(1); s.go("stay"); time.sleep(1); s.ok(s.said("s", r"(?s)ended.*\n(.*\n)*", 1), "first one is over"); n = s.log("c").count("ready"); t = time.time()
    while s.log("c").count("ready") < 2 and time.time() - t < 30: time.sleep(0.1)
    s.ok(s.log("c").count("ready") == 2, "and the next browser comes in"); s.procs["c"].send_signal(signal.SIGKILL); s.ok(s.said("s", "(?s)ended.*ended after", 25), "the cloud vanishes: over", s.log("s").strip().split("\n")[-1])
def one(what, *want):
    def f(s): s.go(what); s.procs["c"].wait(70); t = s.log("c"); [s.ok(re.search(w, t), w, t.strip().split("\n")[-1]) for w in want]; s.ok(s.said("s", "access ended", 12), "it ends", s.log("s").strip().split("\n")[-1])
    return f
def slow(s):                                                 # the browser asks again every 0.6 s, and that must not start our side of the handshake anew
    t = []; order = set()
    for _ in range(7): s.go("once"); s.procs["c"].wait(75); x = s.log("c"); order.add(re.findall("calls first: (.*)", x)[-1]); m = re.findall(r"browser is connected after (\d+)", x); t.append(int(m[-1]) if len(m) == len(t) + 1 else 99999)
    s.ok(max(t) < 3500 and len(order) == 2, "a slow station is reached in 3.5 s, whoever starts", f"{t} ms, {order}")
def nobody(s): s.go("stay"); s.procs["c"].wait(60); s.ok("address after" not in s.log("c") and "access" not in s.log("s"), "a peer that is not the cloud gets nothing", s.log("c").strip().split("\n")[-1])
def local(s):                                                # requests as bytes, straight to the port
    def ask(b, wait=3):
        c = socket.create_connection(("127.0.0.1", s.P + 6), 5); c.settimeout(wait)
        for x in b: c.sendall(x); time.sleep(0.02)
        try: d = c.recv(4)
        except ConnectionResetError: d = b""
        except TimeoutError: d = None
        c.close(); return d
    fr = lambda m: struct.pack("<I", len(m)) + m; I = b"\7" * 48; ID = b"\x0a\x30" + I
    for w, b in (("zero id", fr(b"\x0a\x30" + bytes(48))), ("short id", fr(b"\x0a\x2f" + I[1:])), ("no id", fr(b"")), ("too long", b"\xff" * 4), ("129 bytes", fr(bytes(129))), ("cut field", fr(b"\x0a\x31" + I)), ("a group", fr(b"\x0b" + ID)), ("endless number", fr(b"\xff" * 12))): s.ok(ask([b]) == b"", "refused: " + w)
    for w, b in (("in single bytes", [bytes([x]) for x in fr(ID)]), ("with new fields", [fr(b"\x10\x05\x1a\x02ab\x25abcd\x21abcdefgh" + ID)])): d = ask(b); s.ok(d and struct.unpack("<I", d)[0] > 4000, "taken: " + w, d)
    s.ok(ask([fr(ID)[:9]], 13) == b"", "half a request is dropped after 10 s")
jobs = {"stay": stay, "stranger": one("stranger", "may use it false"), "silent": one("silent", r"silent cloud: ended after (9\.|1[0-2])", "still in: false"), "wrong": one("wrong", r"wrong request: ended after [01]\."),
        "second": one("second", r"second access: refused after 1\d s", r"after the first has ended: true"), "other peer": nobody, "slow": slow, "local": local}
def work(n, name):
    s = None
    try: s = Station(n, name); jobs[name](s)
    except Exception as e: bad.append(name); print("FAIL", name, repr(e), flush=True)
    finally:
        if s: s.end()
t = [threading.Thread(target=work, args=x) for x in enumerate(sys.argv[1:] or jobs)]; [x.start() for x in t]; [x.join() for x in t]
print(f"{checks} checks, {len(bad)} wrong"); sys.exit(bool(bad))
