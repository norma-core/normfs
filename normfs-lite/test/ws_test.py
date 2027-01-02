#!/usr/bin/env python3
"""WebSocket and HTTP side of the lite server, with a client written here. Expected values are by hand.
Usage: ws_test.py [host port]; without them it starts the PC server."""
import base64, hashlib, os, socket, struct, subprocess, sys, tempfile, time
import pb
class WS:
    def __init__(s, addr):
        s.s = socket.create_connection(addr, 5); key = base64.b64encode(os.urandom(16)).decode()
        s.s.sendall(f"GET /api HTTP/1.1\r\nHost: x\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\n\r\n".encode())
        s.b = b""
        while b"\r\n\r\n" not in s.b: s.b += s.s.recv(4096)
        h, s.b = s.b.split(b"\r\n\r\n", 1)
        want = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
        assert b" 101 " in h and want in h, h
    def frame(s, op, d, fin=True, split=None):
        m = os.urandom(4); n = len(d)
        f = bytes([op | (128 if fin else 0)]) + (bytes([128 | n]) if n < 126 else b"\xfe" + struct.pack(">H", n) if n < 65536 else b"\xff" + struct.pack(">Q", n)) + m
        body = (int.from_bytes(d, "big") ^ int.from_bytes((m * (n // 4 + 1))[:n], "big")).to_bytes(n, "big") if n else b""
        return f + body
    def send(s, *a, **k): s.s.sendall(s.frame(*a, **k))
    def need(s, n):
        while len(s.b) < n:
            d = s.s.recv(1 << 20)
            if not d: raise EOFError
            s.b += d
    def recv(s):
        s.need(2); op, n, o = s.b[0], s.b[1], 2
        assert op & 0x70 == 0 and n < 128
        if n == 126: s.need(4); n = struct.unpack(">H", s.b[2:4])[0]; o = 4
        elif n == 127: s.need(10); n = struct.unpack(">Q", s.b[2:10])[0]; o = 10
        s.need(o + n); d = s.b[o:o + n]; s.b = s.b[o + n:]
        return op & 15, d
def http(addr, req):
    c = socket.create_connection(addr, 5); c.sendall(req.encode()); d = b""
    while (x := c.recv(65536)): d += x
    h, b = d.split(b"\r\n\r\n", 1); return h.decode(), b
n = 0
def ok(c, what):
    global n; n += 1
    if not c: print("FAIL", what); sys.exit(1)
def run(addr, web):
    w = WS(addr); q = "wstest"
    w.send(2, pb.ping(77, 5)); op, d = w.recv(); f = dict(pb.fields(pb.fields(d)[0][1])); ok(op == 2 and f[4] == bytes([8, 77, 16, 5]), "ping")
    ok(abs(f[2] / 1e9 - time.time()) < 5 or len(sys.argv) > 2, "clock")
    w.send(9, b"hello"); ok(w.recv() == (10, b"hello"), "websocket ping")
    for size in (0, 1, 100, 125, 126, 127, 4000, 30000):
        rec = bytes((i * 7 + size) & 255 for i in range(size))
        w.send(2, pb.write(size + 1, q, [rec])); op, d = w.recv(); ok(pb.key(d) == ("write", size + 1), f"write {size}"); i = pb.fields(pb.fields(d)[0][1])
        w.send(2, pb.read(5, q, tail=True, limit=1)); g = [dict(pb.fields(pb.fields(w.recv()[1])[0][1])) for _ in range(3)]
        ok(g[1].get(11, b"") == rec and g[1][2] == 1 and g[2][2] == 2, f"read back {size}")
    m = pb.write(400, q, [b"abcdefgh" * 40])                      # one message in pieces, with a ping between them
    w.send(2, m[:10], fin=False); w.send(0, m[10:200], fin=False); w.send(9, b"mid"); w.send(0, m[200:])
    a = [w.recv(), w.recv()]; ok((10, b"mid") in a and any(o == 2 and pb.key(d) == ("write", 400) for o, d in a), "message in pieces")
    data = w.frame(2, m[:50], fin=False) + w.frame(0, m[50:]) + w.frame(2, pb.ping(9)) + w.frame(9, b"z")
    for i in range(0, len(data), 3): w.s.sendall(data[i:i + 3])   # pieces, three bytes at a time, followed by more frames
    a = [w.recv() for _ in range(3)]; ok({o if o == 10 else pb.key(d)[0] for o, d in a} == {10, "write", "ping"}, "small packets")
    w.send(2, b"\xff\xff"); w.send(1, b"text"); w.send(2, pb.ping(1)); ok(pb.key(w.recv()[1])[0] == "ping", "garbage and text are ignored")
    data = b"".join(w.frame(2, pb.write(1000 + i, q + "2", [b"%d" % i])) for i in range(200)); w.s.sendall(data)
    ids = [pb.fields(pb.fields(w.recv()[1])[0][1]) for _ in range(200)]; ok([dict(f)[1] for f in ids] == list(range(1000, 1200)), "200 writes at once, answers in order")
    w.s.sendall(b"".join(w.frame(2, pb.read(i, q + "2", tail=True, limit=1)) for i in range(1, 301)))
    got = {}
    for _ in range(900): f = dict(pb.fields(pb.fields(w.recv()[1])[0][1])); got.setdefault(f[1], []).append(f.get(2, 0))
    ok(len(got) == 300 and all(v == [0, 1, 2] for v in got.values()), "300 reads at once")
    v = WS(addr); v.send(2, pb.read(1, q + "3", tail=True)); v.recv()
    t = time.time(); w.send(2, pb.write(1, q + "3", [b"live"])); op, d = v.recv(); dt = time.time() - t
    ok(dict(pb.fields(pb.fields(d)[0][1]))[11] == b"live", "follow on a second connection"); print(f"follow delay {dt * 1000:.1f} ms")
    w.send(8, struct.pack(">H", 1000)); 
    while True:
        op, d = w.recv()
        if op == 8: break
    ok(d == struct.pack(">H", 1000), "close"); ok(w.s.recv(10) == b"", "closed")
    for bad in (b"\x82\x05hello", b"\xf2\x80\0\0\0\0", b"\x80\x80\0\0\0\0", b"\x89\xfe\0\x80\0\0\0\0"):  # no mask, reserved bits, piece without start, long ping
        x = WS(addr); x.s.sendall(bad)
        try: ok(x.s.recv(100) == b"", f"bad frame {bad.hex()}")
        except ConnectionResetError: n
    if web:
        h, b = http(addr, "GET / HTTP/1.1\r\nHost: x\r\nAccept-Encoding: br, gzip\r\n\r\n"); ok(" 200 " in h and "text/html" in h and "gzip" in h and b == b"GZ", "gz page")
        h, b = http(addr, "GET /history/ HTTP/1.1\r\nHost: x\r\n\r\n"); ok(" 200 " in h and b == b"<html>" and "ncoding: gzip" not in h, "plain page")
        h, b = http(addr, "GET /assets/a.js?x=1 HTTP/1.1\r\n\r\n"); ok("text/javascript" in h and "immutable" in h and b == b"j" * 300000, "large file")
        h, b = http(addr, "HEAD /assets/a.js HTTP/1.1\r\n\r\n"); ok("Content-Length: 300000" in h and b == b"", "HEAD")
        for p in ("/nope", "/../secret", "/%2e%2e/secret", "/assets"): ok(" 404 " in http(addr, f"GET {p} HTTP/1.1\r\n\r\n")[0], "404 " + p)
        ok(" 405 " in http(addr, "POST / HTTP/1.1\r\n\r\n")[0], "405")
        f = (addr[0], FILES); get = lambda p, h="", m="GET": http(f, f"{m} {p} HTTP/1.1\r\nHost: x\r\n{h}\r\n")      # the port for browsers from the cloud
        for p in ("/", "/index.html", "/history", "/connections", "/st3215-bind-motors", "/?a=1"): h, b = get(p); ok(" 200 " in h and b == b"<mesh>" and "text/html" in h, "cloud page " + p)
        h, b = get("/assets/m.js", "Accept-Encoding: gzip\r\n"); ok(" 200 " in h and b == b"MZ" and "ncoding: gzip" in h and "immutable" in h, "its script"); ok(get("/devices/d.stl")[1] == b"stl", "a model"); ok(get("/logo.svg")[1] == b"logo", "the logo")
        for p in ("/assets/a.js", "/files.json", "/api", "/api/cloud-setup", "/cloud", "/cloud-setup", "/mesh/index.html", "/history/", "//", "/assets/", "/assets/m.js.gz", "/devices/../files.json", "/devices/./d.stl", "/devices//d.stl", "/devices/%2e%2e/files.json", "/x", "nothing", "/devices/.."):
            ok(" 404 " in get(p)[0], "not for the cloud: " + p)
        ok(" 404 " in get("/api", "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n")[0], "no WebSocket for the cloud"); ok(" 404 " in get("/", m="POST")[0], "no POST for the cloud"); h, b = get("/", m="HEAD"); ok(" 200 " in h and b == b"", "HEAD for the cloud")
    ok(" 431 " in http(addr, "GET / HTTP/1.1\r\nX: " + "a" * 5000)[0], "long header")
if len(sys.argv) > 2: run((sys.argv[1], int(sys.argv[2])), False)
else:
    d = tempfile.mkdtemp(); os.mkdir(d + "/www"); os.mkdir(d + "/www/assets"); open(d + "/secret", "w").write("s")
    open(d + "/www/index.html", "w").write("<html>"); open(d + "/www/index.html.gz", "w").write("GZ"); open(d + "/www/assets/a.js", "w").write("j" * 300000)
    os.mkdir(d + "/www/mesh"); os.mkdir(d + "/www/mesh/assets"); os.mkdir(d + "/www/devices")
    for name, text in (("mesh/index.html", "<mesh>"), ("mesh/assets/m.js.gz", "MZ"), ("devices/d.stl", "stl"), ("logo.svg", "logo"), ("files.json", "{}")): open(f"{d}/www/{name}", "w").write(text)
    port = 20000 + os.getpid() % 450 * 2; FILES = port + 1
    p = subprocess.Popen([os.environ.get("LITE") or os.path.expanduser("~/normfs-lite-ref/lite_server"), "0", str(port), "ab" * 32, d + "/www", "32768", "4"], stdout=subprocess.PIPE, env={**os.environ, "FILES": str(FILES)})
    p.stdout.readline()
    try: run(("127.0.0.1", port), True); ok(p.poll() is None, "server alive")
    finally: p.terminate(); p.wait(); subprocess.run(["rm", "-r", d])
print(n, "checks passed")
