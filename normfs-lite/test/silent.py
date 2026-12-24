#!/usr/bin/env python3
"""Clients that say nothing, or take nothing, against two PC servers: one for plain TCP, one whose local clients are streams of the mesh. 24 s. Expected values are from
NormFS: conn.c closes a silent TCP client after 10 s, server/mesh.rs has no limit. silent.py [port]"""
import os, socket, struct, subprocess, sys, tempfile, threading, time
import pb
L = os.environ.get("LITE_SERVER", os.path.expanduser("~/normfs-lite-ref/lite_server")); P = int(sys.argv[1]) if len(sys.argv) > 1 else 9000 + os.getpid() % 400 * 2; bad = 0; wrong = []
def ok(c, what, more=""): wrong.append(what) if not c else None; print("ok  " if c else "FAIL", what, more, flush=True)
fr = lambda m: struct.pack("<Q", len(m)) + m
def client(port): c = socket.create_connection(("127.0.0.1", port), 5); c.settimeout(20); return c
def lives(c):
    """Everything still comes, up to the answer to this ping"""
    try:
        c.sendall(fr(pb.ping(77))); b = b""
        while True:
            x = c.recv(1 << 20)
            if not x: return False
            b += x
            while len(b) >= 8 and len(b) >= 8 + (n := struct.unpack("<Q", b[:8])[0]):
                m, b = b[8:8 + n], b[8 + n:]
                if pb.key(m)[0] == "ping": return True
    except OSError: return False
def closed(c, most):
    """Seconds until the server closes. None: it did not"""
    t = time.time(); c.settimeout(most)
    try:
        while c.recv(1 << 20): pass
    except TimeoutError: return None
    except OSError: pass
    return time.time() - t
def one(mesh):
    port = P + mesh; name = "mesh" if mesh else "plain"; log = tempfile.NamedTemporaryFile("w+")
    s = subprocess.Popen([L, str(port), "0", "ab" * 32, "", "262144", "40"], env={k: v for k, v in {**os.environ, "LOCAL_IS_MESH": "1"}.items() if mesh or k != "LOCAL_IS_MESH"}, stdout=log, stderr=log)
    try:
        time.sleep(0.7); w = client(port); w.sendall(b"".join(fr(pb.write(i + 1, "x", [os.urandom(100000)] * 1)) for i in range(60)))        # 6 MB, more than the buffers of both sockets
        got = b""
        while got.count(b"") and len(got) < 60 * 10: got += w.recv(65536)
        first, late, full, empty = client(port), client(port), client(port), client(port); first.sendall(fr(pb.ping(1))); time.sleep(0.2); first.recv(100)
        full.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192); full.sendall(fr(pb.read(1, "x", offset=bytes(8), limit=1000, step=1))); start = time.time()
        def often():                                        # empty frames keep a plain client in
            for _ in range(8): time.sleep(2.5); empty.sendall(fr(b""))
        t = threading.Thread(target=often); t.start()
        if mesh: time.sleep(21); ok(lives(first), "mesh: silent for 21 s after a request, still in"); ok(lives(late), "mesh: silent for 21 s from the start, still in"); ok(lives(full), "mesh: took nothing for 21 s, still gets all of it")
        else:
            a = closed(first, 14); ok(a and 9 < a < 11.5, "plain: silent, closed after 10 s", a); a = closed(late, 3); ok(a is not None and a < 1, "plain: the one that never asked, too"); time.sleep(max(0, start + 21 - time.time())); ok(not lives(full), "plain: took nothing, closed")
        t.join(); ok(lives(empty), name + ": empty frames, still in"); ok(s.poll() is None, name + ": the server runs"); first.close(); late.close(); empty.close(); full.close()
        time.sleep(0.5); c = [client(port) for _ in range(11)]; ok(all(map(lives, c)), name + ": all places are free again")
    finally: s.terminate(); s.wait(10); log.seek(0); x = log.read(); ok("Sanitizer" not in x and "runtime error" not in x, name + ": no memory error", x[-600:] if "error" in x else "")
def run(m):
    try: one(m)
    except Exception as e: ok(False, "run", repr(e))
t = [threading.Thread(target=run, args=(m,)) for m in (0, 1)]; [x.start() for x in t]; [x.join() for x in t]
print(f"{len(wrong)} wrong"); sys.exit(bool(wrong))
