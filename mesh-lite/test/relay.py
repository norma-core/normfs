"""Through a relay, with the real ncmesh client. relay.py [seed]"""
import os, random, re, shutil, signal, socket, subprocess, sys, tempfile, threading, time
seed = int(sys.argv[1]) if len(sys.argv) > 1 else 1; rnd = random.Random(seed); H = os.path.expanduser("~")
B = os.environ.get("B", H + "/mesh-lite-build"); C = os.environ.get("C", H + "/mesh-client/target/release/mesh-client")
P = 14000 + seed * 20; d = tempfile.mkdtemp(prefix="mesh-relay-"); os.mkdir(d + "/s"); checks = 0; procs = {}; T0 = time.time()
k = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); k.connect(("10.255.255.255", 1)); ME = k.getsockname()[0]
def ok(c, what):
    global checks
    checks += 1
    if not c:
        print("FAIL", what); [print(f"--- {n}\n" + open(f"{d}/{n}.log").read()[-1500:]) for n in ("s", "c") if os.path.exists(f"{d}/{n}.log")]; [p.kill() for p in procs.values()]; sys.stdout.flush(); os._exit(1)
def stage(s): print(f"{time.time() - T0:5.1f} s {s}", flush=True)
def echo():
    l = socket.create_server(("127.0.0.1", P + 1), backlog=50)
    def one(c):
        try:
            while x := c.recv(65536): c.sendall(x)
        except OSError: pass
        c.close()
    while True: threading.Thread(target=one, args=(l.accept()[0],), daemon=True).start()
threading.Thread(target=echo, daemon=True).start()
def run(n, a, env={}): procs[n] = subprocess.Popen(a, stdin=subprocess.DEVNULL, stdout=open(f"{d}/{n}.log", "a"), stderr=subprocess.STDOUT, env={**os.environ, **env})
def end(n, how=signal.SIGTERM): procs[n].send_signal(how); procs[n].wait()
def relay(): run("r", [B + "/mesh_relay", str(P + 2)])
def server(home=None): run("s", [B + "/mesh_server", str(P), str(P + 1), "0", d + "/s", f"{ME}:{P + 2}"] + ([home] if home else []))
def client(k, only):
    os.makedirs(f"{d}/c{k}", exist_ok=True); open(d + "/invite", "w").write(open(d + "/s/invite").read().split("?")[0] + f"?relay={ME}:{P + 2}"); open(d + "/c.log", "w").close()
    run("c", [C, f"{d}/c{k}", d + "/invite", f"{P + 5}:1"], {"RELAY_ONLY": f"{ME}:{P + 2}"} if only else {})
def said(n, what, sec):
    t = time.time()
    while time.time() - t < sec:
        if re.search(what, open(f"{d}/{n}.log").read()): return True
        time.sleep(0.1)
    return False
def way(): w = re.findall(r"way: (\w+)", open(d + "/c.log").read()); return w[-1] if w else None
def talk(n=60000):
    try:
        s = socket.create_connection(("127.0.0.1", P + 5), 3); s.settimeout(8); x = rnd.randbytes(n); threading.Thread(target=lambda: s.sendall(x), daemon=True).start(); b = b""
        while len(b) < n:
            y = s.recv(65536)
            if not y: break
            b += y
        s.close(); return b == x
    except OSError: return False
def soon(sec):
    t = time.time()
    while time.time() - t < sec:
        if talk(5000): return time.time() - t
        time.sleep(0.2)
    return None
relay(); server(); ok(said("s", "on the relay", 5), "our place at the relay"); stage("our side is on the relay")
client(0, True); ok(said("c", "ready", 20), "pairs through the relay"); stage(open(d + "/c.log").readline().strip()); ok(talk(), "talks"); ok(way() == "Relayed", way())
t = time.time(); ok(talk(2_000_000), "2 MB there and back"); stage(f"relay only: 2 MB there and back in {time.time() - t:.1f} s")
end("s", signal.SIGKILL); server(); x = soon(40); ok(x is not None, "our side was killed: back through the relay"); stage(f"our side killed and started: back after {x:.1f} s")
end("c", signal.SIGKILL); client(0, True); t = time.time(); ok(said("c", "ready", 25) and talk(), "client started again"); stage(f"client killed and started: back after {time.time() - t:.1f} s")
end("r", signal.SIGKILL); time.sleep(3); relay(); x = soon(40); ok(x is not None, "relay was away for 3 s"); stage(f"relay killed for 3 s: back after {x:.1f} s"); ok(said("c", r"way: Relayed\s*$", 2), way())
end("c"); end("s"); server(ME); client(1, False); ok(said("c", "ready", 20) and talk(), "a client that may go direct")
t = time.time()
while way() != "Direct" and time.time() - t < 20: talk(1000); time.sleep(0.2)
ok(way() == "Direct", f"moves to the direct way, is {way()}"); ok(talk(), "talks directly"); stage(f"moved from the relay to the direct way in {time.time() - t:.1f} s")
end("r", signal.SIGKILL); time.sleep(4); ok(talk(), "direct needs no relay"); relay(); stage("relay away: the direct way goes on")
for n in ("c", "s", "r"): end(n)
log = open(d + "/s.log").read() + open(d + "/r.log").read(); ok("ERROR" not in log and "runtime error" not in log, log[:1500]); stage(f"seed {seed}: {checks} checks passed"); shutil.rmtree(d); os._exit(0)
