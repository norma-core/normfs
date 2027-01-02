#!/usr/bin/env python3
"""Stands in for lite_server in the NormFS tests: the same arguments, but clients reach it only through the mesh:
test -> mesh-client (real ncmesh) -> mesh_server (ours) -> lite_server."""
import os, signal, subprocess, sys, tempfile, time, shutil
H = os.path.expanduser("~"); B = os.environ.get("B", H + "/mesh-lite-build"); C = os.environ.get("C", H + "/mesh-client/target/release/mesh-client")
tcp, web = int(sys.argv[1]), int(sys.argv[2]); real = [str(p - 11000 if p else 0) for p in (tcp, web)]; d = tempfile.mkdtemp(prefix="mesh-nfs-"); os.mkdir(d + "/s"); os.mkdir(d + "/c")
udp = (tcp or web) - 4000                     # below the ports Linux gives to outgoing connections
ps = [subprocess.Popen([H + "/normfs-lite-ref/lite_server", *real, *sys.argv[3:]], stdout=subprocess.PIPE), subprocess.Popen([B + "/mesh_server", str(udp), *real, d + "/s"], stdout=subprocess.DEVNULL)]
def end(*a):
    for p in ps: p.terminate()
    r = [p.wait() for p in ps]
    print("mesh_server ended with", r[1], file=sys.stderr) if r[1] else None; shutil.rmtree(d); os._exit(0)
signal.signal(signal.SIGTERM, end); signal.signal(signal.SIGINT, end)
while not os.path.exists(d + "/s/invite"): time.sleep(0.05)
time.sleep(0.2); ps.append(subprocess.Popen([C, d + "/c", d + "/s/invite", *[f"{p}:{i + 1}" for i, p in enumerate((tcp, web)) if p]], stdout=subprocess.PIPE, text=True))
for l in ps[2].stdout:
    if l.startswith("ready"): break
print("ready", flush=True)
while all(p.poll() is None for p in ps): time.sleep(0.2)
print("one of the programs ended:", [p.poll() for p in ps], file=sys.stderr); end()
