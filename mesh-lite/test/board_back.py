"""The board is reset from outside while a client is connected; how long until the web page is there again? board_back.py <invite file> <seconds> [relay ip:port: only by relay]"""
import os, subprocess, sys, time, urllib.request
C = os.path.expanduser("~/mesh-client/target/release/mesh-client"); only = sys.argv[3] if len(sys.argv) > 3 else None; port = 18909 if only else 18919; d = os.path.expanduser("~/mesh-back" + ("-relay" if only else "")); os.makedirs(d, exist_ok=True)
p = subprocess.Popen([C, d, sys.argv[1], f"{port}:2"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env={**os.environ, **({"RELAY_ONLY": only} if only else {})})
for l in p.stdout:
    if l.startswith("ready"): break
    print("relay:" if only else "home: ", l.strip(), flush=True)
end = time.time() + float(sys.argv[2]); was = True; lost = 0; good = 0
while time.time() < end:
    try: ok = len(urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2).read()) > 100
    except OSError: ok = False
    good += ok
    if was and not ok: lost = time.time()
    if ok and not was: print("relay:" if only else "home: ", f"gone, back after {time.time() - lost:.1f} s", flush=True)
    was = ok; time.sleep(0.25)
print("relay:" if only else "home: ", good, "pages,", "there at the end" if was else "GONE at the end"); p.kill()
