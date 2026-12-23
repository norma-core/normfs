#!/usr/bin/env python3
"""Clean-up: limits in bytes, a card that gets full, half-made files, files that go away. Usage in WSL: python3 test/full.py [seed]"""
from servers import *
def full(q): return q.strip("/")
def total(d, q=""): return sum(os.path.getsize(p) for p in glob.glob(f"{d}/{q}/**/*", recursive=True) if os.path.isfile(p))
def tail(all, got, what): low = min(got); same({i: all[i] for i in all if i >= low}, got, what); return low
try:
    setup()

    # 1. The limit counts log and store files together, as they are now, also after starts and kills
    d = new("a"); all = {}
    for k in range(5):
        s = Server(d, size=40000, files=8); have = s.read("/o")[0] if all else {}
        if have: tail({i: all[i] for i in range(max(have) + 1)}, have, "after a start"); all = {i: all[i] for i in range(max(have) + 1)}
        fill(s, "/o", all, 60); time.sleep(0.5); s.send(b""); f = total(d, "o"); ok(150000 < f <= 320000 + 41000, f"{f} bytes")
        ok(tail(all, s.read("/o")[0], "what is left") > 0, "old ones are gone"); s.stop(rnd.choice((signal.SIGTERM, signal.SIGKILL)))
    r = Server(d, True); tail(all, r.read("/o")[0], "the real one reads what is left"); r.stop()

    # 2. A card without room: the largest queue gives, a small one keeps everything
    d = new("b"); big, small = {}, {}; s = Server(d, size=40000, env={"ROOM": "900000", "KEEP": "100000"})
    for _ in range(12): fill(s, "/big", big, 25); b = [rnd.randbytes(300) for _ in range(20)]; small.update(zip(s.write("/small", b), b))
    end_ = time.time() + 5; t = 10 ** 9                  # it looks at the free space once a second, and a file more may be half made
    while t > 870000 and time.time() < end_: time.sleep(0.1); s.send(b""); t = total(d)
    ok(t <= 870000, f"{t} bytes used"); ok(tail(big, s.read("/big")[0], "big") > 0, "big gave files")
    same(small, s.read("/small")[0], "the small one is whole"); e = s.stop(); ok(" 0 lost, 0 errors" in e and ", 0 of them" not in e, e)
    r = Server(d, True); tail(big, r.read("/big")[0], "the real one: big"); same(small, r.read("/small")[0], "the real one: small"); r.stop()

    # 3. A disk that really is full (3 MB), with nobody who looks ahead: it goes on all the same
    if subprocess.run(["unshare", "-rm", "true"], capture_output=True).returncode == 0:
        d = T + "/t"; os.mkdir(d); all = {}; w = T + "/full.sh"
        open(w, "w").write(f'#!/bin/sh\nmount -t tmpfs -o size=3m none {d} && cp {T}/key {d}/.crypto_seed && exec {LITE} "$@"\n'); os.chmod(w, 0o755)
        import servers; servers.LITE = T + "/un.sh"; open(servers.LITE, "w").write(f'#!/bin/sh\nexec unshare -rm {w} "$@"\n'); os.chmod(servers.LITE, 0o755)
        s = Server(d, size=200000); servers.LITE = LITE
        for _ in range(12): fill(s, "/o", all, 60); time.sleep(0.1); s.send(b"")
        ok(sum(map(len, all.values())) > 6e6, "more than it holds"); low = tail(all, s.read("/o")[0], "what is left on a full disk"); ok(0 < low, "old ones went")
        ok(sum(len(all[i]) for i in all if i >= low) > 1.5e6, "not too much went"); e = s.stop(); ok(" 0 lost" in e and ", 0 of them" not in e, e)
    else: print("no small disk here: part 3 left out")

    # 4. Half-made files go at the start, others stay
    d = new("c"); os.mkdir(d + "/tmp"); [open(f"{d}/tmp/{n}", "wb").write(b"x" * 5000) for n in ("lite.tmp", "a1.tmp", "keep.txt")]
    s = Server(d); s.read("/none"); ok(os.listdir(d + "/tmp") == ["keep.txt"], f"{os.listdir(d + '/tmp')}"); s.stop()

    # 5. The folder cannot be written for a while: memory goes on, ids stay in a row, no crash
    if os.getuid() != 0:
        d = new("e"); all = {}; s = Server(d, size=40000); fill(s, "/o", all, 20); os.chmod(d + "/o/wal", 0o555); fill(s, "/o", all, 40); os.chmod(d + "/o/wal", 0o755)
        for _ in range(60): time.sleep(0.01); s.send(b"")
        n = len(all); fill(s, "/o", all, 30); e = s.stop(); ok(" 0 lost" not in e, "some never reached the disk: " + e)
        r = Server(d, True); got = r.read("/o")[0]; ok(all.items() >= got.items() and 0 < len(got) < len(all), "the real one reads what is there"); ok(all.keys() - got.keys() <= set(range(n)) and n in got, "written again after the pause"); r.stop()
    passed()
finally:
    end()
