"""Store files copied to a bucket: s3.py <seed>. The real NormFS reads the bucket with its own S3 client, when its own old files are gone, and from a folder restored from the bucket."""
import os, shutil, signal, time
from servers import *; from s3mock import *
def env(b, **k): return {"S3": f"http://127.0.0.1:{b.port}", "S3_BUCKET": BUCKET, "S3_KEY": KEY, "S3_SECRET": SECRET, "GATHER": "0", **k}
def full(q): return q[1:] if q[0] == "/" else f"{inst}/{q}"         # a name with "/" in front lies outside the instance's folder
def names(d): return {os.path.relpath(p, d).replace("/store/", "/"): p for q in glob.glob(f"{d}/**/store", recursive=True) for p in glob.glob(q + "/**/*.store", recursive=True)}
def real(b): return {k: v for k, v in b.files.items() if any(full(q) + "/" in k for q in Q)}
def until(f, what, sec=20):
    e = time.time() + sec
    while time.time() < e:
        if f(): return ok(True, what)
        time.sleep(0.03)
    ok(False, what)
def there(d, b):
    try: return there_(d, b)
    except FileNotFoundError: return False               # the clean-up was quicker
def there_(d, b): n, r = names(d), real(b); return {q for q in Q for k in n if k.startswith(full(q) + "/")} == set(Q) and not wal_left(d) and all(k in r and r[k] == open(p, "rb").read() for k, p in n.items())
def wal_left(d): return any(len(wal(d, full(q))) > 1 for q in Q)
def older(n, d, b):
    """The real one, with only the newest files of d in its folder: the rest it has to get from the bucket"""
    t = new(n); shutil.copytree(d, t, dirs_exist_ok=True); [os.path.exists(t + x) and os.remove(t + x) for x in ("/.sent", "/.lock")]
    for q in Q: [os.remove(p) for p in stores(t, full(q))[:-1]]
    return Server(t, True, args=("--s3-bucket", BUCKET, "--s3-endpoint", f"http://127.0.0.1:{b.port}", "--s3-region", "eu-test-1", "--s3-access-key", KEY, "--s3-secret-key", SECRET))
def restored(n, b):
    """A folder made from the bucket and the key alone"""
    t = new(n)
    for k, v in real(b).items():
        q = next(q for q in Q if k.startswith(full(q) + "/")); p = f"{t}/{full(q)}/store{k[len(full(q)):]}"; os.makedirs(os.path.dirname(p), exist_ok=True); open(p, "wb").write(v)
    return Server(t, True)
Q = ["/x", "deep/er/q y"]                                # a space: names have to be encoded
def put(s, all, n):
    for _ in range(n):
        for q in Q: fill(s, q, all[q], 1)
try:
    inst = setup()
    # everything arrives, byte for byte, and the real one finds and reads it
    b = Bucket(); d = new("a"); all_ = {q: {} for q in Q}; s = Server(d, size=60000, env=env(b)); put(s, all_, 90); until(lambda: there(d, b), "all store files are in the bucket")
    ok(len(real(b)) > 20, f"{len(real(b))} files"); ok(all(x[3] for x in b.log), "every signature is right"); ok(b.count("PUT") == len(real(b)) + 1, "each file sent once, and the test file")
    time.sleep(1); e = s.stop(); ok(" 0 errors" in e.split("s3:")[-1], e[-300:]); ok(os.path.exists(d + "/.sent"), "position saved")
    n = len(b.log); have = set(real(b))
    r = older("older", d, b)
    for q in Q: got, src = r.read(q); same(all_[q], got, f"the real one reads all of {q}, old files from the bucket"); ok(3 in src, f"from the cloud: {src}")
    r.stop(); ok(all(x[3] for x in b.log[n:]), "the real one's signatures pass the same check"); ok(b.count("GET", n) > 5, "it asked the bucket")
    r = restored("back", b)
    for q in Q: got, _ = r.read(q); same({i: all_[q][i] for i in range(len(got))}, got, f"{q} restored from the bucket"); ok(len(got) > 150, f"{len(got)} of {len(all_[q])} records")
    r.stop()
    # after a restart: nothing twice, few questions; without the saved position: questions only
    n = len(b.log); s = Server(d, size=60000, env=env(b)); [s.read(q, 0, 1) for q in Q]; until(lambda: there(d, b), "again"); time.sleep(0.5); s.stop()
    ok(b.count("PUT", n) <= 1 + 2 * 1 + len(real(b)) - len(have), f"{b.count('PUT', n)} sent again"); ok(b.count("HEAD", n) < 8, f"{b.count('HEAD', n)} questions after a restart")
    os.remove(d + "/.sent"); n = len(b.log); s = Server(d, size=60000, env=env(b)); [s.read(q, 0, 1) for q in Q]; until(lambda: b.count("HEAD", n) >= len(names(d)), "asks for each"); time.sleep(0.5); s.stop(); ok(b.count("PUT", n) <= 1 + 2, f"{b.count('PUT', n)} sent again without the position")
    # another bucket gets everything
    b2 = Bucket(); s = Server(d, size=60000, env=env(b2, S3_PREFIX="home/lamp")); [s.read(q, 0, 1) for q in Q]; until(lambda: b2.count("PUT") > len(names(d)), "the other one"); s.stop()
    ok(all(k.startswith("home/lamp/") for k in b2.files), "with its prefix"); ok({k[10:]: v for k, v in real(b2).items() if k[10:] in names(d)} == {k: open(p, "rb").read() for k, p in names(d).items() if "home/lamp/" + k in b2.files}, "same files")

    # a bad day: errors, lost answers, cut lines, a dead storage; killed in between; small limits. No file is deleted before it was sent
    b = Bucket(); d = new("b"); all_ = {q: {} for q in Q}
    def bad(m, k): return rnd.choice((None, None, None, 500, 503, "cut", "lost" if m == "PUT" else None))
    for turn in range(5):
        b.fail = bad if turn % 2 == 0 else lambda m, k: None
        s = Server(d, size=40000, files=3, env=env(b, **({"S3_SLOW": "1"} if turn == 2 else {})))
        for q in Q: got, _ = s.read(q); all_[q] = {**{i: v for i, v in all_[q].items() if i < max(got, default=-1) + 1}, **got}
        put(s, all_, 25); time.sleep(0.5 + rnd.random()); s.stop(signal.SIGKILL if turn < 4 else signal.SIGTERM)
    b.fail = lambda m, k: 500; s = Server(d, size=40000, files=3, env=env(b))
    for q in Q: got, _ = s.read(q); all_[q] = {**{i: v for i, v in all_[q].items() if i <= max(got)}, **got}
    put(s, all_, 40); time.sleep(1); many = len(names(d)); ok(many > 8, f"{many} files kept while the storage is down, the limit is 3 per queue")
    b.fail = lambda m, k: None; until(lambda: there(d, b), "all sent when it is back"); until(lambda: len(names(d)) <= 8, "then the old ones go"); s.stop()
    for q in Q:
        nums = sorted(int(k.rsplit("/", 1)[1][:3], 16) for k in real(b) if k.startswith(full(q) + "/")); ok(nums == list(range(1, len(nums) + 1)), f"no file is missing in the bucket: {nums}")
    r = restored("back2", b)
    for q in Q: got, _ = r.read(q); same({i: all_[q][i] for i in range(len(got))}, got, f"{q} restored after the bad day"); ok(len(got) > 100, f"{len(got)} records")
    r.stop()
    # a full card: then the oldest files go although they were not sent, also the one that is being sent
    b = Bucket(); d = new("c"); al = {q: {} for q in Q}; s = Server(d, size=40000, files=3, env=env(b, S3_SLOW="1", ROOM="900000", KEEP="300000")); put(s, al, 120); time.sleep(1); e = s.stop(); ok("0 lost, 0 errors" in e, e[-300:]); ok(int(re.search(r"(\d+) of them for space", e)[1]) > 0, "some went for space")
    ok(all(len(v) > 6000 for k, v in real(b).items()), "no cut files in the bucket")
    # wrong secret
    b = Bucket(secret="another"); d = new("d"); al = {q: {} for q in Q}; s = Server(d, size=40000, env=env(b)); put(s, al, 20); time.sleep(0.5); e = s.stop(); ok(not b.files and "refuses the key" in e, "a wrong secret: nothing sent, and it says why")
    passed()
finally: end()
