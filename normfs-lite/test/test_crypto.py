"""Keys and SHAKE256 against the real NormFS and Python: test_crypto.py <test_crypto program> [rounds]"""
import hashlib, os, random, subprocess, sys, tempfile
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
P, C = sys.argv[1], os.path.expanduser("~/store-checker/target/release/store-checker"); n = 0; T = tempfile.mkdtemp()
def run(*a): return subprocess.run(a, capture_output=True, text=True, check=True).stdout.split("\n")
for k in range(int(sys.argv[2]) if len(sys.argv) > 2 else 40):
    d = f"{T}/{k}"; os.mkdir(d); open(d + "/.crypto_seed", "wb").write(os.urandom(32)); os.chmod(d + "/.crypto_seed", 0o600)
    file = random.choice((1, 255, 256, 65535, 65536, 2 ** 32 - 1, 2 ** 32, random.randrange(2 ** 40))); q = random.choice(("system/rx", "x", "a/b/c-d"))
    real = run(C, "keys", d, q, str(file)); mine = run(P, d + "/.crypto_seed", real[1], str(file))
    assert real[0] == mine[0], f"instance id {real} {mine}"; assert real[2] == mine[2], "nonce"
    assert AESGCM(bytes.fromhex(mine[1])).encrypt(bytes.fromhex(mine[2]), b"abc", b"").hex() == real[3], "key"; n += 3
    b = os.urandom(random.choice((0, 1, 135, 136, 137, 271, 272, 5000, 70000))); open(T + "/f", "wb").write(b)
    assert run(P, "shake", T + "/f")[0] == hashlib.shake_256(b).hexdigest(136), f"shake {len(b)}"; n += 1
    kk, iv = os.urandom(32), os.urandom(12); open(T + "/k", "wb").write(kk); open(T + "/n", "wb").write(iv)
    r = run(P, "gcm", T + "/k", T + "/n", T + "/f"); assert r[0] + r[1] == AESGCM(kk).encrypt(iv, b, b"").hex(), f"gcm {len(b)}"; n += 1
print(n, "key checks passed")
