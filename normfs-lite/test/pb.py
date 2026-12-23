"""The few protobuf messages of the NormFS protocol, by hand, so that the test shares no code with either server."""
def vi(n):
    o = b""
    while True:
        b = n & 127; n >>= 7
        if n: o += bytes([b | 128])
        else: return o + bytes([b])
def num(f, v): return vi(f << 3) + vi(v) if v else b""
def ln(f, b): return vi(f << 3 | 2) + vi(len(b)) + b
def setup(v=1): return ln(1, num(1, v))
def ping(seq, ts=0): return ln(2, num(1, seq) + num(2, ts))
def write(wid, q, packets): return ln(10, num(1, wid) + (ln(2, q.encode()) if q else b"") + b"".join(ln(10, p) for p in packets))
def read(rid, q, offset=None, tail=False, limit=0, step=0, enc=()):
    b = num(1, rid) + (ln(2, q.encode()) if q else b"") + num(3, step)
    if enc: b += ln(4, b"".join(vi(e) for e in enc))
    if offset is not None: b += ln(10, ln(1, ln(1, offset)) + num(2, 1 if tail else 0))
    elif tail: b += ln(10, num(2, 1))
    return ln(11, b + num(11, limit))
def fields(b):
    i, out = 0, []
    def rv():
        nonlocal i
        v = s = 0
        while True:
            c = b[i]; i += 1; v |= (c & 127) << s; s += 7
            if c < 128: return v
    while i < len(b):
        t = rv()
        if t & 7 == 0: out.append((t >> 3, rv()))
        elif t & 7 == 2:
            n = rv(); assert i + n <= len(b); out.append((t >> 3, b[i:i + n])); i += n
        elif t & 7 in (1, 5): w = 8 if t & 7 == 1 else 4; out.append((t >> 3, b[i:i + w])); i += w
        else: raise ValueError("wire type")
    return out
def key(msg):
    """(kind, id) of a response"""
    f, body = fields(msg)[0]
    d = dict(fields(body)) if f != 2 else {}
    return ({1: "setup", 2: "ping", 10: "write", 11: "read"}[f], d.get(1, 0) if f != 2 else 0)
def show(msg):
    f, body = fields(msg)[0]
    return f"{ {1:'setup',2:'ping',10:'write',11:'read'}[f]} " + " ".join(f"{a}={v if isinstance(v,int) else (v[:12].hex()+('..%d' % len(v) if len(v)>12 else ''))}" for a, v in fields(body))
