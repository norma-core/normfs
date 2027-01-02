"""A stand-in for an S3 bucket. It checks every signature by itself."""
import hashlib, hmac, re, sys, threading, time, urllib.parse as U
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
KEY, SECRET, BUCKET = "AKTEST/+x", "s3cr3t/for+tests=only", "test-bucket"
def signature(secret, method, path, query, host, day, region, when):
    """AWS Signature Version 4 in a query, written after the AWS documentation"""
    e = lambda s: U.quote(s, safe="-_.~")
    q = "&".join(sorted(f"{e(k)}={e(v)}" for k, v in query if k != "X-Amz-Signature"))
    canon = "\n".join((method, "/".join(e(U.unquote(p)) for p in path.split("/")), q, f"host:{host}", "", "host", "UNSIGNED-PAYLOAD"))
    k = ("AWS4" + secret).encode()
    for x in (day, region, "s3", "aws4_request"): k = hmac.new(k, x.encode(), hashlib.sha256).digest()
    return hmac.new(k, "\n".join(("AWS4-HMAC-SHA256", when, f"{day}/{region}/s3/aws4_request", hashlib.sha256(canon.encode()).hexdigest())).encode(), hashlib.sha256).hexdigest()
# The example of the AWS documentation
assert signature("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "GET", "/test.txt", [("X-Amz-Algorithm", "AWS4-HMAC-SHA256"), ("X-Amz-Credential", "AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request"),
    ("X-Amz-Date", "20130524T000000Z"), ("X-Amz-Expires", "86400"), ("X-Amz-SignedHeaders", "host")], "examplebucket.s3.amazonaws.com", "20130524", "us-east-1", "20130524T000000Z") \
    == "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"

class Bucket:
    def __init__(s, port=0, host="127.0.0.1", secret=SECRET, tls=None):
        s.files, s.log, s.lock, s.fail, s.secret = {}, [], threading.Lock(), lambda method, key: None, secret
        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(h, *a): pass
            def go(h):
                n = int(h.headers.get("Content-Length") or 0); body = h.rfile.read(n) if n else b""
                if len(body) != n: return
                path, _, qs = h.path.partition("?"); q = U.parse_qsl(qs, keep_blank_values=True); d = dict(q); key = U.unquote(path)[len(BUCKET) + 2:]
                how = s.fail(h.command, key)
                try:
                    who, day, region, _, _ = d["X-Amz-Credential"].rsplit("/", 4)
                    good = who == KEY and hmac.compare_digest(d["X-Amz-Signature"], signature(s.secret, h.command, path, q, h.headers["Host"], day, region, d["X-Amz-Date"]))
                    good = good and abs(time.mktime(time.strptime(d["X-Amz-Date"], "%Y%m%dT%H%M%SZ")) - time.timezone - time.time()) < 900
                except (KeyError, ValueError): good = False
                with s.lock: s.log.append((h.command, key, n, good, how))
                if how == "cut": h.close_connection = True; return h.connection.close()
                if isinstance(how, int): return h.say(how, b"")
                if not good: return h.say(403, b"<Error><Code>SignatureDoesNotMatch</Code></Error>")
                if not path.startswith(f"/{BUCKET}"): return h.say(404, b"")
                with s.lock: f = s.files.get(key)
                if h.command == "PUT":
                    if "If-None-Match" in h.headers and f is not None: return h.say(412, b"")
                    with s.lock: s.files[key] = body
                    if how == "lost": h.close_connection = True; return h.connection.close()         # it arrived, the answer did not
                    return h.say(200, b"")
                if h.command == "GET" and "list-type" in d:
                    p, dl = d.get("prefix", ""), d.get("delimiter"); c, dirs = [], set()
                    with s.lock: names = sorted((k, len(v)) for k, v in s.files.items() if k.startswith(p))
                    for k, size in names:
                        rest = k[len(p):]
                        if dl and dl in rest: dirs.add(p + rest.split(dl)[0] + dl)
                        else: c.append(f"<Contents><Key>{k}</Key><Size>{size}</Size></Contents>")
                    return h.say(200, ("<ListBucketResult><IsTruncated>false</IsTruncated>" + "".join(c) + "".join(f"<CommonPrefixes><Prefix>{x}</Prefix></CommonPrefixes>" for x in sorted(dirs)) + "</ListBucketResult>").encode())
                if f is None: return h.say(404, b"")
                r = re.match(r"bytes=(\d+)-(\d*)", h.headers.get("Range") or "")
                if r:
                    a = int(r[1]); b = min(int(r[2]) if r[2] else len(f) - 1, len(f) - 1)
                    return h.say(416, b"") if a >= len(f) else h.say(206, f[a:b + 1], {"Content-Range": f"bytes {a}-{b}/{len(f)}"})
                h.say(200, f)
            def say(h, code, body, more={}):
                h.send_response(code); h.send_header("Content-Length", str(len(body))); [h.send_header(k, v) for k, v in more.items()]; h.end_headers()
                if h.command != "HEAD": h.wfile.write(body)
            do_GET = do_PUT = do_HEAD = go
        class T(ThreadingHTTPServer): daemon_threads = True; allow_reuse_address = True; handle_error = lambda *a: None
        s.http = T((host, port), H)
        if tls:                                          # the folder of cert.pem and key.pem
            import ssl; x = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); x.load_cert_chain(f"{tls}/cert.pem", f"{tls}/key.pem"); s.http.socket = x.wrap_socket(s.http.socket, server_side=True, do_handshake_on_connect=False)
        s.port = s.http.server_address[1]; threading.Thread(target=s.http.serve_forever, daemon=True).start()
    def count(s, m, since=0): return sum(x[0] == m for x in s.log[since:])
