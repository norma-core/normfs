#!/bin/bash
# The real ncmesh pairs with our endpoint: pair.sh [times]. Each time a new identity on both sides.
B=${B:-$HOME/mesh-lite-build}; C=${C:-$HOME/mesh-client/target/release/mesh-client}
one() {
    d=$(mktemp -d /tmp/mesh-pair-XXXXXX); p=$((22000 + $1 * 10)); mkdir "$d/s" "$d/c"
    "$B/mesh_server" $p 0 0 "$d/s" > "$d/s.log" 2>&1 & s=$!
    for i in $(seq 50); do [ -s "$d/s/invite" ] && break; sleep 0.1; done
    RUST_LOG=warn timeout 25 "$C" "$d/c" "$d/s/invite" > "$d/c.log" 2>&1 & c=$!
    for i in $(seq 240); do grep -q ready "$d/c.log" && break; kill -0 $c 2>/dev/null || break; sleep 0.1; done
    echo "$1: $(head -c 300 "$d/c.log" | tr '\n' ' ') $(grep -m1 -A6 'ERROR\|runtime error' "$d/s.log" | head -c 700)"
    kill -INT $c 2>/dev/null; sleep 0.2; kill $c 2>/dev/null; kill $s 2>/dev/null; wait $s 2>/dev/null; rm -rf "$d"
}
for k in $(seq ${1:-8}); do one $k & done; wait
