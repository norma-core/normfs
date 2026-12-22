#!/bin/bash
# The real ncmesh client against the board: IP=<board> board_mesh.sh <invite file> [seconds to hold]. Forwards 18888 (NormFS) and 18889 (web page) of this machine.
C=${C:-$HOME/mesh-client/target/release/mesh-client}; D=${D:-$HOME/mesh-board-client}; mkdir -p $D
"$C" $D "$1" 18888:1 18889:2 > /tmp/mesh-board.log 2>&1 < /dev/null & c=$!
for i in $(seq 250); do grep -q ready /tmp/mesh-board.log && break; kill -0 $c 2>/dev/null || break; sleep 0.1; done
cat /tmp/mesh-board.log
for i in 1 2 3; do curl -s -m 15 -o /tmp/page -w "page %{http_code} %{size_download} B first byte %{time_starttransfer} s total %{time_total} s\n" http://127.0.0.1:18889/; done
J=$(zcat -f /tmp/page | grep -o 'assets/[^"]*\.js' | head -1); curl -s -m 60 --compressed -o /tmp/js -w "script %{http_code} %{size_download} B at %{speed_download} B/s\n" http://127.0.0.1:18889/$J
curl -s -m 60 --compressed -o /tmp/js2 -w "direct %{http_code} %{size_download} B at %{speed_download} B/s\n" http://$IP:8889/$J; cmp /tmp/js /tmp/js2 && echo same
sleep ${2:-0}; kill $c
