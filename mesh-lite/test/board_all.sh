#!/bin/bash
# NormFS on the board through the mesh: records, card, live pictures. board_all.sh <invite file>
cd "$(dirname "$0")"; C=${C:-$HOME/mesh-client/target/release/mesh-client}; D=$HOME/mesh-board-client; mkdir -p $D
"$C" $D "$1" 18888:1 18889:2 > /tmp/mesh-board.log 2>&1 < /dev/null & c=$!
for i in $(seq 250); do grep -q ready /tmp/mesh-board.log && break; sleep 0.1; done; cat /tmp/mesh-board.log
timeout 20 python3 ../../normfs-lite/test/board.py 127.0.0.1:18888 save /tmp/known.json
timeout 135 python3 ../../normfs-lite/test/board.py 127.0.0.1:18888 check /tmp/known.json; kill $c
