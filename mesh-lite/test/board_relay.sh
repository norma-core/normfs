#!/bin/bash
# The board through the public relay only, as from outside the home: board_relay.sh <invite file>
C=${C:-$HOME/mesh-client/target/release/mesh-client}; D=$HOME/mesh-board-relay; mkdir -p $D
R=${R:-201.79.3.201}
RELAY_ONLY=$R:443 "$C" $D "$1" 18898:1 18899:2 > /tmp/mesh-relay.log 2>&1 < /dev/null & c=$!
for i in $(seq 250); do grep -q ready /tmp/mesh-relay.log && break; kill -0 $c 2>/dev/null || break; sleep 0.1; done; cat /tmp/mesh-relay.log
for i in 1 2 3; do curl -s -m 15 -o /tmp/rpage -w "page %{http_code} %{size_download} B in %{time_total} s\n" http://127.0.0.1:18899/; done
J=$(zcat -f /tmp/rpage | grep -o 'assets/[^"]*\.js' | head -1); curl -s -m 60 --compressed -o /tmp/rjs -w "script %{http_code} %{size_download} B at %{speed_download} B/s\n" http://127.0.0.1:18899/$J
sleep 1; grep way /tmp/mesh-relay.log; kill $c
