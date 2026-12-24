#!/bin/bash
# Everything against the real ncmesh, in parallel, about a minute and a half. Needs run_all.sh once before (it builds), and test/client built with cargo.
cd "$(dirname "$0")"; export LITE=$PWD/lite_behind_mesh.py; T=$(mktemp -d); F=0; declare -A P
job() { n=$1; shift; timeout -k 2 ${L:-110} "$@" > "$T/$n" 2>&1 < /dev/null & P[$n]=$!; }
[[ ${1:-all} =~ peers|all ]] && for s in 1 2 3; do job peers$s python3 peers.py $s; done
[[ ${1:-all} =~ relay|all ]] && for s in 1 2 3 4; do job relay$s python3 relay.py $s; done
[[ ${1:-all} =~ streams|all ]] && for a in "0 1" "2 2" "5 6"; do job "streams-${a// /-}" python3 streams.py $a; done
[[ ${1:-all} =~ nfs|all ]] && { job web python3 ../../normfs-lite/test/ws_test.py; job fixed python3 ../../normfs-lite/test/compare.py 1 1 fixed; job follows python3 ../../normfs-lite/test/compare.py 2 1 follows
  for s in 4 5; do job random$s python3 ../../normfs-lite/test/compare.py $s 1000 randomly; done; }
for n in "${!P[@]}"; do wait ${P[$n]} && r=ok || { r=FAILED; F=1; }; echo "$r $n: $(tail -c 1100 "$T/$n")"; done
pkill -x mesh_server; pkill -x mesh_relay; pkill -x mesh-client; pkill -x lite_server; rm -r "$T"; exit $F
