#!/bin/bash
# The NormFS and web page tests, through the mesh
cd "$(dirname "$0")"; export LITE=$PWD/lite_behind_mesh.py; T=$(mktemp -d); cd ../../normfs-lite; F=0
declare -A P; job() { n=$1; shift; timeout 100 "$@" > $T/$n 2>&1 & P[$n]=$!; }
job web python3 test/ws_test.py; job fixed python3 test/compare.py 1 1 fixed; job follows python3 test/compare.py 2 1 follows
for s in 4 5 6; do job random$s python3 test/compare.py $s 1000 randomly; done
for n in "${!P[@]}"; do wait ${P[$n]} && r=ok || { r=FAILED; F=1; }; echo "$r $n: $(head -c 1300 $T/$n)"; done; rm -r $T; exit $F
