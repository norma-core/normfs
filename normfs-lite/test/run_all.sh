#!/bin/bash
# All PC tests, in parallel, in about half a minute. Run in WSL: bash test/run_all.sh
cd "$(dirname "$0")/.." && bash pc/build.sh 2>&1 | grep -E 'error|built' || exit 1
N=third_party/normfs-0.7.10; T=$(mktemp -d); F=0
gcc -std=gnu17 -g -O1 -fsanitize=address,undefined -fno-sanitize-recover=undefined -w -Ilib -I$N/include -I$N/gremlin test/test_session.c \
  lib/crc32c_soft.c lib/nl_math.c lib/nl_store.c lib/nl_disk.c lib/nl_session.c $N/src/*.c -o "$T/ts" || exit 1
declare -A P
job() { local n=$1; shift; timeout 110 "$@" > "$T/$n" 2>&1 & P[$n]=$!; }
job engine "$T/ts"
job websocket python3 test/ws_test.py
job fixed python3 test/compare.py 1 1 fixed
job follows python3 test/compare.py 2 1 follows
job broken python3 test/compare.py 3 1 broken
for s in 4 5 6 7; do job random$s python3 test/compare.py $s 2500 randomly; done
job fixed-memory python3 test/compare.py 1 1 fixed memory
job random-memory python3 test/compare.py 8 2500 randomly memory
for s in 1 2 3; do job disk$s python3 test/disk.py $s; done
for n in "${!P[@]}"; do wait ${P[$n]} && r=ok || { r=FAILED; F=1; }; echo "$r $n: $(head -c 1500 "$T/$n")"; done
rm -r "$T"; exit $F
