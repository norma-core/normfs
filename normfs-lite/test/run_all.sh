#!/bin/bash
# All PC tests, in parallel, in about a minute. Run in WSL: bash test/run_all.sh
cd "$(dirname "$0")/.." && bash pc/build.sh 2>&1 | grep -E 'error|built' || exit 1
N=third_party/normfs-0.7.10; Z=third_party/zstd-1.6.0/lib; L=${REFDIR:-$HOME/normfs-lite-ref}; . pc/mbedtls.sh; T=$(mktemp -d); F=0
gcc -std=gnu17 -g -O1 -fsanitize=address,undefined -fno-sanitize-recover=undefined -w -Ilib -I$N/include -I$Z $MBI -I$N/gremlin test/test_session.c \
  lib/crc32c_soft.c lib/nl_math.c lib/nl_store.c lib/nl_disk.c lib/nl_pack.c lib/nl_crypto.c lib/nl_session.c $N/src/*.c $L/libzstd-lite.a $MBL -o "$T/ts" || exit 1
gcc -g -O1 -fsanitize=address,undefined -fno-sanitize-recover=undefined -Ilib $MBI test/test_crypto.c lib/nl_crypto.c lib/nl_math.c $MBL -o "$T/tc" || exit 1
# Runs the code of the real NormFS over our store files
C=$HOME/store-checker; mkdir -p $C; cp -ru test/checker/. $C/; (cd $C && cargo build --release --offline -q) || (cd $C && cargo build --release -q) || exit 1
declare -A P
job() { local n=$1; shift; timeout 110 "$@" > "$T/$n" 2>&1 & P[$n]=$!; }
job engine "$T/ts"
job websocket python3 test/ws_test.py
job silent python3 test/silent.py
job fixed python3 test/compare.py 1 1 fixed
job follows python3 test/compare.py 2 1 follows
job broken python3 test/compare.py 3 1 broken
for s in 4 5 6 7; do job random$s python3 test/compare.py $s 2500 randomly; done
job fixed-memory python3 test/compare.py 1 1 fixed memory
job random-memory python3 test/compare.py 8 2500 randomly memory
for s in 1 2 3; do job disk$s python3 test/disk.py $s; done
for s in 1 2; do job full$s python3 test/full.py $((s + 18)); done
# Small records gathered before they are written, as on the board
job disk4-gather env GATHER=60 python3 test/disk.py 4; job full3-gather env GATHER=60 python3 test/full.py 21; job random9-gather env GATHER=60 python3 test/compare.py 9 2500 randomly
job s3 python3 test/s3.py 22; job keys python3 test/test_crypto.py "$T/tc"
for s in 1 2 3 4 5 6 7; do job store$s python3 test/store.py $((s + 9)) $s; done
for n in "${!P[@]}"; do wait ${P[$n]} && r=ok || { r=FAILED; F=1; }; echo "$r $n: $(head -c 1500 "$T/$n")"; done
rm -r "$T"; exit $F
