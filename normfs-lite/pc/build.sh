#!/bin/bash
# Builds the PC test server with all sanitizers. Run in WSL: bash pc/build.sh  -> ~/normfs-lite-ref/lite_server
set -e
cd "$(dirname "$0")/.."
N=third_party/normfs-0.7.10; Z=third_party/zstd-1.6.0/lib; D=../mesh-lite/third_party/mldsa-native-2.1.0/mldsa
O=${1:-$HOME/normfs-lite-ref/lite_server}; L=${REFDIR:-$HOME/normfs-lite-ref}
. pc/mbedtls.sh
# Libraries of others: once, optimised, without sanitizers
if [ ! -f "$L/libzstd-lite.a" ]; then
  t=$(mktemp -d); ls $Z/{common,compress,decompress}/*.c | xargs -P 8 -I{} sh -c 'gcc -O2 -DZSTD_LEGACY_SUPPORT=0 -DZSTD_DISABLE_ASM -DZSTD_NO_INTRINSICS -I'$Z' -c {} -o '$t'/$(basename {} .c).o'
  ar rcs "$L/libzstd-lite.a.new" $t/*.o; mv "$L/libzstd-lite.a.new" "$L/libzstd-lite.a"; rm -r "$t"
fi
[ -f "$L/mldsa.o" ] || gcc -O2 -include ../mesh-lite/lib/pq_config.h -I$D -c $D/mldsa_native.c -o "$L/mldsa.o"
W="-Wall -Wextra -Werror=implicit-function-declaration"
gcc -std=gnu17 -D_GNU_SOURCE -g -O1 -fsanitize=address,undefined -fno-sanitize-recover=undefined $W -DPATIENCE_MS=1500 -DRETRY_MS=300 -DSAVE_MS=300 -DNL_QUEUES=64 -DNL_PAGES=1024 -Ilib -I$N/include -I$N/gremlin -I$Z $MBI \
  pc/lite_server.c lib/*.c $N/src/*.c "$L/mldsa.o" "$L/libzstd-lite.a" $MBL -pthread -o "$O"
echo "built $O"
