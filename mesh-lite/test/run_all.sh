#!/bin/bash
# Runs in Linux. Needs mbedTLS sources (from ESP-IDF) and the AWS-LC that cargo built for normfs-server.
set -e
cd "$(dirname "$0")/.."; B=${B:-$HOME/mesh-lite-build}; mkdir -p "$B/obj"
MB=${MB:-/mnt/c/esp/esp-idf/components/mbedtls/mbedtls}; R=${R:-$HOME/normfs-lite-ref/normfs-0.7.10/target/release/build}
AWS=$(ls "$R"/aws-lc-sys*/*/out/libaws_lc_*_crypto.a "$R"/aws-lc-sys*/out/libaws_lc_*_crypto.a 2>/dev/null | head -1); V=$(basename "$AWS" | sed 's/^lib//; s/_crypto.a//')
SYS=$(ls -d "$HOME"/.cargo/registry/src/*/aws-lc-sys-$(echo "${V#aws_lc_}" | tr _ .) | head -1)
N=third_party/ncmesh-0.3.1; K=third_party/mlkem-native-2.1.0/mlkem; D=third_party/mldsa-native-2.1.0/mldsa
I="-I$N/include -I$N -I$MB/include -I$K -I$D -Ilib -include lib/pq_config.h"; SAN="-g -O1 -fsanitize=address,undefined -fno-sanitize-recover=all"
if [ ! -f "$B/libmb.a" ]; then rm -rf "$B/mb"; mkdir -p "$B/mb"; for f in sha512 chachapoly chacha20 poly1305 constant_time platform_util platform; do gcc -O2 -I$MB/include -I$MB/library -c "$MB/library/$f.c" -o "$B/mb/$f.o" & done; wait; ar rcs "$B/libmb.a" "$B"/mb/*.o; fi
rm -f "$B"/obj/*.o; p=()
for f in $N/src/*.c lib/*.c; do gcc -std=gnu17 -Wall -Wextra $SAN $I -c $f -o "$B/obj/$(basename $f .c).o" & p+=($!); done
gcc $SAN $I -c $K/mlkem_native.c -o "$B/obj/kem.o" & p+=($!); gcc $SAN $I -c $D/mldsa_native.c -o "$B/obj/dsa.o" & p+=($!)
gcc -O2 $I -I"$SYS/generated-include" -I"$SYS/aws-lc/include" -I"$SYS/include" -DBORINGSSL_PREFIX=$V -c "${NCMESH:-$HOME/ncmesh-src}/src/backend_awslc.c" -o "$B/aws0.o" & p+=($!)
for x in "${p[@]}"; do wait $x; done
nm "$B/aws0.o" | awk '$2=="T" && $3 ~ /^mesh_crypto_/ {print $3" aws_"substr($3,13)}' > "$B/names"; objcopy --redefine-syms="$B/names" "$B/aws0.o" "$B/aws.o"
gcc $SAN $I $N/tests/test_mesh.c "$B"/obj/*.o "$B/libmb.a" -o "$B/test_mesh" & a=$!
gcc $SAN $I pc/mesh_relay.c "$B"/obj/*.o "$B/libmb.a" -o "$B/mesh_relay"
gcc $SAN $I pc/relay_probe.c "$B"/obj/*.o "$B/libmb.a" -o "$B/relay_probe"
gcc $SAN $I pc/mesh_server.c "$B"/obj/*.o "$B/libmb.a" -lpthread -Wl,--wrap=mesh_initiator_start,--wrap=mesh_initiator_m2 -o "$B/mesh_server"
gcc $SAN $I test/test_backend.c "$B"/obj/*.o "$B/aws.o" "$B/libmb.a" "$AWS" -lpthread -o "$B/test_backend" & b=$!
wait $a; wait $b
( "$B/test_mesh" && echo "ok ncmesh's own tests" ) & a=$!; ( "$B/test_backend" ${1:-600} && echo "ok same as AWS-LC" ) & b=$!
wait $a; wait $b
