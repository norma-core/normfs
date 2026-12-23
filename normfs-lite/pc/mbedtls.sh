# Sourced: builds mbedTLS once from the ESP-IDF sources. Sets MBI (include flags) and MBL (library).
MB=${MB:-/mnt/c/esp/esp-idf/components/mbedtls/mbedtls}; MBI="-I$MB/include"; MBL=${REFDIR:-$HOME/normfs-lite-ref}/libmbedcrypto.a
if [ ! -f "$MBL" ]; then
  t=$(mktemp -d); ls $MB/library/*.c | grep -vE '/(ssl|x509|net_|mps_|debug|pkcs7|psa_)' | xargs -P 8 -I{} sh -c 'gcc -O2 -I'$MB'/include -I'$MB'/library -c {} -o '$t'/$(basename {} .c).o 2>/dev/null || true'
  ar rcs "$MBL.new" $t/*.o; mv "$MBL.new" "$MBL"; rm -r "$t"
fi
