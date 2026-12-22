#!/bin/bash
# Builds the PC test server with all sanitizers. Run in WSL: bash pc/build.sh  -> ~/normfs-lite-ref/lite_server
set -e
cd "$(dirname "$0")/.."
N=third_party/normfs-0.4.12
O=${1:-$HOME/normfs-lite-ref/lite_server}
W="-Wall -Wextra -Werror=implicit-function-declaration"
gcc -std=gnu17 -g -O1 -fsanitize=address,undefined -fno-sanitize-recover=undefined $W -DNL_QUEUES=64 -DNL_PAGES=1024 -Ilib -I$N/include -I$N/gremlin \
  pc/lite_server.c lib/*.c $N/src/*.c -o "$O"
echo "built $O"
