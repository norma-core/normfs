#!/bin/bash
# Proves lib/nl_math.c in the Frama-C container; every goal must be proved.
# docker run --rm -v <project>:/w:ro frama-c-wp:32.1 bash /w/verify/run.sh
cp /w/lib/nl_math.* /tmp && cd /tmp || exit 1
timeout 160 frama-c -wp -wp-rte -warn-unsigned-overflow -machdep x86_32 -wp-prover alt-ergo,z3 -wp-timeout 20 -wp-par 8 nl_math.c > out.txt 2>&1
grep -E 'Timeout\]|Failed|Unknown|User Error|Proved goals' out.txt
grep -E 'Proved goals' out.txt | awk '{exit !($4 == $6 && $4 > 0)}' && echo "ALL PROVED" || { echo "NOT ALL PROVED"; exit 1; }
