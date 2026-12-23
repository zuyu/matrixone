#!/bin/bash
# Benchmarks of tpch-next-batch-3 (design: proposals A, B, C). No product code is changed on this branch.
# Usage: [ZZ_LIKE=<file, one o_comment per line>] [THREADS="1 8"] [TP=<thirdparties/install>] ./zz_tpch_batch_3.sh
# The file for C: cut -d'|' -f9 orders.tbl | head -2000000 > o_comment_2m.txt
#             or: mysql ... -N -B -e 'select o_comment from tpch.orders limit 2000000' > o_comment_2m.txt
# Every test first checks that each variant gives main's answers, then times them in alternation and prints the
# process CPU per row (median and lowest of the rounds). The lines that decide are named at the end.
set -u
cd "$(dirname "$0")" || exit 1
TP=${TP:-$PWD/thirdparties/install}
export CGO_CFLAGS="-I$TP/include" CGO_LDFLAGS="-L$TP/lib -Wl,-rpath,$TP/lib"
export GOEXPERIMENT=${GOEXPERIMENT-simd}
run() { go test -count 1 -v "$@" 2>&1 | grep -v '^ld: \|^# \|^=== RUN\|^PASS$' | cut -c1-220; }
for th in ${THREADS:-1 8}; do
  echo "##### threads $th"
  echo "--- A: join-key filter test loop (decides: 'early' against 'main' in every case)"
  ZZ_LOOP=1 ZZ_ROWS=8388608 ZZ_ROUNDS=15 ZZ_THREADS=$th ZZ_CASES=q17,q8,q19,q22,q12,q2,q4,q3 run -run 'TestZZFilterLoop$' ./pkg/common/bloomfilter/
  echo "--- B: exact predicate passes (decides: 'one pass' against 'main', and the two 'Q12' lines)"
  ZZ_EXACT=1 ZZ_ROUNDS=9 ZZ_THREADS=$th run -run 'TestZZExactPasses$' ./pkg/objectio/
  if [ -n "${ZZ_LIKE:-}" ]; then
    echo "--- C: LIKE kernel (decides: 'onepass' against 'main')"
    ZZ_ROUNDS=9 ZZ_THREADS=$th run -run 'TestZZLikeKernel$' ./pkg/sql/plan/function/
    ZZ_PAT=green ZZ_ROUNDS=5 ZZ_THREADS=$th run -run 'TestZZLikeKernel$' ./pkg/sql/plan/function/
  else
    echo "--- C skipped: set ZZ_LIKE to a file with one o_comment per line (see the head of this script)"
  fi
done
cat <<'TXT'
##### How to read it (bars proposed in ~/.claude/state/designs/tpch-next-batch-3.md)
A: lines 'early'. Bar: with 8 threads no case slower than 'main' beyond the noise that 'earlymain' shows on the
   cases with runs (q2, q4, q3: there it runs main's code). Mac, 1 thread: -6 to -13% without runs, -7 to -20% with.
B: lines 'one pass' (Mac -51%) and 'Q12 range one pass, mode, s<c, c<r sparse' (Mac -46%). Bar: both at least -30%
   with 8 threads. The NEON lines are a later step, not the proposal.
C: line 'onepass' (Mac -38%). Bar: at least -25% with 1 and with 8 threads. 'neon' and 'area' are later steps.
TXT
