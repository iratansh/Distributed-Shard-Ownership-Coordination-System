#!/bin/zsh
# Runs the lease chaos test N times with fresh seeds and appends one summary line per run
# (grants, accepted writes, stale writes rejected by fencing, pauses, violations, faults) to
# $OUT_DIR/runs.tsv (default build/lease-chaos-runs). Needs Docker.
#
# Usage: scripts/lease-chaos-runs.sh [runs]     (default 10)
cd "$(dirname "$0")/.." || exit 1
out_dir=${OUT_DIR:-build/lease-chaos-runs}; mkdir -p "$out_dir"
out=$out_dir/runs.tsv
for i in $(seq 1 ${1:-10}); do
  seed=$(( RANDOM * 32768 + RANDOM ))
  ./gradlew --offline -q :chaos:integrationTest --rerun -Pchaos.seed=$seed \
      --tests 'dsoc.chaos.LeaseChaosIntegrationTest.leaseHoldersNeverOverlapAndTheFencedResourceNeverGoesBack' \
      > "$out_dir/last.log" 2>&1
  rc=$?
  r=chaos/build/chaos/lease-$seed/report.txt
  if [[ -f $r ]]; then
    line=$(sed -n 2,3p $r | tr '\n' ' ')
    faults=$(grep -o 'faults ([0-9]*)' $r)
  else line="no report"; faults=""; fi
  echo "$i\t$seed\texit=$rc\t$line\t$faults" >> $out
  if [[ $rc -eq 0 ]]; then
    rm -rf chaos/build/chaos/lease-$seed/n* 2>/dev/null   # node logs and data: large, not needed
  else
    cp "$out_dir/last.log" "$out_dir/failed-$seed.log"   # keep everything for a failed run
  fi
done
echo done >> $out
