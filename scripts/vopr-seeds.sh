#!/usr/bin/env bash
# Replays every regression seed in src/vopr/seeds, several at a time, and fails
# unless each one passes within its time.
#
#   scripts/vopr-seeds.sh
#
# Run from the repository root, with the VOPR built. Env: VOPR (default
# ./zig-out/bin/vopr), JOBS (default one a core), SEED_TIMEOUT (default 300 s).
set -uo pipefail

VOPR=${VOPR:-./zig-out/bin/vopr}
SEED_TIMEOUT=${SEED_TIMEOUT:-300}
SEEDS=src/vopr/seeds

# One seed: its log and its result in $WORK are its own. What failed is printed
# at once, so it is there even if the job runs out of time.
replay() {
  local seed=$1 name groups rc
  name=$(basename "$seed")
  echo "start $name"
  # A scenario doesn't record --groups: the seed's undos row brings it, and
  # only it. The row's other flags are in the scenario.
  groups=$(awk -F'\t' -v f="$name" '$1 == f { n = split($3, t, " "); for (i = 1; i <= n; i++) if (t[i] ~ /^--groups=/) print t[i] }' "$SEEDS/undos.tsv") || return 1
  SECONDS=0
  timeout "$SEED_TIMEOUT" "$VOPR" --scenario-in="$seed" $groups > "$WORK/$name.log" 2>&1
  rc=$?
  if [ "$rc" = 0 ]; then
    echo "ok    $name ($SECONDS s)"
    touch "$WORK/$name.ok"
    return 0
  fi
  local why="exit $rc"
  [ "$rc" = 124 ] && why="out of time"
  { echo "last lines of $name:"; tail -40 "$WORK/$name.log"; echo "::error::$seed failed ($why, $SECONDS s)"; } > "$WORK/$name.said"
  cat "$WORK/$name.said"
}

if [ "${1:-}" = --one ]; then replay "$2"; exit 0; fi

shopt -s nullglob
seeds=("$SEEDS"/*.json)
[ ${#seeds[@]} -gt 0 ] || { echo "::error::no regression seeds found"; exit 1; }
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vopr-seeds.XXXXXX") || exit 1
export WORK
jobs=${JOBS:-$(getconf _NPROCESSORS_ONLN)}

echo "${#seeds[@]} seeds, $jobs at a time, logs in $WORK"
printf '%s\0' "${seeds[@]}" | xargs -0 -n 1 -P "$jobs" "${BASH_SOURCE[0]}" --one
rc=$?

# Judged by what each seed left, not by exit codes that came through xargs: one
# that never ran or never ended left nothing, and failed.
failed=()
for seed in "${seeds[@]}"; do
  [ -e "$WORK/$(basename "$seed").ok" ] || failed+=("$(basename "$seed")")
done
if [ ${#failed[@]} -gt 0 ]; then
  echo "::error::${#failed[@]} of ${#seeds[@]} seeds didn't pass: ${failed[*]}"; exit 1
fi
[ "$rc" = 0 ] || { echo "::error::xargs ended with $rc"; exit 1; }
echo "all ${#seeds[@]} seeds passed in $SECONDS s"
