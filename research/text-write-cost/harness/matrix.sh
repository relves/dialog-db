#!/usr/bin/env bash
# Step 1: edit batches as facts or as assets. One command reproduces the
# results table:
#
#   research/text-write-cost/harness/matrix.sh [results dir]
#
# Downloads the two concurrent traces (checked against their SHA-256),
# builds the harness, runs every variant and save policy, and writes
# runs.jsonl and tables.md into the results directory.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)
results=${1:-$root/research/text-write-cost/results/$(date +%F)}
traces=${TRACES:-$root/target/editing-traces}
mkdir -p "$results" "$traces"

fetch() {
  local name=$1 sum=$2 file=$traces/$1.json.gz
  if [ ! -f "$file" ]; then
    curl -fsSL -o "$file" \
      "https://raw.githubusercontent.com/josephg/editing-traces/master/concurrent_traces/$name.json.gz"
  fi
  echo "$sum  $file" | sha256sum -c --quiet
}
fetch clownschool b53866c8ab53233755a7b6ad60698a66cad041607e95c07056b036f464240b94
fetch friendsforever c80f9ee71bb2f063d58d1db8513d60145f0f7e209f6c72c8600b22eee73a2769

(cd "$root" && cargo build --release -p dialog-soak --example text_write_cost)
bin=${CARGO_TARGET_DIR:-$root/target}/release/examples/text_write_cost
vault=$(mktemp -d)
trap 'rm -rf "$vault"' EXIT
out=$results/runs.jsonl
: > "$out"

run() {
  "$bin" --vault-dir "$vault" "$@" >> "$out"
  tail -n 1 "$out" | cut -c1-160
}

for variant in fact asset; do
  for replicas in 3 2; do
    for save in pause:5 pause:2; do
      run --trace "$traces/clownschool.json.gz" --variant "$variant" --save "$save" --replicas "$replicas"
    done
  done
  for save in every:100 every:1000; do
    run --trace "$traces/friendsforever.json.gz" --variant "$variant" --save "$save" --replicas 2
  done
done

python3 -I "$here/summarize.py" "$out" > "$results/tables.md"
cat "$results/tables.md"
