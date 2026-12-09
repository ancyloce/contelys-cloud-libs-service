#!/usr/bin/env bash
# Checks the TLA+ model of event delivery (Delivery.tla) with TLC, for a subscription that starts
# from Kafka's offset (MC.cfg) and for one that keeps its position (MCKeepPosition.cfg).
#
#   bash tools/delivery-model/check.sh            checks both configurations; exit 0 when no rule breaks
#   bash tools/delivery-model/check.sh --mutants  also checks that each broken variant in mutants/
#                                                 breaks the rule it names
#
# It needs Java 11 or later. It downloads TLA+ tools at a pinned version into
# ${XDG_CACHE_HOME:-~/.cache}/tlaplus once and refuses a jar whose SHA-256 differs. TLC's output
# for each run goes to a temporary directory, which is printed when a run fails.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
version=1.7.4
sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
cache="${XDG_CACHE_HOME:-$HOME/.cache}/tlaplus"
jar="$cache/tla2tools-$version.jar"

if [[ ! -f "$jar" ]]; then
  mkdir -p "$cache"
  curl -fsSL -o "$jar.part" "https://github.com/tlaplus/tlaplus/releases/download/v$version/tla2tools.jar"
  mv "$jar.part" "$jar"
fi
if [[ "$(sha256sum "$jar" | cut -d' ' -f1)" != "$sha256" ]]; then
  echo "check.sh: $jar does not have the pinned SHA-256; delete it to download it again" >&2
  exit 2
fi

work="$(mktemp -d)"
failed=0

# tlc <dir> <cfg>: runs TLC on MC.tla in <dir> and leaves its output in <dir>/<cfg>.out.
tlc() {
  (cd "$1" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers auto -cleanup \
    -metadir "$1/states" -config "$2" MC.tla >"$1/$2.out" 2>&1) || true
}

for cfg in MC.cfg MCKeepPosition.cfg; do
  dir="$work/model"
  mkdir -p "$dir"
  cp "$here"/*.tla "$here"/*.cfg "$dir"/
  tlc "$dir" "$cfg"
  if grep -q 'Model checking completed. No error has been found.' "$dir/$cfg.out"; then
    states="$(grep -o '[0-9,]* distinct states found' "$dir/$cfg.out" | tail -1)"
    echo "pass  $cfg: no rule breaks ($states)"
  else
    echo "FAIL  $cfg: TLC found a broken rule or could not run; its output: $dir/$cfg.out"
    grep -E '^Error|is violated|Deadlock reached' "$dir/$cfg.out" | head -5 | sed 's/^/      /'
    failed=1
  fi
done

if [[ "${1:-}" == "--mutants" ]]; then
  for mutant in "$here"/mutants/*.sed; do
    name="$(basename "$mutant" .sed)"
    cfg="$(sed -n 's/^# config: //p' "$mutant")"
    rule="$(sed -n 's/^# rule: //p' "$mutant")"
    dir="$work/$name"
    mkdir -p "$dir"
    cp "$here"/*.tla "$here"/*.cfg "$dir"/
    sed -i -f "$mutant" "$dir/Delivery.tla"
    if cmp -s "$here/Delivery.tla" "$dir/Delivery.tla"; then
      echo "FAIL  mutant $name: its sed script no longer changes Delivery.tla"
      failed=1
      continue
    fi
    # Check the mutant against its one rule, so that the rule itself is seen to catch it.
    sed -i '/^INVARIANTS/,$d' "$dir/$cfg"
    if [[ "$rule" == "Progress" ]]; then
      expect='Deadlock reached'
    else
      printf 'INVARIANT %s\n' "$rule" >>"$dir/$cfg"
      expect="Invariant $rule is violated"
    fi
    tlc "$dir" "$cfg"
    if grep -q "$expect" "$dir/$cfg.out"; then
      echo "pass  mutant $name: $rule breaks, as it should"
    else
      echo "FAIL  mutant $name: $rule did not break; TLC's output: $dir/$cfg.out"
      failed=1
    fi
  done
fi

if [[ "$failed" == 0 ]]; then
  rm -rf "$work"
fi
exit "$failed"
