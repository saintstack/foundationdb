#!/bin/bash
# Runs TLC on every configuration in this directory and prints one verdict line per configuration (the state
# count is in the TLC output; run TLC directly to see it).
# Usage: TLA2TOOLS=/path/to/tla2tools.jar ./check.sh [config.cfg ...]
# The module for X.cfg or X_variant.cfg is X.tla. Each run is limited to TIMEOUT seconds (default 600).
TLA2TOOLS=${TLA2TOOLS:-$HOME/.cache/tlaplus/tla2tools.jar}
TIMEOUT=${TIMEOUT:-600}
cd "$(dirname "$0")"
META=$(mktemp -d)
cfgs=("$@"); [ ${#cfgs[@]} -eq 0 ] && cfgs=(*.cfg)
for cfg in "${cfgs[@]}"; do
  mod=${cfg%%_*}; mod=${mod%.cfg}
  out=$(timeout "$TIMEOUT" java -XX:+UseParallelGC -cp "$TLA2TOOLS" tlc2.TLC -workers 1 -deadlock -metadir "$META/$cfg" -config "$cfg" "$mod.tla" 2>&1)
  rc=$?
  if [ $rc -eq 124 ]; then verdict="TIMEOUT after ${TIMEOUT}s"
  elif echo "$out" | grep -q "No error has been found"; then verdict="PASS"
  elif echo "$out" | grep -q "Temporal properties were violated"; then verdict="VIOLATED (temporal property)"
  elif echo "$out" | grep -q "is violated"; then verdict="VIOLATED ($(echo "$out" | grep -m1 'is violated' | sed 's/^Error: //'))"
  elif echo "$out" | grep -q "Deadlock reached"; then verdict="DEADLOCK"
  else verdict="ERROR ($(echo "$out" | grep -m1 -i 'error' | cut -c1-100))"; fi
  printf "%-42s %s\n" "$cfg" "$verdict"
done
rm -rf "$META"
