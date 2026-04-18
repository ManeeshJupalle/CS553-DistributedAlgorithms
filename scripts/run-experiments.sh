#!/usr/bin/env bash
# =============================================================================
# run-experiments.sh -- Reproducible experiment runner for CS 553 project.
#
# Executes the full test suite followed by all three experiment configurations
# and the graph-artifact replay.  Designed for a clean machine with only
# Java 11+ and sbt 1.9.7+ installed.
#
# Usage:
#   ./scripts/run-experiments.sh
#
# Each experiment is given a short, demo-friendly duration so the whole script
# completes in under two minutes.  To run with the default (longer) durations
# from the HOCON files, drop the `--run <seconds>` overrides.
# =============================================================================

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

section() {
  echo
  echo "============================================================"
  echo "  $1"
  echo "============================================================"
  echo
}

section "1/5 Compile + test suite (47 ScalaTest specs)"
sbt -batch "clean;compile;test"

section "2/5 Experiment 1 -- Echo + input-node stimuli (8s)"
sbt -batch "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment1.conf --run 8"

section "3/5 Experiment 2 -- Peterson-Kearns ring + crashes (20s)"
sbt -batch "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment2.conf --run 20"

section "4/5 Experiment 3 -- Zipf + per-node PDF overrides (8s)"
sbt -batch "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment3.conf --run 8"

section "5/5 Graph artifact replay -- --graph loads pre-built JSON"
sbt -batch "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf --graph output/graph-echo-extinction-10n.json --run 5"

echo
echo "All experiments completed."
