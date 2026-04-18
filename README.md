# CS 553 Distributed Systems Simulation Pipeline

**Course:** CS 553 Distributed Systems, University of Illinois Chicago  
**UIN:** 652169334

**DEMO** https://drive.google.com/file/d/1B8saK5Od-ios-QtYYVR0Chw2Gj2gwaT5/view?usp=sharing
## Overview
This project is a Scala 3 multi-module distributed-systems simulator built on **Akka Classic** actors. A simulation run:

1. Loads a HOCON config from `conf/`.
2. Generates a communication graph (`random` / Erdos-Renyi or `ring`).
3. Creates one `NodeActor` per graph node.
4. Runs a distributed algorithm on top of directional edge-label filtering.
5. Injects failures when configured.
6. Prints a Dropwizard-based metrics summary and writes the generated graph JSON to `output/`.

Implemented algorithms:

- **Echo with Extinction**: leader election using competing waves; the highest node id wins.
- **Peterson-Kearns Rollback Recovery**: optimistic recovery with vector clocks, periodic checkpoints, and a multi-pass rollback token on a ring.

## Prerequisites

| Dependency | Version |
|---|---|
| Java (JDK) | 11 or later |
| sbt | 1.9.7 or later |

The project uses **Dropwizard Metrics** for observability. Cinnamon support remains stubbed out in the build and config, but it is not required.

## Build
```bash
sbt compile
```

## Test
```bash
sbt test
```

## One-shot experiment run
For graders on a clean machine, the `scripts/` directory contains a single
command that compiles, runs all tests, executes all three experiments, and
demonstrates the graph-artifact replay:

```bash
# macOS / Linux / Git Bash on Windows
./scripts/run-experiments.sh

# Windows cmd / PowerShell
scripts\run-experiments.bat
```

## Run
Each experiment is driven by a config file in `conf/`.

```bash
# Default run
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf"

# Experiment 1: sparse random graph + Echo
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment1.conf"

# Experiment 2: ring + Peterson-Kearns + scheduled failures
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment2.conf"

# Experiment 3: dense random graph + Echo
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment3.conf"

# Useful CLI overrides
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf --algorithm peterson-kearns"
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf --nodes 50 --probability 0.4 --run 30"

# Replay a previously-generated graph JSON instead of regenerating.
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf --graph output/graph-echo-extinction-50n.json"
```

## Project Layout
```text
build.sbt
conf/
docs/
output/
project/
sim-algorithms/
sim-cli/
sim-core/
sim-runtime-akka/
```

### Module responsibilities

| Module | Responsibility |
|---|---|
| `sim-core` | Graph model, graph generation, JSON serialization, PDF utilities |
| `sim-algorithms` | `DistributedAlgorithm`, `NodeContext`, Echo, Peterson-Kearns |
| `sim-runtime-akka` | Typed config parsing, `NodeActor`, `SimulationDriver`, metrics, Akka resources |
| `sim-cli` | CLI entry point and config override handling |

## Actual Config Shape
The runtime expects the root key `sim`, not `simulation`.  Every block except
`externalInputs` and `traffic.perNode`/`traffic.family`/`graph.loadFrom` is
required; everything else is optional and has sensible defaults.

```hocon
sim {
  graph {
    nodeCount       = 20
    edgeProbability = 0.15
    seed            = 42
    ensureConnected = true
    topology        = "random"   # "random" or "ring"
    # loadFrom      = "output/graph-echo-extinction-50n.json"  # optional
  }

  messages.types = ["CONTROL", "PING", "GOSSIP", "WORK", "ACK"]

  edgeLabeling.default = ["CONTROL", "PING", "GOSSIP"]

  traffic {
    tickIntervalMs = 100

    # Distribution family: "custom" (use defaultPdf as-is), "uniform", or "zipf".
    # When omitted, defaults to "custom" for backward compatibility.
    family   = "custom"
    zipfSkew = 1.0

    defaultPdf = [
      { msg = "PING",   p = 0.40 }
      { msg = "GOSSIP", p = 0.40 }
      { msg = "WORK",   p = 0.20 }
    ]

    # Optional per-node PDF overrides.  Listed nodes use their override PDF
    # instead of defaultPdf/family -- useful for "hot node" experiments.
    perNode = [
      { node = 0, pdf = [ { msg = "WORK", p = 0.8 }, { msg = "PING", p = 0.2 } ] }
    ]
  }

  algorithm       = "echo-extinction"   # or "peterson-kearns"
  durationSeconds = 30
  initiators      = "all"               # or "0,3,7"

  failures {
    enabled   = false
    injectAt  = []
    failNodes = []
  }

  # Optional driver-scheduled stimuli for "input-node" computation initiation.
  # Each entry delivers an ExternalInput to the named node at atMillis.
  externalInputs = [
    { node = 0, atMillis = 1000, kind = "STIMULUS", payload = "start" }
  ]
}
```

### Computation-initiation mechanisms

The runtime supports both mechanisms listed in the project spec:

- **Timer nodes** emit messages every `traffic.tickIntervalMs` milliseconds
  (set to `0` to disable).  Each tick samples a label from the node's PDF and
  sends it to an eligible neighbor.
- **Input nodes** receive driver-injected events from `sim.externalInputs`.
  These are routed through `NodeActor.ExternalInput` and surface in algorithms
  as `ExternalStimulus(kind, payload)` messages delivered to `onMessage`.

### Graph artifact intake

The CLI flag `--graph <path>` (and the equivalent `sim.graph.loadFrom`
setting) causes the driver to skip its generator and deserialize a pre-built
`SimGraph` JSON.  Any file produced by `GraphSerializer.toFile` -- including
the artifacts written under `output/` by previous runs -- can be replayed.
This is the project's NetGameSim-style artifact intake: the graph is an
interchange format, not an implementation detail.

## Runtime Notes

- Random graphs are normalized to **bidirectional** communication before actor wiring so the Echo algorithm runs on an undirected topology.
- Edge labels are enforced **directionally**:
  - inbound checks happen in `NodeActor.handleEnvelope`
  - outbound checks happen in `NodeContextImpl.send`
- Algorithm messages always use the **`CONTROL`** channel.
- Background traffic uses the configured message labels such as `PING`, `GOSSIP`, `WORK`, and `ACK`.
- `CONTROL` is automatically added to generated edges so algorithm control traffic is never blocked by data-plane label restrictions.
- The driver can stop early once every node reports completion and all scheduled failures have already fired; otherwise it runs until `durationSeconds`.

## Experiments

- `experiment1.conf`: sparse random graph, Echo, restrictive data-plane labels. This mainly tests leader election plus traffic drops on filtered edges.
- `experiment2.conf`: ring topology, Peterson-Kearns, failures at 5s and 15s. This exercises checkpoint/rollback behavior across multiple recovery rounds.
- `experiment3.conf`: dense random graph, Echo, heavier traffic volume and more dropped non-control traffic.

## Outputs

- Generated graph JSON is written to `output/graph-<algorithm>-<nodeCount>n.json`
- Logs go to stdout via Logback
- Final metrics summary is printed on shutdown

## Notes on Observability
The active metrics backend is `io.dropwizard.metrics:metrics-core`. The codebase still contains commented Cinnamon build/config stubs for environments that have Lightbend commercial access.

## License
This repository is academic coursework for CS 553 at UIC and is not licensed for redistribution.
