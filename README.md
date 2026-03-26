# CS 553 -- Distributed Systems Simulation Pipeline

**Course:** CS 553 Distributed Systems, University of Illinois Chicago
**UIN:** 652169334

---

## Description

A distributed systems simulation pipeline built in **Scala 3** using **Akka Classic** actors. The pipeline generates random graphs (Erdos-Renyi or ring topologies), turns each node into an independent actor, and runs distributed algorithms while background traffic is governed by per-node probability distributions (Uniform or Zipf).

Two algorithms are implemented and evaluated:

1. **Echo Algorithm with Extinction** -- a wave-based leader election protocol that elects the node with the highest unique identifier.
2. **Peterson-Kearns Rollback Recovery** -- an optimistic recovery protocol that uses vector clocks, checkpointing, and a rollback token circulated on a ring to detect and recover from process failures.

---

## Prerequisites

| Dependency | Version |
|---|---|
| Java (JDK) | 11 or later |
| sbt | 1.9.7 or later |

No Lightbend Cinnamon subscription is needed. The project uses **Dropwizard Metrics** as a free, open-source fallback for telemetry and observability.

---

## Build

```bash
sbt compile
```

---

## Test

```bash
sbt test
```

---

## Run

Each experiment is driven by a HOCON configuration file located in `conf/`.

```bash
# Default experiment
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf"

# Experiment 1: Echo with Extinction on sparse graph (20 nodes, p=0.15)
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment1.conf"

# Experiment 2: Peterson-Kearns on ring with failure injection (10 nodes)
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment2.conf"

# Experiment 3: Echo with Extinction on dense graph (50 nodes, p=0.4)
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment3.conf"

# Override algorithm from command line
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf --algorithm peterson-kearns"

# Override duration
sbt "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf --run 30"
```

---

## Project Structure

```
cs 553 project/
  build.sbt                  Root multi-module build definition
  conf/                      HOCON configuration files for experiments
  sim-core/                  Graph model, PDF sampling, edge labels, config parsing
  sim-algorithms/            Algorithm trait and implementations
                               - Echo with Extinction (leader election)
                               - Peterson-Kearns Rollback Recovery
  sim-runtime-akka/          Akka Classic actor runtime
                               - NodeActor, SimulationDriver
                               - Envelope routing and edge-label enforcement
                               - Dropwizard Metrics integration
  sim-cli/                   Command-line entry point (SimMain)
  project/                   sbt build metadata and plugins
  docs/                      Technical report and supplementary documentation
```

### Module Responsibilities

| Module | Purpose |
|---|---|
| **sim-core** | Pure domain model. Defines the graph data structure, edge labels, probability distributions (Uniform, Zipf), configuration parsing, and the `DistributedAlgorithm` / `NodeContext` traits that algorithms implement against. Contains no Akka dependency. |
| **sim-algorithms** | Concrete algorithm implementations. Each algorithm extends `DistributedAlgorithm` and interacts with the runtime exclusively through the `NodeContext` bridge. |
| **sim-runtime-akka** | The Akka Classic actor layer. `NodeActor` wraps each graph node, manages envelope routing, enforces edge-label filtering, generates background traffic from the configured PDF, and reports Dropwizard metrics. `SimulationDriver` orchestrates the full lifecycle. |
| **sim-cli** | Thin entry point. Parses command-line arguments, loads the HOCON config, and delegates to `SimulationDriver`. |

---

## Configuration Format

All experiments are configured via HOCON files. A typical config contains the following sections:

```hocon
simulation {

  # --- Graph topology ---
  graph {
    type = "erdos-renyi"    # "erdos-renyi" or "ring"
    nodes = 20
    probability = 0.15      # edge probability (Erdos-Renyi only)
    seed = 42               # RNG seed for deterministic graph generation
  }

  # --- Message types available in the simulation ---
  messages = ["CONTROL", "DATA", "ALGORITHM"]

  # --- Per-edge label restrictions ---
  edgeLabeling {
    # Map from "srcId-dstId" to list of allowed labels.
    # Edges not listed here default to all labels.
    # CONTROL is always added automatically.
    overrides {
      "0-1" = ["DATA"]
      "1-2" = ["ALGORITHM"]
    }
  }

  # --- Background traffic ---
  traffic {
    distribution = "zipf"   # "uniform" or "zipf"
    skew = 1.0              # Zipf skew parameter (ignored for uniform)
    seed = 123              # RNG seed for traffic generation
    intervalMs = 500        # Milliseconds between traffic ticks
  }

  # --- Algorithm selection ---
  algorithm {
    name = "echo-extinction"  # "echo-extinction" or "peterson-kearns"
  }

  # --- Failure injection (Peterson-Kearns only) ---
  failures {
    enabled = true
    targets = [3, 7]        # Node IDs to fail
    afterMs = 5000           # Inject failure after this delay
  }

  # --- Simulation duration ---
  runSeconds = 20
}
```

### Configuration Sections

- **graph**: Topology type, node count, edge probability (for Erdos-Renyi), and a seed for reproducibility.
- **messages**: The set of message labels available in the simulation.
- **edgeLabeling**: Per-edge overrides restricting which labels may traverse specific edges. The CONTROL label is always added to every edge regardless of the override.
- **traffic**: Background traffic distribution (Uniform or Zipf), its parameters, and the tick interval.
- **algorithm**: Which distributed algorithm to run.
- **failures**: Optional failure injection parameters for Peterson-Kearns experiments.

---

## Algorithm Descriptions

### Echo Algorithm with Extinction (Leader Election)

The Echo Algorithm with Extinction elects the node with the highest unique identifier in an undirected connected graph.

**How it works:**

1. **Initiation.** Every node starts a wave by broadcasting an `EchoExplore` message carrying its own ID to all neighbors.
2. **Wave propagation.** When a node receives an `EchoExplore` with a candidate ID higher than the highest it has seen, it adopts that ID and forwards the explore message to all neighbors except the sender (the new parent for that wave).
3. **Extinction rule.** If a node receives an `EchoExplore` with a candidate ID lower than or equal to the highest it has seen, it discards the message. This prunes losing waves.
4. **Echo convergence.** Once a node has received replies (echo messages) from all neighbors for the highest-ID wave, it sends an `EchoEcho` back to its parent. When the initiator of the winning wave receives echoes from all its neighbors, it knows it has won.
5. **Leader announcement.** The winner broadcasts a `LeaderAnnounce` message to inform all nodes of the elected leader.

**System assumptions:**

- Undirected connected graph
- Unique node identifiers
- Asynchronous communication
- Reliable message delivery (no message loss)

**Complexity:** O(n * E) messages in the worst case, where n is the number of nodes and E is the number of edges.

---

### Peterson-Kearns Rollback Recovery

Peterson-Kearns is an optimistic recovery protocol for distributed systems that may experience process failures.

**How it works:**

1. **Vector clocks.** Each node maintains a vector clock that is updated on every send and receive event, establishing a causal ordering of events.
2. **Checkpointing.** Nodes periodically save their state to stable storage (simulated in-memory). Each checkpoint records the node's local state and its current vector clock.
3. **Optimistic logging.** Messages are logged optimistically -- the receiver logs incoming messages but does not force the sender to coordinate. This avoids synchronization overhead during normal operation.
4. **Failure detection.** When a node fails (simulated), its failure is detected by the runtime.
5. **Rollback token.** A rollback token is circulated around the ring. The token carries dependency information that allows each node to determine whether it has any orphan events -- events that causally depend on events at the failed node that occurred after its last checkpoint.
6. **Orphan detection.** A node compares its vector clock against the dependency information in the rollback token. If it detects orphan events, it rolls back to its most recent consistent checkpoint.
7. **Transitive dependency checking.** The rollback token accumulates dependency information as it traverses the ring, ensuring that transitive dependencies (chains of causal dependence through multiple nodes) are detected and resolved.

**System assumptions:**

- Ring topology
- Vector clocks for causal ordering
- Stable storage for checkpoints (simulated in-memory)
- Process failures (simulated via failure injection)

---

## Design Decisions

### Why Akka Classic

Akka Classic actors are a **project requirement** for CS 553. The Classic API provides a straightforward actor model where each actor has an `untyped` receive block, which maps naturally to the simulation's need for each node to handle a heterogeneous set of message types (algorithm messages, traffic messages, control messages).

### Why Scala 3

Scala 3 is a **project requirement**. The project takes advantage of Scala 3 features including enum types for edge labels, extension methods, and union types where appropriate.

### Why Multi-Module Build

The four-module structure (`sim-core`, `sim-algorithms`, `sim-runtime-akka`, `sim-cli`) enforces a strict separation of concerns:

- The algorithm implementations never import Akka, ensuring they are testable with mock `NodeContext` instances.
- The graph model and PDF sampling logic live in `sim-core` with zero external dependencies beyond the Scala standard library.
- The Akka runtime is isolated in its own module so that a future migration to a different actor framework would not require changes to algorithm code.

### Why Dropwizard Metrics Instead of Cinnamon

Lightbend Cinnamon requires a **commercial subscription**. Dropwizard Metrics provides equivalent counter, histogram, and timer functionality under an open-source Apache 2.0 license, making the project buildable and runnable without any proprietary dependencies.

### Why upickle for JSON

upickle has **native Scala 3 support** with compile-time derivation of readers and writers. It avoids the runtime-reflection overhead of older JSON libraries and produces clean, minimal JSON output for metrics snapshots and state dumps.

### Edge-Label Enforcement Strategy

Edge labels are enforced at both the **inbound** and **outbound** boundaries of each node:

- **Outbound:** `NodeContextImpl.send` checks the `allowedOnEdge` map before dispatching a message. Messages with disallowed labels are silently dropped and counted as `droppedOutbound`.
- **Inbound:** `NodeActor.handleEnvelope` performs a second check on arrival. This guards against direct actor references bypassing the `NodeContext`.
- **CONTROL is always allowed:** The CONTROL label is automatically added to every edge's allowed set during graph construction, ensuring that algorithm control messages are never blocked.

### Determinism via Configurable Seeds

Both graph generation and traffic sampling accept an explicit RNG seed in the configuration. Running the same config twice produces identical graphs, identical traffic patterns, and (in the absence of OS-level scheduling nondeterminism) identical algorithm executions. This makes experiments reproducible and debuggable.

---

## Cinnamon / Telemetry

The project includes Cinnamon configuration stubs in `conf/` and build references in `build.sbt`, but they are **commented out** by default. The active telemetry backend is **Dropwizard Metrics**, which provides:

- Per-node message counters (sent, received, dropped)
- Global aggregate counters
- Algorithm-specific event counters
- Histograms for message latency
- A summary report printed to stdout on simulation shutdown

### Enabling Cinnamon (if a Lightbend subscription is available)

1. Uncomment the Cinnamon plugin in `project/plugins.sbt`.
2. Uncomment the Cinnamon dependencies in `build.sbt` under the `sim-runtime-akka` module.
3. Uncomment the Cinnamon configuration block in the HOCON config files under `conf/`.
4. Add your Lightbend credentials to `~/.lightbend/commercial.credentials`.
5. Rebuild with `sbt compile`. Cinnamon will automatically instrument Akka actors and export metrics to the configured backend (Prometheus, Datadog, or console).

When Cinnamon is active, Dropwizard Metrics continues to run alongside it. The two systems collect independent metric sets and do not conflict.

---

## License

This project is academic coursework for CS 553 at the University of Illinois Chicago. It is not licensed for redistribution.
