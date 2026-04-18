# CS 553 Distributed Systems Simulation Pipeline: Technical Report

**Course:** CS 553 Distributed Systems, University of Illinois Chicago  
**UIN:** 652169334

---

## Table of Contents

1. [Design Decisions](#1-design-decisions)
2. [Message Protocol Design](#2-message-protocol-design)
3. [Edge Label Enforcement](#3-edge-label-enforcement)
4. [Traffic and PDF Handling](#4-traffic-and-pdf-handling)
5. [Algorithm Descriptions](#5-algorithm-descriptions)
6. [How Algorithms Plug into the Runtime](#6-how-algorithms-plug-into-the-runtime)
7. [Experiment Design](#7-experiment-design)
7.5 [Computation Initiation and Graph Intake](#75-computation-initiation-and-graph-intake)
8. [Metrics and Observability](#8-metrics-and-observability)

---

## 1. Design Decisions

### Multi-module architecture

The project is split into four sbt modules:

| Module | Depends On | Responsibility |
|---|---|---|
| `sim-core` | none | Graph model, graph generation, JSON serialization, PDF utilities |
| `sim-algorithms` | `sim-core` | `DistributedAlgorithm`, `NodeContext`, Echo, Peterson-Kearns |
| `sim-runtime-akka` | `sim-core`, `sim-algorithms` | Akka Classic runtime, config parsing, driver, metrics |
| `sim-cli` | `sim-runtime-akka` | Command-line entry point and override handling |

This keeps graph/domain code separate from the actor runtime and keeps the CLI thin.

### Why Akka Classic

Akka Classic is a course requirement and maps cleanly onto the simulation model:

- one actor per graph node
- mailbox-driven event handling
- simple timer support for periodic ticks
- direct `ActorRef` wiring for graph topology

### Why the runtime normalizes random graphs to bidirectional form

`GraphGenerator.generateErdosRenyi` produces directed edges. For simulation runs, the driver converts random graphs to `asUndirected` before wiring actors so that:

- Echo with Extinction runs on the undirected topology it expects
- reverse edge labels are explicit instead of being inferred implicitly at runtime
- inbound and outbound edge filtering can remain directional and still match the communication graph

### Why `CONTROL` is reserved for algorithm traffic

Algorithm messages always use the `CONTROL` channel. That keeps the control plane stable while still allowing experiments to restrict data-plane traffic such as `PING`, `GOSSIP`, `WORK`, and `ACK`.

---

## 2. Message Protocol Design

### `NodeActor.Msg`

The Akka runtime actor understands:

- `Init`
- `Envelope`
- `ExternalInput`
- `WorkItem`
- `GracefulStop`
- `GetCompletionStatus`
- internal `Tick`

### Envelope format

Inter-node delivery uses:

```scala
Envelope(from: Int, kind: String, payload: AlgorithmMessage)
```

Fields:

- `from`: sender node id
- `kind`: channel / message label, such as `CONTROL`, `PING`, `GOSSIP`, `WORK`, `ACK`
- `payload`: algorithm-level payload

`kind` is what the edge-label filter checks.

### Echo message hierarchy

Echo uses:

- `Wave(initiatorId, senderId)`
- `EchoReply(initiatorId, senderId)`
- `LeaderAnnouncement(leaderId)`

### Peterson-Kearns message hierarchy

Peterson-Kearns uses:

- `AppMessage(senderId, vectorTime, payload)`
- `TakeCheckpoint(nodeId)`
- `RollbackToken(failedNode, incarnation, vectorTime, rollbackSet, pass, changedInPass)`
- `FailureNotice(nodeId)`
- `RestartNotice(nodeId)`
- `RecoveryComplete(failedNode, incarnation)`

The rollback token now carries both:

- a dependency frontier (`vectorTime`)
- pass metadata (`pass`, `changedInPass`)

That allows multiple traversals until the rollback frontier stabilizes.

---

## 3. Edge Label Enforcement

### Directional filtering

Each node keeps two maps:

- inbound allowed labels per neighbor
- outbound allowed labels per neighbor

The runtime enforces both:

- inbound filtering in `NodeActor.handleEnvelope`
- outbound filtering in `NodeContextImpl.send`

This matters because the simulation now preserves directional restrictions instead of unioning them into one shared label set.

### Control plane vs data plane

- Algorithm traffic uses `CONTROL`
- Background traffic uses labels sampled from the configured `defaultPdf`

This means restrictive edge-label experiments mainly affect sampled traffic, while the algorithm control plane remains connected.

### Why `CONTROL` is always added

The graph generators always add `CONTROL` to every edge label set. Without that, the control plane could be partitioned by a data-plane experiment and the distributed algorithm would become uninterpretable.

---

## 4. Traffic and PDF Handling

### Configured traffic

Runtime traffic is driven by explicit HOCON probabilities:

```hocon
traffic {
  tickIntervalMs = 100
  defaultPdf = [
    { msg = "PING", p = 0.5 }
    { msg = "WORK", p = 0.5 }
  ]
}
```

Each tick:

1. the node samples a message label from the configured PDF
2. filters neighbors by outbound edge labels
3. picks one eligible neighbor
4. sends `TrafficPing(msgType)` inside an `Envelope`

### PDF families and per-node overrides

`sim-core` contains `PDFSampler` and `DistributionFamily`. Configs may request a
family explicitly:

```hocon
traffic {
  family   = "zipf"
  zipfSkew = 1.0
}
```

When set, the runtime asks `PDFSampler.buildPDF` to synthesise the distribution
over the non-`CONTROL` message types (ranked in `messages.types` order). If an
explicit `defaultPdf` table is also present it wins, which keeps legacy configs
bit-for-bit reproducible.

Configs can override the base PDF per node:

```hocon
traffic.perNode = [
  { node = 0, pdf = [ { msg = "WORK", p = 0.8 }, { msg = "PING", p = 0.2 } ] }
]
```

The driver resolves the PDF for each node as `perNode[id].getOrElse(basePdf)`
and threads it into the graph generator via a `pdfFor: Int => Map` selector.
Experiment 3 uses this to make nodes 0 and 1 emit mostly `WORK` traffic while
the rest of the graph follows a Zipf(1.0) distribution.

### Determinism

Determinism comes from:

- graph seed in `graph.seed`
- per-node traffic RNG seed derived from `graph.seed + nodeId`

Akka scheduling still introduces normal runtime nondeterminism in message ordering.

---

## 5. Algorithm Descriptions

### Echo with Extinction

Echo elects the maximum node id.

Per-node state includes:

- `currentWaveId`
- `parent`
- `expectedEchoes`
- `receivedEchoes`
- `decided`
- `electedLeader`

Flow:

1. initiators broadcast `Wave(myId, myId)`
2. stronger waves extinguish weaker waves
3. leaf nodes reply immediately with `EchoReply`
4. once the initiator of the surviving wave receives every echo, it broadcasts `LeaderAnnouncement`

Completion condition:

- `isComplete == true` once a leader has been decided on that node

#### System assumptions and how the implementation matches them

| Assumption of the algorithm | How the runtime honors it |
|---|---|
| Undirected, connected communication graph | `SimulationDriver.run` calls `asUndirected` on every random graph before actor wiring, and `GraphGenerator.connectGraph` bridges disjoint Erdős-Rényi components so weak connectivity is guaranteed |
| Asynchronous message passing (no synchronous rounds) | Akka Classic mailboxes deliver `Envelope` messages independently; no step-lock synchroniser is used |
| Reliable, loss-free channels | Local-JVM Akka delivery (provider = local); no probabilistic drop stage in the runtime |
| Multiple concurrent initiators are permitted | `initiators = "all"` is the default; each initiator independently launches its own wave and extinction picks the max id |
| Algorithm control traffic must not be blocked by data-plane label filters | `CONTROL` is automatically added to every generated edge label set; `NodeContextImpl.send` always uses `CONTROL` for algorithm messages |

### Peterson-Kearns rollback recovery

The Peterson-Kearns implementation models optimistic rollback recovery on a ring.

Per-node state includes:

- mutable vector clock
- checkpoint list
- optimistic message log
- ring successor
- active/completed recovery rounds

Normal operation:

1. on each tick, the node may checkpoint periodically
2. it sends an `AppMessage` to its ring successor
3. vector clocks advance on send and receive

Failure handling:

1. the failed node restores its latest checkpoint
2. it creates `RollbackToken(..., pass = 1, changedInPass = false)`
3. the token circulates around the ring
4. nodes detecting orphan or transitive dependency events roll back
5. when any node rolls back, it merges its restored vector clock into the token frontier and marks `changedInPass = true`
6. when the token returns to the failed node:
   - if `changedInPass == true`, another pass begins
   - otherwise recovery completes and `RecoveryComplete` is flooded

This gives the implementation the multi-pass stabilization behavior described in the protocol narrative.

Completion condition:

- `isComplete == true` when no recovery round is active and at least one recovery round has completed

#### System assumptions and how the implementation matches them

| Assumption of the algorithm | How the runtime honors it |
|---|---|
| Ring topology with well-defined successor per process | Experiment 2 sets `topology = "ring"`; `GraphGenerator.generateRing` produces bidirectional ring edges and `PetersonKearns.onInit` picks the ring successor as the neighbor with the smallest id strictly greater than the node's own id, wrapping to the smallest neighbor when the node holds the maximum id |
| Asynchronous channels with FIFO delivery | Akka Classic guarantees per-pair FIFO between a given sender/receiver and delivers asynchronously via mailboxes; no synchroniser is used |
| Fail-stop crash failures (no Byzantine behaviour) | The driver injects crashes through `ExternalInput("FAIL")` at configured timestamps; the node does not produce arbitrary output — it restores its last checkpoint and resumes |
| Vector clocks track causal dependencies | Each `NodeActor` keeps a mutable `vectorClock: Map[Int, Int]` that is incremented on every `AppMessage` send and merged on receive |
| Checkpoints are taken periodically and recorded locally | `onTick` triggers a checkpoint every `checkpointInterval` ticks; the checkpoint list is a `List[(incarnation, vectorClock)]` stored per process |
| Optimistic message logging (senders log messages they have sent) | Each process appends outbound `AppMessage`s to `messageLog`; on rollback the log is truncated past the safe checkpoint so orphan events are discarded |
| Failure detector triggers recovery at the failed process | The driver's `ExternalInput("FAIL")` is translated into a self-delivered `FailureNotice(nodeId)` at the failing actor, which plays the role of a perfect failure detector for that node: the failed process reacts by restoring its last checkpoint, incrementing its incarnation, and emitting the `RollbackToken` on the ring. Other processes learn of the failure implicitly when the token reaches them |
| Multi-pass rollback until dependency frontier stabilises | `RollbackToken` carries `pass` and `changedInPass`; when the token returns to the failed node with `changedInPass = true`, a new pass begins with the merged vector-time frontier; otherwise recovery terminates and `RecoveryComplete` is flooded |

Incarnation numbers guarantee that a second failure of the same process is treated as a new recovery round rather than a duplicate of the first, which is why experiment 2 sees two independent `RECOVERY COMPLETE` events (one for node 3 at t=5s and one for node 7 at t=15s).

---

## 6. How Algorithms Plug into the Runtime

### Runtime-facing trait

Algorithms implement:

```scala
trait DistributedAlgorithm:
  def name: String
  def onInit(ctx: NodeContext): Unit
  def onMessage(ctx: NodeContext, from: Int, msg: AlgorithmMessage): Unit
  def onTick(ctx: NodeContext): Unit
  def isComplete(ctx: NodeContext): Boolean
```

### `NodeContext`

Algorithms use:

```scala
trait NodeContext:
  def nodeId: Int
  def neighbors: Map[Int, ActorRef]
  def send(to: Int, msg: AlgorithmMessage): Unit
  def broadcast(msg: AlgorithmMessage): Unit
  def log(message: String): Unit
  def emitMetric(key: String, value: Double): Unit
```

This keeps algorithm code independent from actor internals such as timers and receive loops.

### Lifecycle

1. `SimulationDriver` creates one algorithm instance per node
2. `NodeActor` receives `Init`
3. `onInit` runs once
4. `onMessage` runs for each accepted `Envelope`
5. `onTick` runs on periodic ticks
6. the driver periodically polls `GetCompletionStatus`
7. the run stops early only when:
   - all nodes report completion, and
   - all scheduled failures have already fired

That prevents Peterson-Kearns runs from terminating after the first recovery when later failures are still scheduled.

---

## 7. Experiment Design

### Experiment 1: sparse random graph + Echo

- 20 nodes
- random topology with `p = 0.15`
- all nodes initiate
- edge labels restricted to `CONTROL` and `PING`

Expected behavior:

- Echo still converges because `CONTROL` remains available
- `GOSSIP`, `WORK`, and `ACK` traffic is filtered on restricted edges
- dropped-message counters increase because of traffic filtering

### Experiment 2: ring + Peterson-Kearns + failures

- 10-node ring
- failures at 5 seconds and 15 seconds
- periodic checkpointing on ticks
- rollback token may require multiple passes before stabilizing

Expected behavior:

- the failed node restores from its last checkpoint
- dependent nodes may roll back in one or more passes
- recovery completes twice, once for each injected failure

### Experiment 3: dense random graph + Echo

- 50 nodes
- random topology with `p = 0.4`
- edge labels restricted to `CONTROL`, `PING`, and `GOSSIP`

Expected behavior:

- Echo still converges on the `CONTROL` channel
- non-control traffic sees more drops than in the default experiment
- overall message volume is high because of the denser topology

---

## 7.5 Computation Initiation and Graph Intake

The simulator supports both computation-initiation mechanisms mandated by the
project spec:

- **Timer nodes**: every actor receives an internal `Tick` every
  `traffic.tickIntervalMs` milliseconds and may emit a sampled background
  message. Disable by setting the interval to `0`.
- **Input nodes**: the driver schedules `NodeActor.ExternalInput` deliveries
  from the optional `sim.externalInputs` list. Each entry names a target
  node, a delivery time, a kind label, and a free-form payload. Algorithms
  receive these as `ExternalStimulus(kind, payload)` in their `onMessage`
  hook (except for the reserved `"FAIL"` kind, which routes to the failure
  codepath). Experiment 1 exercises both mechanisms simultaneously.

Graphs can be produced by the generator *or* imported from a JSON artifact:

- `sim.graph.loadFrom = "output/graph-echo-extinction-50n.json"` replays a
  previously-written graph
- the CLI flag `--graph <path>` does the same from the command line

`GraphSerializer` is symmetric: anything it writes (`output/graph-*.json`)
can be read back verbatim, which gives graders a reproducible NetGameSim-style
artifact workflow without binding to a specific external generator.

## 8. Metrics and Observability

The runtime uses a single shared Dropwizard `MetricRegistry` wrapped by `MetricsCollector`.

Tracked categories include:

- per-node sent counters
- per-node received counters
- per-node dropped counters
- global sent / received / dropped counters
- algorithm-specific counters emitted through `NodeContext.emitMetric`

Examples:

- `node.<id>.sent.<label>`
- `node.<id>.received.<label>`
- `node.<id>.dropped.<label>`
- `algorithm.simulation.failure-injected-node-<id>`
- `node.<id>.echo.extinctions`
- `node.<id>.pk.checkpoints`

At shutdown the driver prints a human-readable summary to stdout.

---

This report now matches the code in the repository: the real HOCON schema, the current message names, directional edge filtering, periodic checkpointing in Peterson-Kearns, and the driver’s completion behavior.
