# CS 553 -- Distributed Systems Simulation Pipeline: Technical Report

**Course:** CS 553 Distributed Systems, University of Illinois Chicago
**UIN:** 652169334

---

## Table of Contents

1. [Design Decisions](#1-design-decisions)
2. [Message Protocol Design](#2-message-protocol-design)
3. [Edge Label Enforcement](#3-edge-label-enforcement)
4. [PDF Sampling](#4-pdf-sampling)
5. [Algorithm Descriptions](#5-algorithm-descriptions)
6. [How Algorithms Plug into the Runtime](#6-how-algorithms-plug-into-the-runtime)
7. [Experiment Design](#7-experiment-design)
8. [Metrics and Observability](#8-metrics-and-observability)

---

## 1. Design Decisions

### Multi-Module Architecture

The project is organized into four sbt modules:

| Module | Depends On | Key Responsibility |
|---|---|---|
| `sim-core` | (none) | Graph model, edge labels, PDF distributions, config parsing, algorithm/context traits |
| `sim-algorithms` | `sim-core` | Concrete algorithm implementations (Echo with Extinction, Peterson-Kearns) |
| `sim-runtime-akka` | `sim-core`, `sim-algorithms` | Akka Classic actor runtime, envelope routing, metrics |
| `sim-cli` | `sim-runtime-akka` | CLI entry point and argument parsing |

**Rationale.** This layering enforces a strict dependency rule: algorithms depend only on abstract traits defined in `sim-core` and never import Akka. This means algorithm logic can be unit-tested with a mock `NodeContext` implementation -- no actor system required. The graph model, probability distributions, and configuration parsing are similarly isolated, making them independently testable and reusable.

### Plugin-Based Algorithm Interface

Algorithms implement the `DistributedAlgorithm` trait defined in `sim-core`. The runtime discovers and instantiates algorithms by name (a string in the config file), and interacts with them through a fixed lifecycle interface. Adding a new algorithm requires:

1. Creating a new class that extends `DistributedAlgorithm` in `sim-algorithms`.
2. Registering its name in the algorithm factory.

No changes to the runtime, actor system, or CLI are needed. This plugin architecture keeps algorithm development decoupled from infrastructure concerns.

### Separation of Graph Model from Runtime

The graph data structure (nodes, edges, adjacency, edge labels) is a pure data model in `sim-core`. It has no knowledge of actors, messages, or scheduling. The runtime in `sim-runtime-akka` reads the graph, creates one actor per node, and wires up actor references according to the adjacency list. This separation means the same graph model could be used with a different runtime (e.g., a single-threaded simulator for debugging, or a distributed deployment across JVMs).

### Choice of Akka Classic over Typed

Akka Classic is a project requirement for CS 553. Beyond the requirement, Classic's untyped receive blocks are a natural fit for this simulation: each node must handle a heterogeneous mix of message types (algorithm-specific messages, background traffic, control signals, metric queries). In Akka Typed, this would require defining a union message type or using message adapters, adding complexity without clear benefit for this use case.

Classic's `context.actorSelection` and `ActorRef` passing also simplify the dynamic topology setup: the `SimulationDriver` creates all node actors, then sends each one its neighbor list as `ActorRef` values. In Typed, this wiring would require more ceremony.

---

## 2. Message Protocol Design

### Sealed Trait Hierarchies

The message protocol is organized into three sealed trait hierarchies:

**`NodeActor.Msg`** -- the top-level message type received by `NodeActor`:

- `Envelope` -- wraps an algorithm or traffic message with metadata (source node ID, edge label, timestamp).
- `Tick` -- periodic timer signal that triggers background traffic generation and algorithm ticks.
- `Initialize` -- carries the node's neighbor map (`Map[Int, ActorRef]`), its allowed edge labels, and the algorithm instance.
- `Shutdown` -- signals the node to stop and report final metrics.
- `GetStatus` -- diagnostic query for the node's current state.

**`EchoMsg`** -- messages specific to the Echo with Extinction algorithm:

- `EchoExplore(candidateId: Int)` -- wave exploration carrying a candidate leader ID.
- `EchoEcho(candidateId: Int)` -- echo reply confirming convergence for a candidate.
- `LeaderAnnounce(leaderId: Int)` -- final announcement of the elected leader.

**`PKMsg`** -- messages specific to Peterson-Kearns Rollback Recovery:

- `PKData(payload: Array[Byte], vectorClock: VectorClock, senderId: Int)` -- application data with causal metadata.
- `PKCheckpointRequest` -- instructs a node to take a checkpoint.
- `PKRollbackToken(failedNode: Int, dependencies: Map[Int, VectorClock])` -- token circulated on the ring carrying rollback dependency information.
- `PKRollbackComplete(nodeId: Int)` -- acknowledgment that a node has completed its rollback.

### Why Envelopes Carry Edge-Label Metadata

Every message between nodes is wrapped in an `Envelope` that includes:

- `from`: the sender's node ID
- `label`: the edge label (e.g., CONTROL, DATA, ALGORITHM)
- `payload`: the actual message content
- `timestamp`: a logical timestamp for ordering

The edge label in the envelope serves two purposes:

1. **Enforcement.** Both the sender and receiver can check whether this label is allowed on the edge connecting them. This enables the edge-label restriction experiments.
2. **Routing.** The `NodeActor` can route messages differently based on their label -- for example, CONTROL messages are always delivered to the algorithm, while DATA messages may be counted as background traffic.

### How CONTROL Channel Is Guaranteed on All Edges

During graph construction in `sim-core`, after all user-configured edge-label overrides are applied, the system performs a final pass over every edge and adds CONTROL to its allowed label set if it is not already present. This invariant is enforced in the `GraphBuilder` and cannot be overridden by configuration. It guarantees that algorithm control messages (initialization, termination, leader announcements, rollback tokens) can always be delivered regardless of how restrictive the edge-label configuration is.

### Why `AlgorithmMessage` Base Trait Enables Algorithm-Agnostic Routing

Both `EchoMsg` and `PKMsg` extend a common `AlgorithmMessage` marker trait. This allows the `NodeActor` to handle algorithm messages generically:

```scala
case Envelope(from, label, payload: AlgorithmMessage, ts) =>
  algorithmInstance.onMessage(from, payload, nodeContext)
```

The actor does not need to know which algorithm is running. It simply delegates any `AlgorithmMessage` to the algorithm instance's `onMessage` handler. This is the key mechanism that enables the plugin architecture: the runtime routes messages without understanding their semantics; the algorithm interprets them.

---

## 3. Edge Label Enforcement

### How `allowedOnEdge` Works

Each node maintains a map of type `Map[Int, Set[EdgeLabel]]`, keyed by neighbor node ID, whose values are the set of labels permitted on that edge. This map is populated during initialization from the HOCON configuration's `edgeLabeling.overrides` section, with CONTROL always added.

For example, if the config specifies:

```hocon
edgeLabeling.overrides {
  "0-1" = ["DATA"]
}
```

Then node 0's map will contain `1 -> Set(DATA, CONTROL)` and node 1's map will contain `0 -> Set(DATA, CONTROL)`.

Edges with no override entry default to allowing all configured message labels.

### Inbound Filtering in `handleEnvelope`

When `NodeActor` receives an `Envelope`, the `handleEnvelope` method checks:

```
if allowedOnEdge(envelope.from) contains envelope.label then
  deliver to algorithm or traffic handler
else
  increment droppedInbound counter
  discard silently
```

This is a safety net. Under normal operation, the outbound filter should have already prevented disallowed messages from being sent. The inbound filter catches cases where an actor reference is used directly, bypassing `NodeContext`.

### Outbound Filtering in `NodeContextImpl.send`

When an algorithm or traffic generator calls `nodeContext.send(targetId, label, message)`, the `NodeContextImpl` checks the `allowedOnEdge` map before constructing and dispatching the `Envelope`:

```
if allowedOnEdge(targetId) contains label then
  construct Envelope and send via ActorRef
  increment sentOutbound counter
else
  increment droppedOutbound counter
  do not send
```

This is the primary enforcement point. It prevents disallowed messages from ever entering the Akka message queue.

### Why CONTROL Is Always Added to Every Edge

The CONTROL label carries algorithm lifecycle messages: initialization handshakes, leader announcements, rollback tokens, termination signals, and health checks. If CONTROL were blockable, an experiment could accidentally partition the algorithm's control plane, making the simulation meaningless. By unconditionally adding CONTROL to every edge, the system guarantees that algorithms can always communicate their essential protocol messages regardless of how restrictive the data-plane labeling is.

### How Experiments 1 and 3 Restrict Labels to Test Enforcement

**Experiment 1** (sparse graph, 20 nodes, p=0.15) configures specific edges to allow only DATA, excluding ALGORITHM. This tests that:
- Echo with Extinction messages routed as ALGORITHM are dropped on restricted edges.
- The algorithm still converges because sufficient unrestricted edges exist.
- Dropped message counters accurately reflect the enforcement.

**Experiment 3** (dense graph, 50 nodes, p=0.4) applies a more aggressive labeling scheme, restricting many edges to CONTROL-only. This stress-tests the enforcement layer under high message volume and verifies that the algorithm's convergence time increases when fewer edges carry algorithm messages.

---

## 4. PDF Sampling

Background traffic is generated according to a per-node probability distribution function (PDF). Each node samples from its PDF on every traffic tick to decide which neighbor to send a background message to.

### Uniform Distribution Construction

For a node with `k` neighbors, the Uniform distribution assigns probability `1/k` to each neighbor. The cumulative distribution function (CDF) is:

```
CDF(i) = (i + 1) / k    for i in 0..k-1
```

Construction is O(k) and sampling is O(log k) via binary search on the CDF.

### Zipf Distribution with Configurable Skew

The Zipf distribution assigns probability proportional to `1 / rank^s` where `rank` is the neighbor's position (1-indexed) and `s` is the skew parameter. For `k` neighbors:

```
P(i) = (1 / i^s) / H(k, s)
```

where `H(k, s) = sum_{j=1}^{k} 1/j^s` is the generalized harmonic number.

- `s = 0` degenerates to Uniform.
- `s = 1` is the classic Zipf distribution.
- `s > 1` concentrates traffic heavily on the first-ranked neighbor.

The skew parameter is configurable in the HOCON config (`traffic.skew`).

### Inverse-CDF Sampling Algorithm

Both distributions use the same sampling procedure:

1. Precompute the CDF array during construction: `CDF[i] = sum_{j=0}^{i} P(j)`.
2. On each sample, draw a uniform random value `u` in `[0, 1)`.
3. Binary search the CDF array for the smallest index `i` such that `CDF[i] >= u`.
4. Return `i` as the selected neighbor index.

This yields O(log k) sampling time per tick.

### Determinism Under Fixed Seed

The traffic generator accepts an RNG seed from the configuration. All random draws (both for neighbor selection and for deciding whether to send at all) use a `scala.util.Random` instance initialized with this seed. Given the same seed, the same sequence of traffic decisions is produced on every run.

Note that determinism of the overall simulation also depends on Akka's message scheduling, which is inherently nondeterministic. The traffic seed controls only the traffic generation decisions, not message delivery order.

### Validation (Sum-to-1 Check)

During PDF construction, the system verifies that the probability values sum to 1.0 (within a floating-point tolerance of 1e-9). If the sum deviates, a warning is logged and the probabilities are renormalized. This guards against accumulation of floating-point rounding errors, particularly for Zipf distributions with many neighbors and high skew.

---

## 5. Algorithm Descriptions

### Echo Algorithm with Extinction (Leader Election)

#### State Machine

Each node maintains the following state for the Echo algorithm:

- `highestSeen: Int` -- the highest candidate ID seen so far (initialized to the node's own ID).
- `parent: Map[Int, Int]` -- maps candidate ID to the neighbor that first sent an explore for that candidate.
- `echoCount: Map[Int, Int]` -- maps candidate ID to the number of echoes received.
- `neighborCount: Int` -- the node's degree (number of neighbors).
- `decided: Boolean` -- whether the node has determined the final leader.

**State transitions:**

```
IDLE
  |
  | (on init) send EchoExplore(myId) to all neighbors
  v
EXPLORING
  |
  | (on receive EchoExplore(cid))
  |   if cid > highestSeen:
  |     highestSeen = cid
  |     parent(cid) = sender
  |     forward EchoExplore(cid) to all neighbors except sender
  |     -> EXPLORING (for new candidate)
  |   if cid <= highestSeen:
  |     send EchoEcho(cid) back to sender immediately (extinct wave)
  |
  | (on receive EchoEcho(cid))
  |   echoCount(cid) += 1
  |   if cid == highestSeen AND echoCount(cid) == expectedEchoes:
  |     if parent(cid) exists (not initiator):
  |       send EchoEcho(cid) to parent(cid)
  |       -> WAITING
  |     if no parent (I am initiator of winning wave):
  |       -> DECIDED (I am the leader)
  v
DECIDED
  |
  | send LeaderAnnounce(highestSeen) to all neighbors
  v
COMPLETE
```

#### Extinction Rule

The extinction rule is the core mechanism that eliminates losing candidates. When a node receives an `EchoExplore` with a candidate ID that is not higher than `highestSeen`, the explore message is effectively dead -- no further forwarding occurs. The node immediately sends back an `EchoEcho` so that the sender's echo count advances, preventing deadlock.

This ensures that at most one wave (the one carrying the globally highest ID) survives to completion. All other waves are "extinguished" as they encounter nodes that have already seen a higher ID.

#### Echo Convergence

For the winning wave (highest ID), convergence follows the standard echo algorithm:

1. The explore messages form a spanning tree rooted at the initiator (the node with the highest ID).
2. Leaf nodes (those that received explores from all neighbors for this candidate) immediately send echoes to their parent.
3. Internal nodes wait until they have received echoes from all children before sending an echo to their parent.
4. When the root receives echoes from all neighbors, the algorithm terminates.

#### Complexity Analysis

- **Messages per wave:** Each wave sends at most 2E messages (one explore and one echo per edge direction). With E edges, each direction is traversed at most once per candidate.
- **Number of waves:** At most n waves are initiated (one per node).
- **Total messages:** O(n * E) in the worst case. In practice, extinction prunes most waves early, and the observed message count is significantly lower.
- **Time complexity:** O(D) rounds for the winning wave, where D is the diameter of the graph.

---

### Peterson-Kearns Rollback Recovery

#### Vector Clock Operations

Each node `i` maintains a vector clock `VC_i` of dimension n (one entry per node). Operations:

- **Local event:** `VC_i[i] += 1`
- **Send event:** Increment local clock, then attach `VC_i` to the outgoing message.
- **Receive event:** `VC_i[j] = max(VC_i[j], VC_msg[j])` for all j, then `VC_i[i] += 1`.
- **Comparison:** `VC_a <= VC_b` iff `VC_a[j] <= VC_b[j]` for all j. If neither `VC_a <= VC_b` nor `VC_b <= VC_a`, the events are concurrent.

#### Checkpoint Mechanism

Nodes take checkpoints periodically (driven by the tick interval) and upon receiving a `PKCheckpointRequest`. Each checkpoint records:

- The node's local application state (serialized).
- The node's current vector clock.
- The checkpoint sequence number.
- The log of messages received since the last checkpoint.

Checkpoints are stored in simulated stable storage (an in-memory list in the algorithm instance). In a real deployment, these would be written to persistent storage (disk, distributed file system, etc.).

#### Rollback Token Protocol

When a failure is injected at node `f`:

1. The runtime detects the failure and initiates recovery by creating a `PKRollbackToken` containing:
   - `failedNode = f`
   - `dependencies = { f -> VC_f_at_last_checkpoint }`

2. The token is sent to `f`'s successor on the ring.

3. Each node `i` that receives the token:
   a. Checks for orphan events (see below).
   b. If orphans are detected, rolls back to its last consistent checkpoint and adds its pre-rollback vector clock to the token's dependency map.
   c. Forwards the token to the next node on the ring.

4. The token circulates the entire ring. If any node rolled back (adding new dependencies), the token must circulate again because the new rollback may have created additional orphans at other nodes.

5. The protocol terminates when the token completes a full traversal of the ring without any node rolling back.

#### Orphan Event Detection

An event `e` at node `i` is an **orphan** if it causally depends on an event at the failed node `f` that occurred after `f`'s last checkpoint. Formally:

```
e is orphan iff VC_e[f] > VC_checkpoint_f[f]
```

More generally, with transitive dependencies, event `e` at node `i` is an orphan if for any node `j` in the token's dependency map:

```
VC_e[j] > dependencies[j][j]
```

When orphans are detected, the node rolls back to its most recent checkpoint whose vector clock does not causally depend on any lost events. All messages logged after that checkpoint are discarded, and the node's state is restored from the checkpoint.

#### Transitive Dependency Checking

The rollback token's dependency map grows as nodes roll back. When node `i` rolls back, it adds its own entry to the map:

```
dependencies[i] = VC_i_at_restored_checkpoint
```

Subsequent nodes on the ring must now check against all entries in the dependency map, not just the originally failed node. This handles chains of causal dependence: if node `i` received a message from node `f` (after `f`'s checkpoint) and then sent a message to node `j`, then `j` may have orphans even though it never communicated directly with `f`.

The multiple-traversal rule (circulate until stable) ensures that all transitive dependencies are resolved regardless of the ring's structure.

---

## 6. How Algorithms Plug into the Runtime

### `DistributedAlgorithm` Trait and `NodeContext` Bridge

The `DistributedAlgorithm` trait (defined in `sim-core`) is the interface that all algorithm implementations must satisfy:

```scala
trait DistributedAlgorithm:
  def onInit(ctx: NodeContext): Unit
  def onMessage(from: Int, msg: AlgorithmMessage, ctx: NodeContext): Unit
  def onTick(ctx: NodeContext): Unit
  def isComplete: Boolean
```

The `NodeContext` trait provides the algorithm's interface to the outside world:

```scala
trait NodeContext:
  def myId: Int
  def neighbors: Set[Int]
  def send(to: Int, label: EdgeLabel, msg: AlgorithmMessage): Unit
  def broadcast(label: EdgeLabel, msg: AlgorithmMessage): Unit
  def log(message: String): Unit
  def currentTime: Long
```

Algorithms never see `ActorRef`, `ActorContext`, or any Akka type. They interact exclusively through `NodeContext`, which is implemented by `NodeContextImpl` in `sim-runtime-akka`.

### Lifecycle

The algorithm lifecycle for each node is:

1. **`onInit(ctx)`** -- Called once when the node actor receives its `Initialize` message. The algorithm sets up its initial state (e.g., Echo starts its wave; Peterson-Kearns initializes its vector clock and takes an initial checkpoint).

2. **`onMessage(from, msg, ctx)`** -- Called each time the node receives an `AlgorithmMessage` from a neighbor. This is the main event handler where algorithm logic executes. The `from` parameter identifies the sending node's ID; the algorithm uses `ctx.send` or `ctx.broadcast` to respond.

3. **`onTick(ctx)`** -- Called periodically on each timer tick (controlled by `traffic.intervalMs` in the config). Algorithms can use this for periodic actions such as taking checkpoints (Peterson-Kearns) or checking termination conditions.

4. **`isComplete`** -- Polled by the runtime after each message delivery and tick. When all nodes' algorithm instances report `isComplete == true`, the `SimulationDriver` initiates shutdown.

### Algorithm Instances Are Created Per-Node

The `SimulationDriver` creates one `DistributedAlgorithm` instance per node in the graph. Each instance has its own independent state. This mirrors the distributed systems model where each process has private memory. There is no shared mutable state between algorithm instances.

The factory pattern is:

```scala
val algorithm: DistributedAlgorithm = config.algorithm.name match
  case "echo-extinction" => new EchoExtinction()
  case "peterson-kearns" => new PetersonKearns()
```

### Algorithms Are Decoupled from Akka

Because algorithms depend only on the `NodeContext` trait (defined in `sim-core`, which has no Akka dependency), they can be tested without starting an actor system:

```scala
class MockNodeContext(val myId: Int, val neighbors: Set[Int]) extends NodeContext:
  val sentMessages = mutable.Buffer[(Int, EdgeLabel, AlgorithmMessage)]()
  def send(to: Int, label: EdgeLabel, msg: AlgorithmMessage): Unit =
    sentMessages += ((to, label, msg))
  // ... other method implementations
```

This enables fast, deterministic unit tests for algorithm correctness without the nondeterminism of actor scheduling.

---

## 7. Experiment Design

### Experiment 1: Sparse Graph -- Echo with Extinction

| Parameter | Value |
|---|---|
| Algorithm | Echo with Extinction |
| Topology | Erdos-Renyi |
| Nodes | 20 |
| Edge probability | 0.15 |
| Traffic distribution | Zipf (skew=1.0) |
| Edge label restrictions | Selected edges restricted to DATA only |
| Duration | 20 seconds |

**Purpose.** Tests the Echo algorithm's behavior under low connectivity. With p=0.15 and 20 nodes, the expected number of edges is approximately 28.5, producing a sparse but (usually) connected graph. The algorithm must converge despite limited paths between nodes.

The edge-label restrictions on selected edges test the enforcement layer: algorithm messages (labeled ALGORITHM) are blocked on restricted edges, forcing the algorithm to converge using only the unrestricted edges. This validates that edge-label enforcement works correctly and that the algorithm is resilient to partial connectivity.

**Expected observations:**
- Convergence takes more rounds than on a dense graph.
- Dropped message counters are non-zero on restricted edges.
- The elected leader has the globally highest ID regardless of restrictions.

---

### Experiment 2: Ring Topology -- Peterson-Kearns with Failures

| Parameter | Value |
|---|---|
| Algorithm | Peterson-Kearns |
| Topology | Ring |
| Nodes | 10 |
| Traffic distribution | Uniform |
| Failure injection | Nodes 3 and 7 fail after 5 seconds |
| Duration | 20 seconds |

**Purpose.** Tests the Peterson-Kearns rollback recovery protocol under simulated process failures. The ring topology is the natural structure for the rollback token protocol.

Two nodes (3 and 7) are failed simultaneously after 5 seconds of normal operation. This creates a challenging recovery scenario:
- Both failed nodes may have sent messages that create orphan events at multiple other nodes.
- The two failures may interact: a node that received messages from both failed nodes must handle dependencies on both.
- The rollback token must circulate multiple times if transitive dependencies propagate.

**Expected observations:**
- Nodes detect orphan events and roll back to consistent checkpoints.
- The rollback token circulates at least twice (once to propagate initial rollbacks, once to verify stability).
- After recovery, no node's state causally depends on lost events.
- Message counters show rollback-related control traffic in addition to normal data traffic.

---

### Experiment 3: Dense Graph -- Echo with Extinction

| Parameter | Value |
|---|---|
| Algorithm | Echo with Extinction |
| Topology | Erdos-Renyi |
| Nodes | 50 |
| Edge probability | 0.4 |
| Traffic distribution | Zipf (skew=0.5) |
| Edge label restrictions | Many edges restricted to CONTROL only |
| Duration | 30 seconds |

**Purpose.** Stress-tests the simulation under high message volume. With 50 nodes and p=0.4, the expected number of edges is approximately 490. Each node has roughly 19.6 neighbors on average.

The high edge count means:
- Many concurrent waves are propagating simultaneously.
- Extinction must prune waves rapidly to avoid message explosion.
- The Dropwizard Metrics layer must handle high counter update rates.

The aggressive edge-label restrictions (many edges limited to CONTROL only) force algorithm messages through a small subset of edges, creating a bottleneck. This tests whether the algorithm converges correctly when most edges cannot carry algorithm messages and validates the enforcement layer under stress.

**Expected observations:**
- The algorithm converges quickly despite restrictions, as the high density ensures that even a small fraction of unrestricted edges provides sufficient connectivity.
- Total message count is high due to the large number of edges and background traffic.
- Dropped message counts are substantial due to the aggressive restrictions.
- Extinction prunes losing waves early, keeping actual algorithm messages well below the O(n * E) worst case.

---

## 8. Metrics and Observability

### Dropwizard MetricRegistry

The project uses a single shared `MetricRegistry` instance from the Dropwizard Metrics library. The registry is created by `SimulationDriver` at startup and passed to each `NodeActor` during initialization.

Metric names follow the convention: `<category>.<nodeId>.<metric>` (per-node) or `<category>.global.<metric>` (aggregate).

### Per-Node Message Counters

Each `NodeActor` maintains the following counters:

| Counter | Description |
|---|---|
| `messages.node-{id}.sent` | Total messages sent by this node (algorithm + traffic) |
| `messages.node-{id}.received` | Total messages received and delivered to algorithm/traffic handler |
| `messages.node-{id}.droppedInbound` | Messages received but dropped due to inbound edge-label filtering |
| `messages.node-{id}.droppedOutbound` | Messages that the algorithm/traffic generator attempted to send but were blocked by outbound edge-label filtering |

### Global Message Counters

Aggregate counters across all nodes:

| Counter | Description |
|---|---|
| `messages.global.totalSent` | Sum of all nodes' sent counters |
| `messages.global.totalReceived` | Sum of all nodes' received counters |
| `messages.global.totalDropped` | Sum of all dropped counters (inbound + outbound, all nodes) |
| `messages.global.trafficSent` | Background traffic messages sent |
| `messages.global.algorithmSent` | Algorithm-specific messages sent |

### Algorithm-Specific Events

Each algorithm registers its own event counters:

**Echo with Extinction:**

| Counter | Description |
|---|---|
| `echo.explores` | Total EchoExplore messages sent |
| `echo.echoes` | Total EchoEcho messages sent |
| `echo.extinctions` | Number of waves extinguished (explore received for lower ID) |
| `echo.leaderAnnouncements` | Number of LeaderAnnounce messages sent |

**Peterson-Kearns:**

| Counter | Description |
|---|---|
| `pk.checkpoints` | Total checkpoints taken across all nodes |
| `pk.rollbackTokenPasses` | Number of times the rollback token was forwarded |
| `pk.rollbacksPerformed` | Number of nodes that rolled back to a checkpoint |
| `pk.orphansDetected` | Number of orphan events detected |
| `pk.dataMessages` | Normal data messages sent between nodes |

### Summary Report on Shutdown

When the simulation completes (either because all algorithm instances report `isComplete` or the configured duration expires), the `SimulationDriver` queries the `MetricRegistry` and prints a summary to stdout:

```
=== Simulation Summary ===
Duration:       20.3 seconds
Nodes:          20
Edges:          29
Algorithm:      echo-extinction
Leader elected: Node 19

--- Message Counts ---
Total sent:           1,247
Total received:       1,198
Total dropped:           49
  Dropped (inbound):     12
  Dropped (outbound):    37
Algorithm messages:      683
Traffic messages:        564

--- Algorithm Events ---
Explores sent:        412
Echoes sent:          259
Waves extinguished:    19
Leader announcements:  12

--- Per-Node Breakdown ---
Node 0:  sent=67  recv=63  dropped=4
Node 1:  sent=71  recv=68  dropped=3
...
```

This report provides a quick overview of the simulation's behavior and is the primary diagnostic tool for validating experiment results.
