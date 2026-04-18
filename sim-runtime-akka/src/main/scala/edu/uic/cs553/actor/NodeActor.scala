package edu.uic.cs553.actor

import akka.actor.{Actor, ActorRef, Props, Stash, Timers}
import scala.concurrent.duration.*
import edu.uic.cs553.algorithm.{DistributedAlgorithm, AlgorithmMessage, NodeContext}
import edu.uic.cs553.metrics.MetricsCollector

/**
 * NodeActor.scala -- The core Akka Classic actor representing a single
 * process (node) in the distributed simulation.
 *
 * Design rationale
 * ----------------
 * Each vertex in the communication graph is modelled as one Akka actor.
 * The actor:
 *   - Owns a set of [[DistributedAlgorithm]] instances that implement the
 *     algorithm logic (Echo/Extinction, Peterson-Kearns, etc.).
 *   - Enforces **edge-label filtering**: messages whose type is not in the
 *     allowed set for a given edge are silently dropped with a warning log.
 *   - Periodically generates random traffic (Tick) by sampling from the
 *     node's probability distribution (PDF) over message types.
 *   - Maintains a work queue for work-item propagation.
 *   - Reports all activity to a shared [[MetricsCollector]].
 *
 * The actor uses Akka Classic Actor + Timers (NOT Akka Typed) as mandated
 * by the project requirements.  The Timers trait provides a convenient,
 * actor-safe timer API that automatically cancels timers on actor stop.
 *
 * Concurrency model
 * -----------------
 * Akka guarantees that only one message is processed at a time per actor,
 * so all mutable state (neighbors, algorithms, work queue) is accessed
 * single-threaded.  No locks or synchronization are needed.
 *
 * Coding standards
 * ----------------
 *   - Scala 3.3.4 syntax (enum, extension methods, given/using,
 *     wildcard imports with *).
 *   - No while/for loops with induction variables -- map, flatMap,
 *     foldLeft, foreach, filter, collect only.
 *   - Every var carries a justifying comment.
 */

// ===========================================================================
// Companion object -- Props factory and message protocol
// ===========================================================================

object NodeActor:

  /**
   * Akka Props factory.
   *
   * Following the Akka best practice of defining a Props factory in the
   * companion object rather than calling `Props(new NodeActor(...))` at
   * the call site.  This avoids closing over mutable state.
   *
   * @param id      The unique numeric id of this node (matches SimNode.id).
   * @param metrics Shared metrics collector for the entire simulation.
   */
  def props(id: Int, metrics: MetricsCollector): Props =
    Props(new NodeActor(id, metrics))

  // ── Messages ──────────────────────────────────────────────────────────

  /**
   * Sealed base trait for all messages this actor understands.
   *
   * Using a sealed trait enables exhaustive pattern matching in `receive`.
   */
  sealed trait Msg

  /**
   * Initialization message sent once after creation to wire up the actor
   * with its runtime configuration.
   *
   * We intentionally separate construction (Props) from initialization
   * (Init) because neighbor ActorRefs are only available after *all*
   * actors have been created by the SimulationDriver.
   *
   * @param neighbors      Map from neighbor node id to their ActorRef.
   * @param inboundAllowedOnEdge  For each neighbor id, the set of message
   *                              type labels allowed on the edge from that
   *                              neighbor to this node. Used for inbound
   *                              filtering.
   * @param outboundAllowedOnEdge For each neighbor id, the set of message
   *                              type labels allowed on the edge from this
   *                              node to that neighbor. Used for outbound
   *                              filtering.
   * @param pdf            Probability distribution over message types for
   *                       random traffic generation.
   * @param tickEnabled    Whether periodic tick-based traffic generation
   *                       is active.
   * @param tickInterval   Duration between consecutive Tick events.
   * @param seed           RNG seed for deterministic traffic sampling.
   * @param algorithms     List of algorithm instances to run on this node.
   */
  final case class Init(
    neighbors:     Map[Int, ActorRef],
    inboundAllowedOnEdge:  Map[Int, Set[String]],
    outboundAllowedOnEdge: Map[Int, Set[String]],
    pdf:           Map[String, Double],
    tickEnabled:   Boolean,
    tickInterval:  FiniteDuration,
    seed:          Long,
    algorithms:    List[DistributedAlgorithm]
  ) extends Msg

  /**
   * Query the actor for its current algorithm-completion state.
   *
   * Used by the simulation driver to support early shutdown when every
   * node has reached a terminal state.
   */
  case object GetCompletionStatus extends Msg

  /** Reply payload for [[GetCompletionStatus]]. */
  final case class CompletionStatus(nodeId: Int, complete: Boolean)

  /**
   * External injection from the simulation driver (e.g. failure commands,
   * manual stimulus).
   *
   * @param kind    The type of external event (e.g. "FAIL", "STIMULUS").
   * @param payload Free-form payload string.
   */
  final case class ExternalInput(kind: String, payload: String) extends Msg

  /**
   * Envelope wrapping algorithm messages between nodes.
   *
   * Every inter-node algorithm message travels inside an Envelope so that
   * the runtime can enforce edge-label filtering before handing the
   * payload to the algorithm.
   *
   * @param from    Node id of the sender.
   * @param kind    The message-type label (e.g. "CONTROL", "PING").
   *                Must be in allowedOnEdge(from) for the message to be
   *                accepted.
   * @param payload The algorithm-specific message.
   */
  final case class Envelope(from: Int, kind: String, payload: AlgorithmMessage) extends Msg

  /**
   * Work item for work-propagation scenarios.
   *
   * @param from    Node id that sent the work.
   * @param payload Description of the work to perform.
   */
  final case class WorkItem(from: Int, payload: String) extends Msg

  /**
   * Internal tick message for periodic traffic generation.
   *
   * Private to prevent external actors from injecting ticks.
   * Sent by the Timers infrastructure.
   */
  private case object Tick extends Msg

  /**
   * Graceful shutdown signal.
   *
   * On receipt the actor cancels all timers, logs its final state,
   * and stops itself.
   */
  case object GracefulStop extends Msg

// ===========================================================================
// Actor class
// ===========================================================================

/**
 * The node actor.
 *
 * @param id      Unique node id.
 * @param metrics Shared metrics collector.
 */
class NodeActor(val id: Int, val metrics: MetricsCollector) extends Actor with Timers with Stash:

  import NodeActor.*

  // ── Logging ──────────────────────────────────────────────────────────

  /** Akka logger for this actor. */
  private val log = akka.event.Logging(context.system, this)

  // ── Mutable state ────────────────────────────────────────────────────
  //
  // All fields below are written exactly once during Init and then read
  // during normal operation, except where noted.

  /** Map of neighbor id -> ActorRef.  Set once on Init. */
  // var justified: set once in Init, read-only thereafter
  private var neighbors: Map[Int, ActorRef] = Map.empty

  /** Inbound edge-label filter: for each neighbor, the allowed message types. */
  // var justified: set once in Init, read-only thereafter
  private var allowedOnEdge: Map[Int, Set[String]] = Map.empty

  /** Outbound edge-label filter: for each neighbor, the allowed message types.
   *  Mirrors allowedOnEdge for symmetric graphs; asymmetric topologies may
   *  differ.  For simplicity we use the same set bidirectionally. */
  // var justified: set once in Init, read-only thereafter
  private var outboundAllowed: Map[Int, Set[String]] = Map.empty

  /** Probability distribution over message types. */
  // var justified: set once in Init, read-only thereafter
  private var pdf: Map[String, Double] = Map.empty

  /** Deterministic random number generator for traffic sampling. */
  // var justified: set once in Init, used for sampling thereafter
  private var rng: scala.util.Random = new scala.util.Random(0L)

  /** Algorithm instances running on this node. */
  // var justified: set once in Init, read-only thereafter
  private var algorithms: List[DistributedAlgorithm] = Nil

  /** The NodeContext implementation exposed to algorithm instances. */
  // var justified: set once in Init after neighbors are known
  private var nodeCtx: NodeContext = null

  /** Work queue for WorkItem processing.  Items are appended on receipt
   *  and consumed during processing. */
  // var justified: modified as work items arrive and are processed
  private var workQueue: List[String] = Nil

  /** Tracks whether this node is idle or actively processing. */
  // var justified: toggled by work-item and tick processing
  private var isActive: Boolean = false

  // ── Receive ──────────────────────────────────────────────────────────

  /**
   * Pre-initialization message handler.
   *
   * Messages arriving before Init are stashed and replayed once the
   * node is fully initialized.  This prevents a race condition at scale
   * where early-initialized nodes broadcast algorithm messages to nodes
   * that have not yet processed their own Init.
   */
  override def receive: Receive = waitingForInit

  private def waitingForInit: Receive =
    case init: Init             => handleInit(init)
    case GetCompletionStatus    => sender() ! CompletionStatus(id, complete = false)
    case GracefulStop           => handleGracefulStop()
    case _                      => stash()  // buffer until Init is processed

  /**
   * Post-initialization message handler.
   *
   * Pattern-matches on the sealed Msg hierarchy.  The match is
   * exhaustive by construction.
   */
  private def initialized: Receive =
    case Tick                   => handleTick()
    case env: Envelope          => handleEnvelope(env)
    case ext: ExternalInput     => handleExternalInput(ext)
    case wi: WorkItem           => handleWorkItem(wi)
    case GetCompletionStatus    => sender() ! CompletionStatus(id, currentCompletionState())
    case GracefulStop           => handleGracefulStop()
    case _: Init                => log.warning(s"Node $id: duplicate Init ignored")

  // ── Init handler ─────────────────────────────────────────────────────

  /**
   * Process the Init message: store configuration, create the NodeContext,
   * start timers, and invoke algorithm.onInit for each algorithm.
   */
  private def handleInit(init: Init): Unit =
    log.info(s"Node $id initializing with ${init.neighbors.size} neighbors")

    // Store runtime configuration.
    neighbors = init.neighbors
    allowedOnEdge = init.inboundAllowedOnEdge
    outboundAllowed = init.outboundAllowedOnEdge
    pdf = init.pdf
    rng = new scala.util.Random(init.seed)
    algorithms = init.algorithms

    // Build the NodeContext that algorithm instances will use.
    nodeCtx = new NodeContextImpl(id, neighbors, self, metrics, outboundAllowed)

    // Start the periodic tick timer if traffic generation is enabled.
    if init.tickEnabled then
      timers.startTimerWithFixedDelay(
        key = "tick",          // Timer key for cancellation
        msg = Tick,            // Message to deliver
        delay = init.tickInterval
      )
      log.info(s"Node $id: tick timer started with interval ${init.tickInterval}")

    // Notify each algorithm that this node is ready.
    algorithms.foreach { algo =>
      algo.onInit(nodeCtx)
      log.debug(s"Node $id: algorithm '${algo.name}' initialized")
    }

    isActive = true

    // Switch to the initialized behavior and replay any messages that
    // arrived before Init (fixes race condition at large node counts).
    context.become(initialized)
    unstashAll()

  // ── Tick handler ─────────────────────────────────────────────────────

  /**
   * Handle a periodic Tick event.
   *
   * 1. Sample a message type from the PDF using the deterministic RNG.
   * 2. Find neighbors whose inbound edge allows this message type.
   * 3. Pick one eligible neighbor at random and send an Envelope.
   * 4. Invoke algorithm.onTick for each algorithm.
   */
  private def handleTick(): Unit =
    // Step 1: Sample a message type from the probability distribution.
    sampleFromPdf() match
      case Some(msgType) =>
        // Step 2: Find neighbors that accept this message type.
        val eligible = neighbors.keys.toList.filter { nid =>
          outboundAllowed.getOrElse(nid, Set.empty).contains(msgType)
        }

        // Step 3: Pick one at random (if any are eligible) and send.
        eligible match
          case Nil =>
            log.debug(s"Node $id: no eligible neighbor for $msgType")

          case _ =>
            val chosen = eligible(rng.nextInt(eligible.size))
            val target = neighbors(chosen)
            // We send a "no-op" algorithm message wrapped in an Envelope.
            // The kind field carries the sampled message type for edge filtering.
            target ! Envelope(id, msgType, TrafficPing(msgType))
            metrics.recordMessageSent(id, msgType)
            log.debug(s"Node $id -> Node $chosen: $msgType")

      case None =>
        log.debug(s"Node $id: empty PDF, no message sampled")

    // Step 4: Invoke onTick for each algorithm.
    algorithms.foreach(_.onTick(nodeCtx))

  // ── Envelope handler ─────────────────────────────────────────────────

  /**
   * Handle an incoming Envelope from another node.
   *
   * **Edge-label enforcement**: the message is accepted only if its
   * `kind` is in the `allowedOnEdge` set for the sender.  Messages that
   * fail this check are logged as warnings and dropped -- they never
   * reach the algorithm layer.
   */
  private def handleEnvelope(env: Envelope): Unit =
    val allowed = allowedOnEdge.getOrElse(env.from, Set.empty)

    if !allowed.contains(env.kind) then
      // EDGE-LABEL VIOLATION: drop the message.
      log.warning(
        s"Node $id: DROPPED message kind='${env.kind}' from node ${env.from}. " +
        s"Allowed on this edge: $allowed"
      )
      metrics.recordMessageDropped(id, env.kind)
    else
      // Message passes the edge filter -- deliver to algorithms.
      metrics.recordMessageReceived(id, env.kind)

      // Forward the payload to each algorithm's onMessage hook.
      algorithms.foreach { algo =>
        algo.onMessage(nodeCtx, env.from, env.payload)
      }

  // ── ExternalInput handler ────────────────────────────────────────────

  /**
   * Handle external input from the simulation driver.
   *
   * Currently supports:
   *   - "FAIL": simulate a node crash by notifying algorithms while keeping
   *     the hosting actor alive so recovery can proceed in-place.
   *   - Other kinds: forward as-is to algorithms via onMessage with
   *     a synthetic message.
   */
  private def handleExternalInput(ext: ExternalInput): Unit =
    log.info(s"Node $id: external input kind='${ext.kind}' payload='${ext.payload}'")

    ext.kind match
      case "FAIL" =>
        // Deliver a failure notice to the algorithms, but keep the actor
        // alive so protocols such as Peterson-Kearns can recover in-place
        // and resume receiving periodic ticks after recovery.
        log.warning(s"Node $id: SIMULATED FAILURE")
        metrics.recordAlgorithmEvent("simulation", s"node-$id-failed")

        // Notify algorithms that can handle failure (e.g. PetersonKearns).
        // We deliver a FailureNotice through the standard onMessage hook
        // so the algorithm can simulate crash-and-restart internally.
        import edu.uic.cs553.petersonkearns.PKMsg
        algorithms.foreach { algo =>
          algo.onMessage(nodeCtx, id, PKMsg.FailureNotice(id))
        }

      case _ =>
        // Generic external input -- wrap in a synthetic message for algorithms.
        val syntheticMsg = ExternalStimulus(ext.kind, ext.payload)
        algorithms.foreach(_.onMessage(nodeCtx, id, syntheticMsg))

  // ── WorkItem handler ─────────────────────────────────────────────────

  /**
   * Handle an incoming work item.
   *
   * Work items are added to the work queue and processed in order.
   * Processing may generate additional work items sent to neighbors.
   */
  private def handleWorkItem(wi: WorkItem): Unit =
    log.debug(s"Node $id: received work from node ${wi.from}: '${wi.payload}'")
    workQueue = workQueue :+ wi.payload
    metrics.incrementCounter(s"node.$id.work_items_received")

    // Process all pending work items functionally.
    val (processed, toForward) = workQueue.foldLeft((List.empty[String], List.empty[(Int, String)])) {
      case ((done, fwd), item) =>
        // "Processing" a work item: log it and potentially forward to a neighbor.
        log.info(s"Node $id: processing work item '$item'")
        metrics.incrementCounter(s"node.$id.work_items_processed")

        // Heuristic: if the item starts with "FWD:", strip the prefix and
        // forward to a random neighbor.  Otherwise, consume it locally.
        if item.startsWith("FWD:") then
          val stripped = item.stripPrefix("FWD:")
          val neighborIds = neighbors.keys.toList
          if neighborIds.nonEmpty then
            val target = neighborIds(rng.nextInt(neighborIds.size))
            (done :+ item, fwd :+ (target -> stripped))
          else
            (done :+ item, fwd)
        else
          (done :+ item, fwd)
    }

    // Clear the work queue -- all items have been processed.
    workQueue = Nil

    // Send forwarded work items to their target neighbors.
    toForward.foreach { (targetId, payload) =>
      neighbors.get(targetId).foreach { ref =>
        ref ! WorkItem(id, payload)
        metrics.incrementCounter(s"node.$id.work_items_forwarded")
      }
    }

  // ── GracefulStop handler ─────────────────────────────────────────────

  /**
   * Handle graceful shutdown.
   *
   * Cancels all timers, logs the final state, and stops the actor.
   */
  private def handleGracefulStop(): Unit =
    log.info(s"Node $id: graceful stop requested")
    timers.cancelAll()
    isActive = false

    // Log final algorithm completion states.
    algorithms.foreach { algo =>
      val complete = algo.isComplete(nodeCtx)
      log.info(s"Node $id: algorithm '${algo.name}' complete=$complete")
    }

    context.stop(self)

  // ── PDF sampling ─────────────────────────────────────────────────────

  /**
   * Sample a message type from the probability distribution.
   *
   * Uses the cumulative distribution function (CDF) approach:
   *   1. Generate a uniform random number r in [0, 1).
   *   2. Walk through the PDF entries, accumulating probabilities.
   *   3. Return the first entry whose cumulative probability exceeds r.
   *
   * Returns None if the PDF is empty.
   */
  private def sampleFromPdf(): Option[String] =
    if pdf.isEmpty then None
    else
      val r = rng.nextDouble()
      // Build a lazy cumulative scan and find the first entry that exceeds r.
      // foldLeft accumulates (cumulative probability, Option[result]).
      val (_, result) = pdf.toList.foldLeft((0.0, Option.empty[String])) {
        case ((cumulative, found @ Some(_)), _) =>
          // Already found a result -- skip remaining entries.
          (cumulative, found)
        case ((cumulative, None), (msgType, prob)) =>
          val newCumulative = cumulative + prob
          if newCumulative > r then (newCumulative, Some(msgType))
          else (newCumulative, None)
      }
      // If rounding errors cause us to miss, return the last entry.
      result.orElse(pdf.keys.lastOption)

  /**
   * Compute whether every algorithm hosted on this node has completed.
   *
   * An empty algorithm list is treated as incomplete so the driver does not
   * mistakenly stop early in tests or misconfiguration scenarios.
   */
  private def currentCompletionState(): Boolean =
    nodeCtx != null && algorithms.nonEmpty && algorithms.forall(_.isComplete(nodeCtx))

// ===========================================================================
// NodeContext implementation -- bridge from actor to algorithm
// ===========================================================================

/**
 * Concrete [[NodeContext]] that wraps the actor's send capability and
 * enforces edge labels on outgoing messages.
 *
 * This class is instantiated once per actor during Init and passed to
 * every algorithm hook invocation.
 *
 * @param nodeId           The id of the owning node.
 * @param neighbors        Map of neighbor id to ActorRef.
 * @param selfRef          The owning actor's ActorRef (for sender identity).
 * @param metrics          Shared metrics collector.
 * @param outboundAllowed  Outbound edge-label filter per neighbor.
 */
private class NodeContextImpl(
  override val nodeId:   Int,
  override val neighbors: Map[Int, ActorRef],
  selfRef:               ActorRef,
  metrics:               MetricsCollector,
  outboundAllowed:       Map[Int, Set[String]]
) extends NodeContext:

  /** Akka logger for context-level logging. */
  private val contextLog = org.slf4j.LoggerFactory.getLogger(s"NodeContext-$nodeId")

  /**
   * Send an algorithm message to a specific neighbor.
   *
   * The message is wrapped in an Envelope with kind="CONTROL" (algorithm
   * messages always use the CONTROL channel, which is guaranteed to be
   * in every edge's allowed set).
   *
   * Edge-label enforcement is applied: if CONTROL is somehow not in the
   * outbound allowed set for the target, the send is blocked with a
   * warning.
   */
  override def send(to: Int, msg: AlgorithmMessage): Unit =
    neighbors.get(to) match
      case Some(ref) =>
        val kind = "CONTROL"
        val allowed = outboundAllowed.getOrElse(to, Set.empty)
        if allowed.contains(kind) then
          ref.tell(NodeActor.Envelope(nodeId, kind, msg), selfRef)
          metrics.recordMessageSent(nodeId, kind)
        else
          contextLog.warn(
            s"Node $nodeId: outbound CONTROL to node $to blocked by edge labels. " +
            s"Allowed: $allowed"
          )
          metrics.recordMessageDropped(nodeId, kind)

      case None =>
        contextLog.warn(s"Node $nodeId: send to unknown neighbor $to")

  /**
   * Broadcast an algorithm message to all neighbors.
   *
   * Iterates over the neighbor map and calls [[send]] for each entry.
   */
  override def broadcast(msg: AlgorithmMessage): Unit =
    neighbors.keys.foreach(nid => send(nid, msg))

  /**
   * Emit a log line prefixed with the node id.
   */
  override def log(message: String): Unit =
    contextLog.info(s"[Node $nodeId] $message")

  /**
   * Record a numeric metric via the shared MetricsCollector.
   */
  override def emitMetric(key: String, value: Double): Unit =
    // For simplicity, record as a counter increment (value is typically 1.0).
    metrics.incrementCounter(s"node.$nodeId.$key")

// ===========================================================================
// Synthetic message types used by the NodeActor internals
// ===========================================================================

/**
 * A no-op algorithm message used for random traffic generation.
 *
 * When the Tick handler samples a message type and sends it to a neighbor,
 * the Envelope needs an AlgorithmMessage payload.  TrafficPing serves as
 * that lightweight payload -- algorithms can safely ignore it.
 *
 * @param msgType The sampled message type label.
 */
private[actor] case class TrafficPing(msgType: String) extends AlgorithmMessage

/**
 * A synthetic algorithm message wrapping an external stimulus.
 *
 * Created by the ExternalInput handler for generic (non-FAIL) external
 * events so that algorithms receive them through the standard onMessage
 * callback.
 *
 * @param kind    The external event type.
 * @param payload The event payload.
 */
private[actor] case class ExternalStimulus(kind: String, payload: String) extends AlgorithmMessage
