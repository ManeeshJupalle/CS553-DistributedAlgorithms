package edu.uic.cs553.algorithm

/**
 * DistributedAlgorithm.scala -- Plugin interface for the simulator.
 *
 * Design rationale
 * ----------------
 * The simulator runtime (sim-runtime-akka) hosts one Akka actor per node.
 * Each actor delegates algorithm-specific behaviour to a [[DistributedAlgorithm]]
 * instance, interacting with the actor world exclusively through a
 * [[NodeContext]].  This decouples algorithm logic from the Akka API so that:
 *
 *   1. Algorithms can be unit-tested without an ActorSystem.
 *   2. The same algorithm code can be reused under a different runtime
 *      (e.g. a deterministic discrete-event simulator) by providing a
 *      different [[NodeContext]] implementation.
 *   3. Students can focus on distributed algorithms without learning
 *      Akka internals.
 *
 * Extension point
 * ---------------
 * To add a new algorithm, implement [[DistributedAlgorithm]] and define a
 * sealed hierarchy of messages extending [[AlgorithmMessage]].  Register the
 * algorithm with the runtime via its configuration file.
 *
 * Coding standards
 * ----------------
 *   - Scala 3.3.4 syntax throughout (enums, extension methods, given/using).
 *   - No `while`/`for` loops with induction variables; use functional
 *     combinators (map, flatMap, foldLeft, foreach, filter, collect).
 *   - Minimise `var`; every `var` carries a justifying comment.
 */

import akka.actor.ActorRef

// ---------------------------------------------------------------------------
// NodeContext -- bridge between the algorithm and the actor runtime
// ---------------------------------------------------------------------------

/**
 * Context provided to algorithm modules by the host NodeActor.
 *
 * Algorithms use this trait to interact with the actor runtime without
 * directly coupling to the Akka API.  The runtime creates a fresh
 * implementation for each actor and passes it into every algorithm hook.
 *
 * All methods are synchronous from the caller's perspective: they enqueue
 * work on the actor's mailbox or write to a metrics sink, but they never
 * block the calling thread.
 */
trait NodeContext:

  /** The numeric id of the node that owns this context. */
  def nodeId: Int

  /**
   * The set of neighbor node ids mapped to their ActorRefs.
   *
   * For an undirected graph every edge appears in both directions, so
   * `neighbors` contains every adjacent node regardless of the original
   * edge direction.
   */
  def neighbors: Map[Int, ActorRef]

  /**
   * Send an algorithm-specific message to a single neighbor identified by
   * its node id.
   *
   * The runtime wraps the [[AlgorithmMessage]] in an envelope that carries
   * the sender id so that the receiving algorithm can identify the source.
   *
   * @param to  Node id of the recipient (must be a key in `neighbors`).
   * @param msg The algorithm message to deliver.
   */
  def send(to: Int, msg: AlgorithmMessage): Unit

  /**
   * Broadcast an algorithm-specific message to *all* neighbors.
   *
   * Semantically equivalent to calling [[send]] once for every entry in
   * [[neighbors]], but the runtime may optimize the delivery path.
   *
   * @param msg The algorithm message to deliver to every neighbor.
   */
  def broadcast(msg: AlgorithmMessage): Unit

  /**
   * Emit a human-readable log line scoped to this node.
   *
   * The runtime prefixes the message with the node id and a timestamp so
   * that algorithm code does not need to format these itself.
   *
   * @param message Free-form text describing what happened.
   */
  def log(message: String): Unit

  /**
   * Record a numeric metric for later analysis.
   *
   * Metrics are collected by the runtime's metrics subsystem (Dropwizard /
   * Cinnamon) and can be exported to CSV, JMX, or a time-series database.
   *
   * @param key   Metric name, conventionally dotted (e.g. "echo.messages_sent").
   * @param value The numeric value to record.
   */
  def emitMetric(key: String, value: Double): Unit

// ---------------------------------------------------------------------------
// AlgorithmMessage -- base trait for algorithm-specific message hierarchies
// ---------------------------------------------------------------------------

/**
 * Base trait for all algorithm-specific messages.
 *
 * Each algorithm defines its own sealed hierarchy extending this trait.
 * The runtime uses pattern matching on [[AlgorithmMessage]] subtypes to
 * route incoming envelopes to the correct [[DistributedAlgorithm.onMessage]]
 * handler.
 *
 * Messages must be serializable so that they can cross JVM boundaries in a
 * clustered deployment.  For the local (single-JVM) simulator this is
 * satisfied automatically because Akka Classic uses Java serialization by
 * default.
 */
trait AlgorithmMessage

// ---------------------------------------------------------------------------
// DistributedAlgorithm -- the plugin interface
// ---------------------------------------------------------------------------

/**
 * Plugin interface for distributed algorithms.
 *
 * The runtime calls these hooks at the appropriate points in the actor
 * lifecycle:
 *
 *   - [[onInit]]      is called once when the actor starts (preStart).
 *   - [[onMessage]]   is called for every incoming algorithm message.
 *   - [[onTick]]      is called periodically if the runtime is configured
 *                      with a tick interval (useful for failure detectors,
 *                      periodic checkpointing, etc.).
 *   - [[isComplete]]  is polled after each message / tick to check whether
 *                      the algorithm has reached a terminal state on this
 *                      node.
 *
 * Implementations are expected to be *single-threaded*: the host actor
 * guarantees that at most one hook is executing at any time on a given
 * node, so no internal synchronization is required.
 */
trait DistributedAlgorithm:

  /** Human-readable algorithm name used in logs and metrics prefixes. */
  def name: String

  /**
   * Called once when the hosting actor starts.
   *
   * Initiators should send their first messages here.  Non-initiators
   * typically just initialize local state and wait.
   *
   * @param ctx The node context for interacting with the runtime.
   */
  def onInit(ctx: NodeContext): Unit

  /**
   * Called for every incoming algorithm message.
   *
   * @param ctx  The node context for interacting with the runtime.
   * @param from The node id of the sender.
   * @param msg  The algorithm-specific message.
   */
  def onMessage(ctx: NodeContext, from: Int, msg: AlgorithmMessage): Unit

  /**
   * Optional periodic hook invoked by the runtime at a configurable
   * interval.
   *
   * Default implementation is a no-op.  Override if the algorithm needs
   * periodic work (e.g. heartbeats, checkpoint timers, failure probes).
   *
   * @param ctx The node context for interacting with the runtime.
   */
  def onTick(ctx: NodeContext): Unit = ()

  /**
   * Algorithm-specific termination check.
   *
   * The runtime polls this after every [[onMessage]] and [[onTick]] call.
   * When all nodes report `true` the simulation driver considers the run
   * complete and proceeds to collect results.
   *
   * Default implementation returns `false` (never terminates on its own).
   *
   * @param ctx The node context for interacting with the runtime.
   * @return `true` if this node considers the algorithm finished.
   */
  def isComplete(ctx: NodeContext): Boolean = false
