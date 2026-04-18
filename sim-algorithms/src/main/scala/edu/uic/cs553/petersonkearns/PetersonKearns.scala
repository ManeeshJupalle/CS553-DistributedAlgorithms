package edu.uic.cs553.petersonkearns

/**
 * PetersonKearns.scala -- Optimistic log-based rollback recovery using
 * vector clocks on a ring topology.
 *
 * Algorithm overview (Peterson & Kearns, 1993)
 * --------------------------------------------
 * This algorithm implements *optimistic recovery* for distributed systems.
 * Rather than coordinating checkpoints synchronously (which is expensive),
 * each process:
 *
 *   1. Maintains a vector clock V[0..N-1] that tracks causal dependencies.
 *   2. Periodically takes independent (uncoordinated) checkpoints.
 *   3. Logs all sent messages optimistically (without blocking).
 *
 * When a process fails and restarts:
 *   1. It restores its last checkpoint.
 *   2. It creates a *RollbackToken* containing its restart vector time.
 *   3. The token circulates around a logical ring that connects all
 *      processes.
 *   4. Each process on the ring inspects the token: if it has events that
 *      are causally dependent on events lost by the failed process (i.e.
 *      "orphan" events), it must roll back to its last safe checkpoint.
 *   5. Processes that roll back add themselves to the token's rollback set.
 *   6. When the token completes one full traversal and returns to the
 *      initiator, recovery is complete.
 *
 * This ensures a *consistent global state* is reached with minimal
 * rollback and without a centralized coordinator.
 *
 * Ring topology
 * -------------
 * The rollback token circulates on a unidirectional logical ring.  Each
 * process knows only its successor.  The ring ordering is by node id
 * (ascending), with the highest id wrapping back to the lowest.
 *
 * Coding standards
 * ----------------
 *   - Scala 3.3.4 syntax (enum, extension methods, given/using, `*` imports).
 *   - No `while`/`for` loops with induction variables; use functional
 *     combinators (map, flatMap, foldLeft, foreach, filter, collect).
 *   - Every `var` carries a justifying comment.
 *   - Extensive comments explain each state transition.
 */

import akka.actor.{Actor, ActorRef, Props, Timers}
import edu.uic.cs553.algorithm.*

// ---------------------------------------------------------------------------
// Vector clock utilities
// ---------------------------------------------------------------------------

/**
 * Companion object providing pure-functional operations on vector clocks
 * represented as `Map[Int, Int]`.
 *
 * A vector clock maps process ids to logical timestamps.  Missing entries
 * are implicitly zero.
 */
object VectorClock:

  /**
   * Merge two vector clocks by taking the component-wise maximum.
   *
   * This is the standard "join" operation used when a message is received:
   * the receiver merges its own clock with the sender's clock to capture
   * all known causal history.
   *
   * @param a First vector clock.
   * @param b Second vector clock.
   * @return A new vector clock where each component is max(a[i], b[i]).
   */
  def merge(a: Map[Int, Int], b: Map[Int, Int]): Map[Int, Int] =
    // Collect all keys from both maps, then compute max for each.
    (a.keySet ++ b.keySet).foldLeft(Map.empty[Int, Int]) { (acc, key) =>
      val maxVal = math.max(a.getOrElse(key, 0), b.getOrElse(key, 0))
      acc.updated(key, maxVal)
    }

  /**
   * Increment the component for `nodeId` by one.
   *
   * Called before every message send to ensure that the send event is
   * captured in the vector clock.
   *
   * @param vc     The vector clock to increment.
   * @param nodeId The process whose component is incremented.
   * @return A new vector clock with `vc[nodeId] + 1`.
   */
  def increment(vc: Map[Int, Int], nodeId: Int): Map[Int, Int] =
    vc.updated(nodeId, vc.getOrElse(nodeId, 0) + 1)

  /**
   * Test whether vector clock `a` causally happens-before vector clock `b`.
   *
   * `a` happens-before `b` iff:
   *   - For every component i: a[i] <= b[i], AND
   *   - There exists at least one component j where a[j] < b[j].
   *
   * @param a The potentially earlier vector clock.
   * @param b The potentially later vector clock.
   * @return `true` if `a` strictly happens before `b`.
   */
  def happensBefore(a: Map[Int, Int], b: Map[Int, Int]): Boolean =
    val allKeys = a.keySet ++ b.keySet
    val allLeq = allKeys.forall { key =>
      a.getOrElse(key, 0) <= b.getOrElse(key, 0)
    }
    val someStrictlyLess = allKeys.exists { key =>
      a.getOrElse(key, 0) < b.getOrElse(key, 0)
    }
    allLeq && someStrictlyLess

  /**
   * Check whether two vector clocks are concurrent (neither happens before
   * the other).
   *
   * @param a First vector clock.
   * @param b Second vector clock.
   * @return `true` if the events are causally independent.
   */
  def concurrent(a: Map[Int, Int], b: Map[Int, Int]): Boolean =
    !happensBefore(a, b) && !happensBefore(b, a) && a != b

// ---------------------------------------------------------------------------
// Extension methods for fluent vector clock operations
// ---------------------------------------------------------------------------

/**
 * Extension methods on `Map[Int, Int]` so that vector clock operations
 * can be chained in a natural, OOP-like style:
 *
 * {{{
 *   vectorClock.merge(other).increment(myId)
 * }}}
 */
extension (vc: Map[Int, Int])

  /** Component-wise max with another vector clock. */
  def merge(other: Map[Int, Int]): Map[Int, Int] =
    VectorClock.merge(vc, other)

  /** Increment the component for `nodeId`. */
  def increment(nodeId: Int): Map[Int, Int] =
    VectorClock.increment(vc, nodeId)

  /** Test whether this clock causally precedes `other`. */
  def happensBefore(other: Map[Int, Int]): Boolean =
    VectorClock.happensBefore(vc, other)

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/**
 * Sealed message hierarchy for the Peterson-Kearns recovery algorithm.
 *
 * Each case captures one role in the protocol.
 */
enum PKMsg extends AlgorithmMessage:

  /**
   * An application-level message carrying a vector timestamp.
   *
   * In a real system the payload would be an arbitrary serializable value;
   * here we use a String for simulation purposes.
   *
   * @param senderId   The originating process id.
   * @param vectorTime The sender's vector clock at the time of sending.
   * @param payload    Opaque application data.
   */
  case AppMessage(senderId: Int, vectorTime: Map[Int, Int], payload: String)

  /**
   * Command to take a checkpoint.
   *
   * Sent by the runtime (via onTick or an external trigger) to instruct a
   * node to save its current state.
   *
   * @param nodeId The id of the node being asked to checkpoint.
   */
  case TakeCheckpoint(nodeId: Int)

  /**
   * The rollback token that circulates on the ring during recovery.
   *
   * @param failedNode  The id of the process that originally failed.
   * @param incarnation The incarnation number of the failed process after
   *                    restart (used to distinguish successive failures).
   * @param vectorTime  The vector clock of the failed process at its last
   *                    checkpoint (events after this are "lost").
   * @param rollbackSet The set of process ids that have rolled back so far
   *                    during this recovery round.
   */
  case RollbackToken(
      failedNode: Int,
      incarnation: Int,
      vectorTime: Map[Int, Int],
      rollbackSet: Set[Int],
      pass: Int,
      changedInPass: Boolean
  )

  /**
   * Notification that a specific process has failed.
   *
   * In a real system this would come from a failure detector; here the
   * simulation driver sends it explicitly.
   *
   * @param nodeId The id of the failed process.
   */
  case FailureNotice(nodeId: Int)

  /**
   * Notification that a failed process has restarted.
   *
   * @param nodeId The id of the restarted process.
   */
  case RestartNotice(nodeId: Int)

  /**
   * Broadcast message indicating that recovery is complete.
   *
   * @param failedNode  The id of the process whose failure triggered recovery.
   * @param incarnation The recovery-round incarnation for that failed node.
   */
  case RecoveryComplete(failedNode: Int, incarnation: Int)

// ---------------------------------------------------------------------------
// Algorithm implementation
// ---------------------------------------------------------------------------

/**
 * Peterson-Kearns optimistic rollback recovery algorithm.
 *
 * @param totalNodes The total number of processes in the system (N), used
 *                   to initialize vector clock dimensions.
 */
class PetersonKearns(totalNodes: Int) extends DistributedAlgorithm:

  // -----------------------------------------------------------------------
  // Algorithm name
  // -----------------------------------------------------------------------

  override val name: String = "PetersonKearns"

  // -----------------------------------------------------------------------
  // Mutable state -- each field is justified below.
  //
  // All state is actor-local and accessed only within the single-threaded
  // context of the host actor, so no synchronization is required.
  // -----------------------------------------------------------------------

  /**
   * This node's vector clock, mapping every process id to its latest known
   * logical time.
   *
   * var justified: must be updated on every message send (increment own
   * component) and receive (merge with sender's clock).  Using a mutable
   * map avoids creating a new immutable map on every single clock tick,
   * which is the most frequent operation in the algorithm.
   */
  private var vectorClock: scala.collection.mutable.Map[Int, Int] =
    scala.collection.mutable.Map.empty[Int, Int]

  /**
   * History of checkpoints as an immutable list of (incarnation, vectorTime)
   * pairs, most recent first.
   *
   * var justified: reassigned (prepended to) each time a new checkpoint is
   * taken.  The list itself is immutable; only the binding changes.
   */
  private var checkpoints: List[(Int, Map[Int, Int])] = Nil

  /**
   * Log of messages sent by this node since the last checkpoint, stored as
   * (recipientId, vectorTime, payload) triples.
   *
   * var justified: reassigned on every message send (prepend) and cleared
   * on checkpoint.  The list itself is immutable.
   */
  private var messageLog: List[(Int, Map[Int, Int], String)] = Nil

  /**
   * Incarnation counter, incremented on each restart from failure.
   *
   * var justified: monotonically increasing; updated on simulated crash.
   */
  private var incarnation: Int = 0

  /**
   * The id of this node's successor on the logical ring.
   * Set during onInit based on the node's position in the sorted neighbor set.
   *
   * var justified: assigned once during initialization; conceptually final
   * after onInit completes, but must be var because the value is computed
   * at runtime.
   */
  private var ringSuccessor: Option[Int] = None

  /**
   * Whether this node is currently in the recovery phase (has failed and
   * restarted, waiting for the rollback token to complete its circuit).
   *
   * var justified: toggled on failure (true) and when recovery completes
   * (false).
   */
  private var recovering: Boolean = false

  /**
   * Whether this node has rolled back during the current recovery round.
   *
   * var justified: set to true if the rollback token determines this node
   * has orphan events; reset to false when recovery completes.
   */
  private var rolledBack: Boolean = false

  /**
   * The recovery round currently being processed on this node, if any.
   *
   * Represented as (failedNodeId, failedNodeIncarnation). This lets the
   * algorithm distinguish consecutive failures of different nodes, or of the
   * same node across multiple restarts.
   */
  private var activeRecovery: Option[(Int, Int)] = None

  /**
   * Recovery rounds that this node has already completed.
   *
   * Used to deduplicate RecoveryComplete floods without preventing later,
   * distinct recovery rounds from being processed.
   */
  private var completedRecoveries: Set[(Int, Int)] = Set.empty

  /**
   * Running count of algorithm messages sent by this node.
   *
   * var justified: incremented on every send; monotonically increasing.
   */
  private var messagesSent: Long = 0L

  /**
   * Number of periodic ticks since the most recent checkpoint.
   *
   * The simulation has a fixed tick cadence, so a tick-based interval is a
   * simple deterministic checkpoint schedule without introducing wall-clock
   * timers inside the algorithm itself.
   */
  private var ticksSinceCheckpoint: Int = 0

  /** Checkpoint once every N ticks during normal operation. */
  private val checkpointIntervalTicks: Int = 5

  // -----------------------------------------------------------------------
  // Lifecycle hooks
  // -----------------------------------------------------------------------

  /**
   * Initialize the node: set up the vector clock and determine the ring
   * successor.
   *
   * The vector clock is initialized with all components set to zero.
   * The ring successor is the neighbor with the smallest id greater than
   * ours, wrapping around to the smallest id if we are the largest.
   */
  override def onInit(ctx: NodeContext): Unit =
    // Initialize vector clock: one entry per process, all zeros.
    // Build the map from a range using functional combinators.
    vectorClock = scala.collection.mutable.Map.from(
      (0 until totalNodes).map(id => id -> 0).toMap
    )

    // Determine ring successor.
    // Sort all neighbor ids and pick the first one greater than ours;
    // if none exists (we have the largest id), wrap to the smallest.
    val sortedNeighborIds = ctx.neighbors.keys.toList.sorted
    ringSuccessor = sortedNeighborIds match
      case Nil => None // isolated node (degenerate case)
      case ids =>
        val higherIds = ids.filter(_ > ctx.nodeId)
        higherIds.headOption.orElse(ids.headOption)

    ctx.log(s"[PK] Node ${ctx.nodeId} initialized: " +
      s"vectorClock=${vectorClock.toMap}, " +
      s"ringSuccessor=$ringSuccessor, " +
      s"totalNodes=$totalNodes")

    // Take an initial checkpoint so there is always a safe state to roll
    // back to.  This mirrors the common real-world practice of
    // checkpointing on startup.
    takeCheckpointInternal(ctx)
    ticksSinceCheckpoint = 0

  // -----------------------------------------------------------------------
  // Message handling
  // -----------------------------------------------------------------------

  /**
   * Dispatches incoming algorithm messages to the appropriate handler.
   *
   * Uses exhaustive pattern matching on the [[PKMsg]] enum.
   */
  override def onMessage(ctx: NodeContext, from: Int, msg: AlgorithmMessage): Unit =
    msg match
      case m: PKMsg.AppMessage       => handleAppMessage(ctx, from, m)
      case m: PKMsg.TakeCheckpoint   => handleTakeCheckpoint(ctx, m)
      case m: PKMsg.RollbackToken    => handleRollbackToken(ctx, from, m)
      case m: PKMsg.FailureNotice    => handleFailureNotice(ctx, m)
      case m: PKMsg.RestartNotice    => handleRestartNotice(ctx, m)
      case m: PKMsg.RecoveryComplete => handleRecoveryComplete(ctx, from, m)
      case _ =>
        ctx.log(s"[PK] Node ${ctx.nodeId} received unknown message type from $from")

  // -----------------------------------------------------------------------
  // Application message handling
  // -----------------------------------------------------------------------

  /**
   * Process an incoming application message.
   *
   * Steps:
   *   1. Merge our vector clock with the sender's vector clock
   *      (component-wise max captures all causal history).
   *   2. Increment our own component (the receive event).
   *   3. Log the event for simulation observability.
   */
  private def handleAppMessage(ctx: NodeContext, from: Int, msg: PKMsg.AppMessage): Unit =
    ctx.log(s"[PK] Node ${ctx.nodeId} received AppMessage from ${msg.senderId}: " +
      s"payload='${msg.payload}', senderVC=${msg.vectorTime}")

    // Step 1: Merge clocks -- component-wise max using the extension method.
    val mergedImmutable = vectorClock.toMap.merge(msg.vectorTime)
    // Apply merged values back into the mutable map.
    mergedImmutable.foreach { (k, v) => vectorClock(k) = v }

    // Step 2: Increment own component for the receive event.
    vectorClock(ctx.nodeId) = vectorClock.getOrElse(ctx.nodeId, 0) + 1

    ctx.log(s"[PK] Node ${ctx.nodeId} vectorClock after receive: ${vectorClock.toMap}")

  /**
   * Send an application message to a specific neighbor.
   *
   * This is a helper invoked by onTick to simulate application traffic.
   * It increments the local clock component, logs the message, and sends.
   *
   * @param ctx     Node context.
   * @param toId    Recipient node id.
   * @param payload Application data.
   */
  private def sendAppMessage(ctx: NodeContext, toId: Int, payload: String): Unit =
    // Increment own component before sending (the send event).
    vectorClock(ctx.nodeId) = vectorClock.getOrElse(ctx.nodeId, 0) + 1

    val currentVC = vectorClock.toMap
    val msg = PKMsg.AppMessage(
      senderId = ctx.nodeId,
      vectorTime = currentVC,
      payload = payload
    )

    // Log the sent message for potential replay during recovery.
    messageLog = (toId, currentVC, payload) :: messageLog

    ctx.send(toId, msg)
    messagesSent += 1

    ctx.log(s"[PK] Node ${ctx.nodeId} sent AppMessage to $toId: " +
      s"payload='$payload', VC=$currentVC")
    ctx.emitMetric("pk.messages_sent", messagesSent.toDouble)

  // -----------------------------------------------------------------------
  // Checkpoint handling
  // -----------------------------------------------------------------------

  /**
   * Handle an external TakeCheckpoint command.
   *
   * Only processes the command if it is addressed to this node.
   */
  private def handleTakeCheckpoint(ctx: NodeContext, msg: PKMsg.TakeCheckpoint): Unit =
    if msg.nodeId == ctx.nodeId then
      takeCheckpointInternal(ctx)
    else
      ctx.log(s"[PK] Node ${ctx.nodeId} ignoring TakeCheckpoint for node ${msg.nodeId}")

  /**
   * Internal checkpoint logic: save the current incarnation and vector
   * clock snapshot to the checkpoint list, and clear the message log
   * (messages before the checkpoint are safely persisted in the
   * checkpoint state).
   */
  private def takeCheckpointInternal(ctx: NodeContext): Unit =
    val snapshot = vectorClock.toMap
    checkpoints = (incarnation, snapshot) :: checkpoints
    // Clear the message log -- messages sent before this checkpoint are
    // covered by the checkpoint state and do not need to be replayed.
    messageLog = Nil
    ticksSinceCheckpoint = 0

    ctx.log(s"[PK] Node ${ctx.nodeId} took checkpoint #${checkpoints.size}: " +
      s"incarnation=$incarnation, VC=$snapshot")
    ctx.emitMetric("pk.checkpoints", 1.0)

  // -----------------------------------------------------------------------
  // Failure and recovery
  // -----------------------------------------------------------------------

  /**
   * Handle a FailureNotice.
   *
   * If the failure is for *this* node, simulate a crash:
   *   1. Clear transient state (vector clock reset, message log cleared).
   *   2. Restore from the last checkpoint.
   *   3. Increment the incarnation counter.
   *   4. Create a RollbackToken and send it to the ring successor.
   *
   * If the failure is for another node, just log it (the rollback token
   * will arrive via the ring when needed).
   */
  private def handleFailureNotice(ctx: NodeContext, msg: PKMsg.FailureNotice): Unit =
    if msg.nodeId == ctx.nodeId then
      ctx.log(s"[PK] *** Node ${ctx.nodeId} SIMULATING CRASH ***")

      // Save pre-crash state for diagnostics.
      val preCrashVC = vectorClock.toMap

      // Increment incarnation to distinguish this restart from previous lives.
      incarnation += 1
      activeRecovery = Some((ctx.nodeId, incarnation))
      recovering = true
      rolledBack = true

      // Restore from last checkpoint.
      checkpoints match
        case Nil =>
          // No checkpoint available -- reset to initial state.
          ctx.log(s"[PK] Node ${ctx.nodeId} has no checkpoints! " +
            s"Resetting to initial state.")
          vectorClock = scala.collection.mutable.Map.from(
            (0 until totalNodes).map(id => id -> 0).toMap
          )
        case (ckptIncarnation, ckptVC) :: _ =>
          // Restore vector clock from the most recent checkpoint.
          vectorClock = scala.collection.mutable.Map.from(ckptVC)
          ctx.log(s"[PK] Node ${ctx.nodeId} restored from checkpoint " +
            s"(incarnation=$ckptIncarnation): VC=$ckptVC")

      // Clear the message log -- messages sent after the checkpoint are lost.
      messageLog = Nil

      val restartVC = vectorClock.toMap

      ctx.log(s"[PK] Node ${ctx.nodeId} restarted: " +
        s"incarnation=$incarnation, " +
        s"preCrashVC=$preCrashVC, " +
        s"restartVC=$restartVC")

      // Create and send the rollback token to begin the recovery protocol.
      val token: PKMsg.RollbackToken = PKMsg.RollbackToken(
        failedNode = ctx.nodeId,
        incarnation = incarnation,
        vectorTime = restartVC,
        rollbackSet = Set(ctx.nodeId), // we rolled back by definition
        pass = 1,
        changedInPass = false
      )

      ringSuccessor match
        case Some(succId) =>
          ctx.send(succId, token)
          messagesSent += 1
          ctx.log(s"[PK] Node ${ctx.nodeId} sent RollbackToken to successor $succId " +
            s"(pass=${token.pass})")
        case None =>
          // Isolated node -- recovery is trivially complete.
          ctx.log(s"[PK] Node ${ctx.nodeId} has no ring successor; " +
            s"recovery complete.")
          recovering = false
          activeRecovery = None
          completedRecoveries += ((ctx.nodeId, incarnation))

      ctx.emitMetric("pk.messages_sent", messagesSent.toDouble)
    else
      ctx.log(s"[PK] Node ${ctx.nodeId} noted failure of node ${msg.nodeId}")

  /**
   * Handle a RestartNotice (informational; the real recovery logic is
   * driven by the RollbackToken circulating on the ring).
   */
  private def handleRestartNotice(ctx: NodeContext, msg: PKMsg.RestartNotice): Unit =
    ctx.log(s"[PK] Node ${ctx.nodeId} noted restart of node ${msg.nodeId}")

  // -----------------------------------------------------------------------
  // Rollback token processing
  // -----------------------------------------------------------------------

  /**
   * Process an incoming RollbackToken.
   *
   * Each process on the ring must:
   *   1. Determine whether it has "orphan" events -- events that are
   *      causally dependent on events lost by the failed process.
   *   2. If orphan events exist, roll back to the last checkpoint that
   *      does not contain them.
   *   3. Add itself to the rollback set if it rolled back.
   *   4. Forward the (possibly updated) token to the ring successor.
   *   5. If the token has returned to the initiator (failedNode == self),
   *      recovery is complete.
   */
  private def handleRollbackToken(
      ctx: NodeContext,
      from: Int,
      token: PKMsg.RollbackToken
  ): Unit =
    val recoveryId = (token.failedNode, token.incarnation)
    activeRecovery = Some(recoveryId)

    ctx.log(s"[PK] Node ${ctx.nodeId} received RollbackToken from $from: " +
      s"failedNode=${token.failedNode}, " +
      s"incarnation=${token.incarnation}, " +
      s"tokenVC=${token.vectorTime}, " +
      s"rollbackSet=${token.rollbackSet}, " +
      s"pass=${token.pass}, " +
      s"changedInPass=${token.changedInPass}")

    // ---- Check if the token has completed its full circuit ----
    if token.failedNode == ctx.nodeId then
      if token.changedInPass then
        val nextPassToken = token.copy(pass = token.pass + 1, changedInPass = false)
        ringSuccessor match
          case Some(succId) =>
            ctx.send(succId, nextPassToken)
            messagesSent += 1
            ctx.log(s"[PK] Node ${ctx.nodeId} starting rollback pass ${nextPassToken.pass} " +
              s"after observing new rollbacks in pass ${token.pass}")
          case None =>
            ctx.log(s"[PK] Node ${ctx.nodeId} has no ring successor during recovery pass rollover")
        ctx.emitMetric("pk.messages_sent", messagesSent.toDouble)
      else
        // Token has returned to the initiator with a stable dependency frontier.
        ctx.log(s"[PK] *** Node ${ctx.nodeId} RECOVERY COMPLETE " +
          s"(rollback set: ${token.rollbackSet}, passes=${token.pass}) ***")
        recovering = false
        activeRecovery = None
        completedRecoveries += recoveryId

        // Broadcast RecoveryComplete to all neighbors so every node knows.
        val completeMsg = PKMsg.RecoveryComplete(
          failedNode = ctx.nodeId,
          incarnation = token.incarnation
        )
        ctx.broadcast(completeMsg)
        messagesSent += ctx.neighbors.size
        ctx.emitMetric("pk.messages_sent", messagesSent.toDouble)
      return // justified: token circuit complete, no further processing needed

    // ---- Orphan detection ----
    //
    // An orphan event at this node is one that causally depends on an event
    // at the failed node that occurred AFTER the failed node's last
    // checkpoint.  Concretely, if our vector clock's component for the
    // failed node exceeds the same component in the token's vector time,
    // then we have seen events from the failed node that it has now lost.
    val failedNodeId = token.failedNode
    val ourComponentForFailed = vectorClock.getOrElse(failedNodeId, 0)
    val tokenComponentForFailed = token.vectorTime.getOrElse(failedNodeId, 0)

    val hasOrphanEvents = ourComponentForFailed > tokenComponentForFailed

    // Additionally, check for transitive dependencies: if any node in the
    // rollback set has events that we depended on (and those events were
    // lost), we must also roll back.
    val hasTransitiveDependency = token.rollbackSet.exists { rolledBackNode =>
      val ourComp = vectorClock.getOrElse(rolledBackNode, 0)
      val tokenComp = token.vectorTime.getOrElse(rolledBackNode, 0)
      ourComp > tokenComp
    }

    val mustRollBack = hasOrphanEvents || hasTransitiveDependency

    // ---- Perform rollback if needed ----
    val (updatedRollbackSet, updatedVectorTime, changedInPass) =
      if mustRollBack then
        ctx.log(s"[PK] Node ${ctx.nodeId} ROLLING BACK " +
          s"(orphanEvents=$hasOrphanEvents, " +
          s"transitiveDep=$hasTransitiveDependency): " +
          s"ourVC[$failedNodeId]=$ourComponentForFailed > " +
          s"tokenVC[$failedNodeId]=$tokenComponentForFailed")

        rolledBack = true

        // Find the last safe checkpoint: one where our component for the
        // failed node does not exceed the token's value.  This ensures we
        // only keep state that is consistent with what the failed process
        // has retained.
        val safeCheckpoint = checkpoints.find { (_, ckptVC) =>
          ckptVC.getOrElse(failedNodeId, 0) <= tokenComponentForFailed
        }

        safeCheckpoint match
          case Some((ckptInc, ckptVC)) =>
            vectorClock = scala.collection.mutable.Map.from(ckptVC)
            // Discard checkpoints taken after the safe one: they contain
            // orphan state.
            checkpoints = checkpoints.dropWhile { (_, vc) =>
              vc.getOrElse(failedNodeId, 0) > tokenComponentForFailed
            }
            messageLog = Nil
            ctx.log(s"[PK] Node ${ctx.nodeId} rolled back to checkpoint " +
              s"(incarnation=$ckptInc): VC=$ckptVC")
          case None =>
            // No safe checkpoint exists -- reset to initial state.
            ctx.log(s"[PK] Node ${ctx.nodeId} has no safe checkpoint! " +
              s"Resetting to initial state.")
            vectorClock = scala.collection.mutable.Map.from(
              (0 until totalNodes).map(id => id -> 0).toMap
            )
            checkpoints = Nil
            messageLog = Nil

        ctx.emitMetric("pk.rollbacks", 1.0)

        (
          token.rollbackSet + ctx.nodeId,
          token.vectorTime.merge(vectorClock.toMap),
          true
        )
      else
        ctx.log(s"[PK] Node ${ctx.nodeId} does NOT need to roll back " +
          s"(ourVC[$failedNodeId]=$ourComponentForFailed <= " +
          s"tokenVC[$failedNodeId]=$tokenComponentForFailed)")
        (token.rollbackSet, token.vectorTime, token.changedInPass)

    // ---- Forward the token to our ring successor ----
    val updatedToken: PKMsg.RollbackToken = PKMsg.RollbackToken(
      failedNode = token.failedNode,
      incarnation = token.incarnation,
      vectorTime = updatedVectorTime,
      rollbackSet = updatedRollbackSet,
      pass = token.pass,
      changedInPass = changedInPass
    )

    ringSuccessor match
      case Some(succId) =>
        ctx.send(succId, updatedToken)
        messagesSent += 1
        ctx.log(s"[PK] Node ${ctx.nodeId} forwarded RollbackToken to successor $succId " +
          s"(pass=${updatedToken.pass}, changedInPass=${updatedToken.changedInPass})")
      case None =>
        ctx.log(s"[PK] WARNING: Node ${ctx.nodeId} has no ring successor!")

    ctx.emitMetric("pk.messages_sent", messagesSent.toDouble)

  // -----------------------------------------------------------------------
  // Recovery completion
  // -----------------------------------------------------------------------

  /**
   * Handle a RecoveryComplete broadcast.
   *
   * Each node records that recovery is done and forwards the message to
   * neighbors that haven't seen it yet (simple flooding with per-round
   * dedup via [[completedRecoveries]]).
   */
  private def handleRecoveryComplete(
      ctx: NodeContext,
      from: Int,
      msg: PKMsg.RecoveryComplete
  ): Unit =
    val recoveryId = (msg.failedNode, msg.incarnation)

    if completedRecoveries.contains(recoveryId) then
      // Already know about this recovery -- deduplicate.
      ctx.log(s"[PK] Node ${ctx.nodeId} ignoring duplicate RecoveryComplete " +
        s"for node ${msg.failedNode} incarnation ${msg.incarnation}")
      return // justified: dedup prevents infinite broadcast loops

    ctx.log(s"[PK] Node ${ctx.nodeId} acknowledges recovery of node ${msg.failedNode} " +
      s"(incarnation=${msg.incarnation})")
    recovering = false
    rolledBack = false
    activeRecovery = None
    completedRecoveries += recoveryId

    // Forward to all neighbors except the sender to propagate the
    // completion notification across the entire network.
    val forwardTargets = ctx.neighbors.keys.toList.filter(_ != from)
    forwardTargets.foreach { neighborId =>
      ctx.send(neighborId, msg)
      messagesSent += 1
    }
    ctx.emitMetric("pk.messages_sent", messagesSent.toDouble)

  // -----------------------------------------------------------------------
  // Periodic tick -- simulate application traffic and checkpointing
  // -----------------------------------------------------------------------

  /**
   * On each tick, the node sends an application message to its ring
   * successor (simulating normal operation).
   *
   * The tick is suppressed if the node is currently recovering, because
   * a recovering node should not generate new application events until
   * a consistent state has been established.
   */
  override def onTick(ctx: NodeContext): Unit =
    if recovering then
      ctx.log(s"[PK] Node ${ctx.nodeId} skipping tick (recovering)")
      return // justified: recovering nodes must not generate new events

    ticksSinceCheckpoint += 1
    if ticksSinceCheckpoint >= checkpointIntervalTicks then
      takeCheckpointInternal(ctx)

    // Send an application message to the ring successor if available.
    ringSuccessor.foreach { succId =>
      sendAppMessage(
        ctx,
        succId,
        s"tick-${vectorClock.getOrElse(ctx.nodeId, 0)}"
      )
    }

  // -----------------------------------------------------------------------
  // Termination check
  // -----------------------------------------------------------------------

  /**
   * The algorithm is considered complete on this node when a recovery
   * round has finished.
   *
   * Note: if no failure has been injected, the algorithm never
   * "completes" on its own -- the simulation driver must inject a
   * FailureNotice to trigger the recovery protocol.
   */
  override def isComplete(ctx: NodeContext): Boolean =
    activeRecovery.isEmpty && completedRecoveries.nonEmpty
