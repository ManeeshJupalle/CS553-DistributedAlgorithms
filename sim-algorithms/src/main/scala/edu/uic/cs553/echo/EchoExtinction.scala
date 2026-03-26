package edu.uic.cs553.echo

/**
 * EchoExtinction.scala -- Echo Algorithm with Extinction for leader election
 * in arbitrary undirected networks.
 *
 * Algorithm overview
 * ------------------
 * The Echo/Extinction algorithm elects the node with the highest id as the
 * leader in an arbitrary connected undirected graph.  It works by running
 * multiple concurrent *waves*, each identified by the id of the node that
 * initiated it.  Waves with smaller ids are "extinguished" when they
 * encounter a wave with a larger id, guaranteeing that only the wave
 * initiated by the highest-id node survives and its initiator becomes the
 * leader.
 *
 * Phase 1 -- Wave propagation
 *   - Every initiator broadcasts Wave(myId, myId) to all neighbors.
 *   - A non-initiator that receives the first Wave(q, _) joins wave q,
 *     sets the sender as its parent, and forwards Wave(q, myId) to all
 *     other neighbors.
 *
 * Phase 2 -- Extinction
 *   When a node currently in wave q receives Wave(r, _):
 *     - r > q : abandon wave q, join wave r, make sender the new parent,
 *               forward Wave(r, myId) to all neighbors except sender.
 *     - r < q : send EchoReply(q, myId) back immediately (lets the
 *               inferior wave collapse faster).
 *     - r == q : this is from a neighbor in the same wave; send
 *                EchoReply(q, myId) back and count it as one handled
 *                neighbor.
 *
 * Phase 3 -- Echo convergence
 *   A node sends EchoReply(waveId, myId) to its parent when it has
 *   received replies from all expected neighbors.  When the initiator of
 *   the surviving wave receives all its echoes, it declares itself the
 *   leader and broadcasts a LeaderAnnouncement.
 *
 * Complexity
 *   - Message complexity : O(n * E) in the worst case (every edge can
 *     carry one message per surviving wave).
 *   - Time complexity    : O(diameter) once extinction is over.
 *
 * Coding standards
 * ----------------
 *   - Scala 3.3.4 syntax (enum, extension methods, `*` imports).
 *   - No `while`/`for` loops with induction variables.
 *   - Every `var` carries a justifying comment.
 *   - Extensive comments explain each state transition.
 */

import akka.actor.{Actor, ActorRef, Props, Timers}
import edu.uic.cs553.algorithm.*

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/**
 * Sealed message hierarchy for the Echo/Extinction algorithm.
 *
 * Using a Scala 3 enum gives us exhaustive pattern matching and compact
 * syntax while still extending the runtime's [[AlgorithmMessage]] base.
 */
enum EchoMsg extends AlgorithmMessage:

  /**
   * Wave propagation message.
   *
   * @param initiatorId The id of the node that originally started this wave.
   *                    Used to compare wave strength (higher id wins).
   * @param senderId    The id of the immediate sender so the receiver can
   *                    record its parent without consulting the envelope.
   */
  case Wave(initiatorId: Int, senderId: Int)

  /**
   * Echo reply message sent back toward the wave initiator.
   *
   * @param initiatorId Identifies which wave this echo belongs to.
   * @param senderId    The id of the immediate sender.
   */
  case EchoReply(initiatorId: Int, senderId: Int)

  /**
   * Announcement broadcast by the elected leader to inform all nodes.
   *
   * @param leaderId The id of the node that won the election.
   */
  case LeaderAnnouncement(leaderId: Int)

// ---------------------------------------------------------------------------
// Algorithm implementation
// ---------------------------------------------------------------------------

/**
 * Echo/Extinction leader-election algorithm.
 *
 * @param isInitiator Whether this node should proactively start its own wave
 *                    on initialization.  At least one node must be an
 *                    initiator for the algorithm to make progress; typically
 *                    multiple (or all) nodes are initiators.
 */
class EchoExtinction(isInitiator: Boolean) extends DistributedAlgorithm:

  // -----------------------------------------------------------------------
  // Algorithm name (used in logs and metric prefixes)
  // -----------------------------------------------------------------------

  override val name: String = "EchoExtinction"

  // -----------------------------------------------------------------------
  // Mutable state -- each field is justified below.
  //
  // All state is actor-local and accessed only within the single-threaded
  // context of the host actor, so no synchronization is required.
  // -----------------------------------------------------------------------

  /**
   * The wave this node currently participates in.
   * -1 means idle (has not yet received any wave message).
   *
   * var justified: updated whenever the node joins a new wave or is
   * extinguished by a stronger wave -- the identity of the current wave
   * changes dynamically as the algorithm progresses.
   */
  private var currentWaveId: Int = -1

  /**
   * Parent node in the current spanning tree (the node from which this
   * node first received the wave it is currently participating in).
   *
   * var justified: reassigned on extinction (when the node abandons its
   * current wave and joins a stronger one with a new parent).
   */
  private var parent: Option[Int] = None

  /**
   * Number of EchoReply messages this node expects before it can send
   * its own echo back to its parent.
   *
   * var justified: reset whenever the node joins or switches to a new wave,
   * because the set of children may change.
   */
  private var expectedEchoes: Int = 0

  /**
   * Number of EchoReply messages received so far for the current wave.
   *
   * var justified: incremented on each valid EchoReply; reset on wave
   * switch.
   */
  private var receivedEchoes: Int = 0

  /**
   * Whether the election has been decided (a leader has been determined
   * and announced).
   *
   * var justified: flipped to true exactly once when the leader
   * announcement is received (or generated by the winning initiator).
   */
  private var decided: Boolean = false

  /**
   * The id of the elected leader, populated once the election concludes.
   *
   * var justified: assigned exactly once when the LeaderAnnouncement
   * arrives (or is generated).
   */
  private var electedLeader: Option[Int] = None

  /**
   * Whether this node has already seen and processed a LeaderAnnouncement,
   * used to avoid infinite broadcast loops in non-tree topologies.
   *
   * var justified: set to true exactly once when the first
   * LeaderAnnouncement is processed; monotonic.
   */
  private var announcementSeen: Boolean = false

  /**
   * Running count of algorithm messages sent by this node, used for the
   * `messages_sent` metric.
   *
   * var justified: incremented on every send; monotonically increasing.
   */
  private var messagesSent: Long = 0L

  /**
   * Counter for how many times this node was extinguished (abandoned a
   * weaker wave in favor of a stronger one).
   *
   * var justified: incremented on each extinction event; monotonic.
   */
  private var extinctionCount: Int = 0

  /**
   * Timestamp (System.nanoTime) when the algorithm started on this node.
   * Used to compute `election_time_ms`.
   *
   * var justified: set once on init; read once on completion.
   */
  private var startTimeNanos: Long = 0L

  // -----------------------------------------------------------------------
  // Lifecycle hooks
  // -----------------------------------------------------------------------

  /**
   * Called once when the hosting actor starts.
   *
   * If this node is an initiator it immediately broadcasts Wave(myId, myId)
   * to all neighbors and prepares to collect echoes from them.
   */
  override def onInit(ctx: NodeContext): Unit =
    startTimeNanos = System.nanoTime()

    if isInitiator then
      currentWaveId = ctx.nodeId
      expectedEchoes = ctx.neighbors.size
      receivedEchoes = 0
      parent = None // initiators have no parent

      ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} INITIATING wave ${ctx.nodeId}, " +
        s"expecting $expectedEchoes echoes")

      // Broadcast Wave to all neighbors.
      val waveMsg = EchoMsg.Wave(initiatorId = ctx.nodeId, senderId = ctx.nodeId)
      ctx.broadcast(waveMsg)
      messagesSent += ctx.neighbors.size

      ctx.emitMetric("echo.waves_started", 1.0)
    else
      ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} waiting (non-initiator)")

  // -----------------------------------------------------------------------
  // Message handling
  // -----------------------------------------------------------------------

  /**
   * Dispatches incoming algorithm messages to the appropriate handler.
   *
   * Uses pattern matching on the [[EchoMsg]] enum for exhaustive coverage.
   */
  override def onMessage(ctx: NodeContext, from: Int, msg: AlgorithmMessage): Unit =
    msg match
      case w: EchoMsg.Wave               => handleWave(ctx, from, w)
      case e: EchoMsg.EchoReply          => handleEchoReply(ctx, from, e)
      case a: EchoMsg.LeaderAnnouncement => handleLeaderAnnouncement(ctx, from, a)
      case _ =>
        ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} received unknown message type from $from")

  // -----------------------------------------------------------------------
  // Wave handling
  // -----------------------------------------------------------------------

  /**
   * Process an incoming Wave message.
   *
   * Four cases depending on the relationship between the incoming wave id
   * and our current wave id:
   *
   *   1. We are idle (currentWaveId == -1): join the wave.
   *   2. Incoming wave is stronger (waveId > currentWaveId): EXTINCTION --
   *      abandon current wave and join the stronger one.
   *   3. Incoming wave is weaker (waveId < currentWaveId): send an
   *      immediate EchoReply to help the weaker wave collapse.
   *   4. Same wave (waveId == currentWaveId): neighbor in our tree; send
   *      EchoReply and count it.
   */
  private def handleWave(ctx: NodeContext, from: Int, wave: EchoMsg.Wave): Unit =
    val waveId = wave.initiatorId

    if currentWaveId == -1 then
      // ---- Case 1: Idle -- join this wave ----
      joinWave(ctx, from, waveId)

    else if waveId > currentWaveId then
      // ---- Case 2: Extinction -- stronger wave overrides ours ----
      ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} EXTINCTION: abandoning wave " +
        s"$currentWaveId for stronger wave $waveId from node $from")
      extinctionCount += 1
      ctx.emitMetric("echo.extinctions", extinctionCount.toDouble)
      joinWave(ctx, from, waveId)

    else if waveId < currentWaveId then
      // ---- Case 3: Weaker wave -- send immediate echo to let it collapse ----
      ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} rejecting weaker wave $waveId " +
        s"(current: $currentWaveId), sending EchoReply to $from")
      ctx.send(from, EchoMsg.EchoReply(initiatorId = waveId, senderId = ctx.nodeId))
      messagesSent += 1

    else
      // ---- Case 4: Same wave -- neighbor in our spanning tree ----
      ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} received Wave from same-wave " +
        s"neighbor $from (wave $waveId), sending EchoReply")
      ctx.send(from, EchoMsg.EchoReply(initiatorId = currentWaveId, senderId = ctx.nodeId))
      messagesSent += 1

    // After every message, emit the running message count.
    ctx.emitMetric("echo.messages_sent", messagesSent.toDouble)

  /**
   * Join a wave: set parent, forward Wave to all neighbors except the
   * sender, and configure echo expectations.
   *
   * This is factored out because both "idle join" and "extinction join"
   * perform the same steps.
   */
  private def joinWave(ctx: NodeContext, from: Int, waveId: Int): Unit =
    currentWaveId = waveId
    parent = Some(from)
    receivedEchoes = 0

    // We forward Wave to every neighbor *except* the sender.
    // The number of neighbors excluding the sender is how many echoes we expect.
    val forwardTargets: List[Int] =
      ctx.neighbors.keys.toList.filter(_ != from)

    expectedEchoes = forwardTargets.size

    ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} joined wave $waveId via parent $from, " +
      s"forwarding to ${forwardTargets.size} neighbors, expecting $expectedEchoes echoes")

    // Forward Wave to all other neighbors.
    val waveMsg = EchoMsg.Wave(initiatorId = waveId, senderId = ctx.nodeId)
    forwardTargets.foreach { neighborId =>
      ctx.send(neighborId, waveMsg)
      messagesSent += 1
    }

    // Edge case: if there are no other neighbors (leaf node), we can
    // immediately echo back to our parent.
    if expectedEchoes == 0 then
      sendEchoToParent(ctx)

  // -----------------------------------------------------------------------
  // EchoReply handling
  // -----------------------------------------------------------------------

  /**
   * Process an incoming EchoReply message.
   *
   * We only count echoes that belong to our current wave.  Stale echoes
   * from a previous (extinguished) wave are silently discarded.
   *
   * When all expected echoes have arrived:
   *   - If we are the initiator of this wave: we are the LEADER.
   *   - Otherwise: forward the echo to our parent.
   */
  private def handleEchoReply(ctx: NodeContext, from: Int, echo: EchoMsg.EchoReply): Unit =
    if echo.initiatorId != currentWaveId then
      // Stale echo from an extinguished wave -- discard.
      ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} discarding stale EchoReply " +
        s"for wave ${echo.initiatorId} (current: $currentWaveId)")
      return // justified: early return for stale message that cannot affect algorithm state

    receivedEchoes += 1
    ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} received EchoReply from $from " +
      s"for wave $currentWaveId ($receivedEchoes/$expectedEchoes)")

    if receivedEchoes >= expectedEchoes then
      // All echoes collected for this wave.
      if isInitiator && currentWaveId == ctx.nodeId then
        // We are the initiator of the surviving wave -- we are the leader!
        declareLeader(ctx)
      else
        // Forward echo up to our parent.
        sendEchoToParent(ctx)

    ctx.emitMetric("echo.messages_sent", messagesSent.toDouble)

  /**
   * Send an EchoReply to this node's parent in the spanning tree.
   *
   * Precondition: `parent` must be Some(_).  The only scenario where
   * parent is None is for initiators, which never call this method when
   * their own wave is the surviving one (they call declareLeader instead).
   */
  private def sendEchoToParent(ctx: NodeContext): Unit =
    parent match
      case Some(parentId) =>
        ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} sending EchoReply to parent " +
          s"$parentId for wave $currentWaveId")
        ctx.send(parentId, EchoMsg.EchoReply(
          initiatorId = currentWaveId,
          senderId = ctx.nodeId
        ))
        messagesSent += 1
      case None =>
        // Defensive: this should only happen if an initiator's wave was
        // extinguished and then echoes arrive for a wave it adopted.
        ctx.log(s"[EchoExtinction] WARNING: Node ${ctx.nodeId} has no parent for " +
          s"wave $currentWaveId -- cannot send echo")

  // -----------------------------------------------------------------------
  // Leader declaration and announcement
  // -----------------------------------------------------------------------

  /**
   * Declare this node as the elected leader and broadcast a
   * [[EchoMsg.LeaderAnnouncement]] to all neighbors.
   */
  private def declareLeader(ctx: NodeContext): Unit =
    val elapsedMs = (System.nanoTime() - startTimeNanos) / 1_000_000.0

    electedLeader = Some(ctx.nodeId)
    decided = true
    announcementSeen = true

    ctx.log(s"[EchoExtinction] *** Node ${ctx.nodeId} ELECTED as leader " +
      s"(wave $currentWaveId survived) in ${elapsedMs}ms ***")

    ctx.emitMetric("echo.election_time_ms", elapsedMs)

    // Broadcast the announcement to all neighbors.
    val announcement = EchoMsg.LeaderAnnouncement(leaderId = ctx.nodeId)
    ctx.broadcast(announcement)
    messagesSent += ctx.neighbors.size
    ctx.emitMetric("echo.messages_sent", messagesSent.toDouble)

  /**
   * Process an incoming LeaderAnnouncement.
   *
   * Each node records the leader and forwards the announcement to all
   * neighbors except the sender.  The [[announcementSeen]] flag prevents
   * infinite forwarding loops in non-tree topologies.
   */
  private def handleLeaderAnnouncement(
      ctx: NodeContext,
      from: Int,
      announcement: EchoMsg.LeaderAnnouncement
  ): Unit =
    if announcementSeen then
      // Already processed -- deduplicate.
      ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} ignoring duplicate " +
        s"LeaderAnnouncement for leader ${announcement.leaderId}")
      return // justified: dedup prevents infinite broadcast loops

    // Record the leader.
    electedLeader = Some(announcement.leaderId)
    decided = true
    announcementSeen = true

    val elapsedMs = (System.nanoTime() - startTimeNanos) / 1_000_000.0

    ctx.log(s"[EchoExtinction] Node ${ctx.nodeId} acknowledges leader " +
      s"${announcement.leaderId} (elapsed ${elapsedMs}ms)")
    ctx.emitMetric("echo.election_time_ms", elapsedMs)

    // Forward to all neighbors except the one who sent it to us.
    val forwardTargets = ctx.neighbors.keys.toList.filter(_ != from)
    forwardTargets.foreach { neighborId =>
      ctx.send(neighborId, announcement)
      messagesSent += 1
    }
    ctx.emitMetric("echo.messages_sent", messagesSent.toDouble)

  // -----------------------------------------------------------------------
  // Termination check
  // -----------------------------------------------------------------------

  /**
   * The algorithm is complete on this node when a leader has been decided.
   */
  override def isComplete(ctx: NodeContext): Boolean = decided
