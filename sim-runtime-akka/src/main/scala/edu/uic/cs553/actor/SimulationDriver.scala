package edu.uic.cs553.actor

import akka.actor.{ActorSystem, ActorRef}
import akka.pattern.ask
import akka.util.Timeout
import edu.uic.cs553.config.SimConfig
import edu.uic.cs553.graph.{SimGraph, GraphGenerator, GraphSerializer}
import edu.uic.cs553.algorithm.DistributedAlgorithm
import edu.uic.cs553.echo.EchoExtinction
import edu.uic.cs553.petersonkearns.PetersonKearns
import edu.uic.cs553.metrics.MetricsCollector
import edu.uic.cs553.pdf.{DistributionFamily, PDFSampler}
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}
import scala.util.Try

/**
 * SimulationDriver.scala -- Orchestrator for the distributed simulation.
 *
 * Design rationale
 * ----------------
 * The SimulationDriver is the "main" entry point that wires together all
 * the components of the simulator:
 *
 *   1. **Graph generation**: creates the communication topology from
 *      configuration (Erdos-Renyi random graph or ring).
 *   2. **Actor creation**: instantiates one [[NodeActor]] per graph vertex
 *      inside an Akka Classic ActorSystem.
 *   3. **Algorithm binding**: creates the appropriate [[DistributedAlgorithm]]
 *      instances (EchoExtinction or PetersonKearns) and attaches them to
 *      each node.
 *   4. **Initialization**: sends [[NodeActor.Init]] to every actor with
 *      neighbor refs, edge labels, PDFs, and algorithm instances.
 *   5. **Failure injection**: schedules crash failures for Peterson-Kearns
 *      experiments (if configured).
 *   6. **Runtime management**: waits for the configured duration, then
 *      sends GracefulStop to all actors and collects metrics.
 *
 * The driver is intentionally stateless (an object with a single `run`
 * method) to keep the simulation lifecycle simple and predictable.
 *
 * Coding standards
 * ----------------
 *   - Scala 3.3.4 syntax (given/using, wildcard imports with `*`).
 *   - No `while`/`for` loops with induction variables -- map, flatMap,
 *     foldLeft, foreach, filter, collect only.
 *   - Minimal `var` usage (none in this file -- all state is local vals).
 */
object SimulationDriver:

  /**
   * Run a complete simulation from start to finish.
   *
   * This method blocks for the configured duration and then performs
   * an orderly shutdown.  It is designed to be called from the CLI
   * entry point ([[edu.uic.cs553.SimMain]]).
   *
   * @param config The simulation configuration parsed from a HOCON file.
   */
  def run(config: SimConfig): Unit =
    println(s"[SimulationDriver] Starting simulation")
    println(s"  Algorithm:  ${config.algorithm}")
    println(s"  Topology:   ${config.graph.topology}")
    println(s"  Nodes:      ${config.graph.nodeCount}")
    println(s"  Duration:   ${config.durationSeconds}s")
    println(s"  Initiators: ${config.initiators}")
    println()

    // ------------------------------------------------------------------
    // Step 1: Generate the communication graph from configuration.
    // ------------------------------------------------------------------

    // Build the node-level PDF table once so the graph generator can assign
    // per-node distributions without re-parsing config on every call.
    val basePdf: Map[String, Double] = resolveBasePdf(config)
    val pdfFor: Int => Map[String, Double] = (nodeId: Int) =>
      config.traffic.perNodeOverrides.getOrElse(nodeId, basePdf)

    val graph: SimGraph = config.graphLoadFrom match
      // If a pre-generated graph file is configured, load it directly.  This
      // covers the NetGameSim-style "import an existing artifact" workflow.
      case Some(path) =>
        println(s"[SimulationDriver] Loading graph from $path")
        GraphSerializer.fromFile(path)

      case None =>
        config.graph.topology match
          case "ring" =>
            println("[SimulationDriver] Generating ring topology")
            GraphGenerator.generateRing(
              nodeCount     = config.graph.nodeCount,
              defaultLabels = config.defaultEdgeLabels,
              pdfFor        = pdfFor
            )

          case _ =>
            println("[SimulationDriver] Generating Erdos-Renyi random graph")
            GraphGenerator.generateErdosRenyi(
              nodeCount       = config.graph.nodeCount,
              edgeProbability = config.graph.edgeProbability,
              seed            = config.graph.seed,
              ensureConnected = config.graph.ensureConnected,
              defaultLabels   = config.defaultEdgeLabels,
              pdfFor          = pdfFor
            ).asUndirected

    println(s"[SimulationDriver] Graph generated: " +
            s"${graph.nodes.size} nodes, ${graph.edges.size} edges")

    // ------------------------------------------------------------------
    // Step 2: Serialize the graph to JSON for reproducibility / debugging.
    // ------------------------------------------------------------------

    val outputDir = "output"
    val graphPath = s"$outputDir/graph-${config.algorithm}-${config.graph.nodeCount}n.json"
    println(s"[SimulationDriver] Saving graph to $graphPath")
    GraphSerializer.toFile(graph, graphPath)

    // ------------------------------------------------------------------
    // Step 3: Create the Akka ActorSystem.
    // ------------------------------------------------------------------

    val system = ActorSystem("distributed-sim")
    println("[SimulationDriver] ActorSystem created")

    // ------------------------------------------------------------------
    // Step 4: Create the shared MetricsCollector.
    // ------------------------------------------------------------------

    val metrics = new MetricsCollector()

    // ------------------------------------------------------------------
    // Step 5: Create one NodeActor per graph node.
    //
    // We first create all actors, then send Init messages in a second
    // pass, because Init requires ActorRefs of neighbors which are only
    // available after all actors exist.
    // ------------------------------------------------------------------

    val actors: Map[Int, ActorRef] =
      graph.nodes.map { node =>
        node.id -> system.actorOf(
          NodeActor.props(node.id, metrics),
          name = s"node-${node.id}"
        )
      }.toMap

    println(s"[SimulationDriver] Created ${actors.size} NodeActors")

    // ------------------------------------------------------------------
    // Step 6: Determine initiator set from configuration.
    //
    // "all" means every node is an initiator.  Otherwise, parse a
    // comma-separated list of node ids.
    // ------------------------------------------------------------------

    val initiatorIds: Set[Int] = config.initiators match
      case "all" => graph.nodes.map(_.id).toSet
      case csv   =>
        csv.split(",").toList
          .map(_.trim)
          .filter(_.nonEmpty)
          .map(_.toInt)
          .toSet

    println(s"[SimulationDriver] Initiators: $initiatorIds")

    // ------------------------------------------------------------------
    // Step 7: Build algorithm instances for each node.
    //
    // The algorithm factory depends on the config.algorithm string.
    // Each node gets its own instance because algorithms carry per-node
    // mutable state.
    // ------------------------------------------------------------------

    val algorithmFactory: Int => List[DistributedAlgorithm] = config.algorithm match
      case "echo-extinction" =>
        // Echo with Extinction: each node gets an EchoExtinction instance.
        // Initiator flag depends on whether the node id is in the set.
        (nodeId: Int) => List(new EchoExtinction(isInitiator = initiatorIds.contains(nodeId)))

      case "peterson-kearns" =>
        // Peterson-Kearns: requires ring topology.  Each node receives
        // totalNodes so it can initialize a full-dimension vector clock.
        // The ring successor is computed inside onInit from the neighbor set.
        val n = config.graph.nodeCount
        (nodeId: Int) =>
          List(new PetersonKearns(n))

      case other =>
        println(s"[SimulationDriver] WARNING: unknown algorithm '$other', using echo-extinction")
        (nodeId: Int) => List(new EchoExtinction(isInitiator = initiatorIds.contains(nodeId)))

    // ------------------------------------------------------------------
    // Step 8: Send Init message to each actor.
    //
    // For each node, compute:
    //   - neighbors: Map[Int, ActorRef] of adjacent nodes.
    //   - directional inbound and outbound edge-label maps.
    //   - pdf: message probability distribution.
    //   - tick configuration.
    //   - algorithm instances.
    // ------------------------------------------------------------------

    graph.nodes.foreach { node =>
      // Compute neighbor ids reachable via outgoing edges.
      val neighborIds: List[Int] = graph.outNeighbors(node.id)

      // Compute inbound edge labels: for each neighbor that has an edge
      // TO this node, what message types are allowed?
      val inboundLabels: Map[Int, Set[String]] =
        graph.inNeighbors(node.id).map { fromId =>
          fromId -> graph.edgeLabels(fromId, node.id)
        }.toMap

      // Merge inbound and outbound neighbor sets.  In an undirected graph
      // these are the same; in a directed graph they may differ.
      // We take the union for the neighbor map.
      val allNeighborIds = (neighborIds ++ graph.inNeighbors(node.id)).distinct
      val allNeighborRefs: Map[Int, ActorRef] =
        allNeighborIds.flatMap(nid => actors.get(nid).map(nid -> _)).toMap

      // Edge labels from this node to each outbound neighbor.
      val outboundLabels: Map[Int, Set[String]] =
        neighborIds.map { toId =>
          toId -> graph.edgeLabels(node.id, toId)
        }.toMap

      val algorithms = algorithmFactory(node.id)

      // Apply per-node PDF override if configured; otherwise fall back to
      // the node's own PDF captured in the graph (set by the generator).
      val nodePdf: Map[String, Double] =
        config.traffic.perNodeOverrides.getOrElse(node.id, node.pdf)

      val initMsg = NodeActor.Init(
        neighbors              = allNeighborRefs,
        inboundAllowedOnEdge   = inboundLabels,
        outboundAllowedOnEdge  = outboundLabels,
        pdf                    = nodePdf,
        tickEnabled            = config.traffic.tickIntervalMs > 0,
        tickInterval           = config.traffic.tickIntervalMs.milliseconds,
        seed                   = config.graph.seed + node.id, // Per-node deterministic seed
        algorithms             = algorithms
      )

      actors(node.id) ! initMsg
    }

    println("[SimulationDriver] Init messages sent to all actors")

    // ------------------------------------------------------------------
    // Step 9: Schedule failure injections (if configured).
    //
    // For each (timestamp, nodeId) pair, schedule an ExternalInput("FAIL")
    // message to be sent to the target actor after the specified delay.
    // ------------------------------------------------------------------

    // ------------------------------------------------------------------
    // Step 9b: Schedule external input stimuli (input-node injections).
    //
    // These are non-failure messages delivered from the driver to named
    // target nodes at specific times.  They support the "input nodes accept
    // injected messages from the driver" computation-initiation mechanism
    // required by the project spec.
    // ------------------------------------------------------------------

    if config.externalInputs.nonEmpty then
      println(s"[SimulationDriver] Scheduling ${config.externalInputs.size} external input events")

      implicit val extInputEc: scala.concurrent.ExecutionContext = system.dispatcher

      config.externalInputs.foreach { spec =>
        actors.get(spec.nodeId).foreach { ref =>
          system.scheduler.scheduleOnce(spec.atMillis.milliseconds) {
            println(
              s"[SimulationDriver] External input -> node ${spec.nodeId} at " +
              s"t=${spec.atMillis}ms: kind=${spec.kind} payload='${spec.payload}'"
            )
            ref ! NodeActor.ExternalInput(spec.kind, spec.payload)
            metrics.recordAlgorithmEvent("simulation", s"external-input-node-${spec.nodeId}")
          }
        }
      }

    if config.failures.enabled then
      println(s"[SimulationDriver] Scheduling ${config.failures.injectAt.size} failure injections")

      // Use the system's dispatcher for scheduled tasks.
      implicit val ec: scala.concurrent.ExecutionContext = system.dispatcher

      // Zip the injection timestamps with the fail-node ids.
      // If there are more timestamps than nodes (or vice versa), take the
      // shorter of the two lists and cycle through fail nodes.
      val failSchedule: List[(Long, Int)] =
        if config.failures.failNodes.isEmpty then Nil
        else
          config.failures.injectAt.zipWithIndex.map { (timeMs, idx) =>
            val nodeId = config.failures.failNodes(idx % config.failures.failNodes.size)
            (timeMs, nodeId)
          }

      failSchedule.foreach { (delayMs, nodeId) =>
        actors.get(nodeId).foreach { ref =>
          system.scheduler.scheduleOnce(delayMs.milliseconds) {
            println(s"[SimulationDriver] Injecting failure at node $nodeId (t=${delayMs}ms)")
            ref ! NodeActor.ExternalInput("FAIL", s"scheduled-crash-at-$delayMs")
            metrics.recordAlgorithmEvent("simulation", s"failure-injected-node-$nodeId")
          }
        }
      }

    // ------------------------------------------------------------------
    // Step 10: Wait until completion or the configured maximum duration.
    // ------------------------------------------------------------------

    println(s"[SimulationDriver] Simulation running for up to ${config.durationSeconds} seconds...")

    val maxFailureDelayMs =
      if config.failures.enabled && config.failures.injectAt.nonEmpty then config.failures.injectAt.max
      else 0L

    val maxExternalInputDelayMs =
      if config.externalInputs.nonEmpty then config.externalInputs.map(_.atMillis).max
      else 0L

    // Hold the driver open until every scheduled driver-side event -- both
    // failures and external inputs -- has had a chance to fire.  Otherwise
    // an early Echo/Extinction convergence could cause the simulation to
    // stop before later stimuli arrive at their target nodes.
    val minimumRuntimeMs = math.max(maxFailureDelayMs, maxExternalInputDelayMs)

    waitForCompletionOrTimeout(
      system = system,
      actors = actors,
      maxDuration = config.durationSeconds.seconds,
      minimumRuntime = minimumRuntimeMs.milliseconds
    )

    // ------------------------------------------------------------------
    // Step 11: Send GracefulStop to all actors.
    // ------------------------------------------------------------------

    println("[SimulationDriver] Sending GracefulStop to all actors")
    actors.values.foreach(_ ! NodeActor.GracefulStop)

    // Give actors a moment to drain their mailboxes before printing metrics.
    // NOTE: `Thread.sleep` lives here in the SimulationDriver (an orchestrator
    // object on the main thread), NOT inside any actor's receive loop.  Actors
    // in this project never block; see NodeActor for the corresponding Akka
    // Timers-based scheduling.
    Thread.sleep(2000L)

    // ------------------------------------------------------------------
    // Step 12: Print metrics summary.
    // ------------------------------------------------------------------

    println()
    metrics.printSummary()

    // ------------------------------------------------------------------
    // Step 13: Shutdown the ActorSystem cleanly.
    // ------------------------------------------------------------------

    println("[SimulationDriver] Shutting down ActorSystem")
    system.terminate()
    // Scale the timeout with node count to handle large actor systems.
    val shutdownTimeout = math.max(30, config.graph.nodeCount / 10).seconds
    // `Await.result` is the idiomatic way to block the driver's main thread
    // on ActorSystem termination.  It runs in the CLI entry point, not inside
    // any actor, so it does not violate the non-blocking-actor contract.
    Await.result(system.whenTerminated, shutdownTimeout)
    println("[SimulationDriver] Simulation complete")

  /**
   * Determine the base PDF for a simulation from the traffic configuration.
   *
   * Precedence:
   *   1. An explicit `defaultPdf` table always wins when present.
   *   2. Otherwise the PDF is synthesised via [[PDFSampler.buildPDF]] using
   *      the configured family (uniform or zipf) over the non-CONTROL
   *      message types.  CONTROL is excluded from synthesised PDFs because
   *      the runtime reserves CONTROL for algorithm traffic.
   *   3. If neither path yields a PDF, the result is an empty map and the
   *      runtime simply skips random traffic generation.
   */
  private def resolveBasePdf(config: SimConfig): Map[String, Double] =
    val explicit = config.traffic.pdf
    if explicit.nonEmpty then explicit
    else
      // Strip the CONTROL channel -- it is reserved for algorithm messages.
      val dataTypes: List[String] =
        config.messageTypes.filter(_ != "CONTROL")

      if dataTypes.isEmpty then Map.empty[String, Double]
      else
        val family: DistributionFamily = config.traffic.family.toLowerCase match
          case "zipf"    => DistributionFamily.Zipf(config.traffic.zipfSkew)
          case "uniform" => DistributionFamily.Uniform
          case _         => DistributionFamily.Uniform // sane default
        PDFSampler.buildPDF(dataTypes, family)

  /**
   * Wait until either the configured maximum runtime is reached or every
   * node reports algorithm completion after the last scheduled failure has
   * already been injected.
   *
   * IMPORTANT: This helper runs on the driver's main thread -- it is NOT
   * part of any actor's message-handling code.  The `Await.result` on the
   * status query and the `Thread.sleep` between polls are therefore outside
   * the "no blocking in actors" constraint.  Actors in this project stay
   * fully non-blocking; see `NodeActor` which uses Akka `Timers` for all
   * scheduling rather than sleeping.
   */
  private def waitForCompletionOrTimeout(
    system: ActorSystem,
    actors: Map[Int, ActorRef],
    maxDuration: FiniteDuration,
    minimumRuntime: FiniteDuration
  ): Unit =
    implicit val ec: scala.concurrent.ExecutionContext = system.dispatcher
    implicit val timeout: Timeout = 2.seconds

    val startedAt = System.nanoTime()
    val pollInterval = 250.millis

    def elapsed: FiniteDuration =
      ((System.nanoTime() - startedAt) / 1_000_000L).millis

    def allActorsComplete: Boolean =
      val statuses: Future[List[NodeActor.CompletionStatus]] =
        Future.sequence(
          actors.values.toList.map { ref =>
            (ref ? NodeActor.GetCompletionStatus).mapTo[NodeActor.CompletionStatus]
          }
        )

      Try(Await.result(statuses, 5.seconds))
        .toOption
        .exists(_.forall(_.complete))

    @scala.annotation.tailrec
    def loop(): Unit =
      val elapsedNow = elapsed

      if elapsedNow >= maxDuration then
        println(s"[SimulationDriver] Reached configured duration (${maxDuration.toSeconds}s)")
      else if elapsedNow >= minimumRuntime && allActorsComplete then
        println("[SimulationDriver] All nodes report completion; stopping early")
      else
        Thread.sleep(pollInterval.toMillis)
        loop()

    loop()
