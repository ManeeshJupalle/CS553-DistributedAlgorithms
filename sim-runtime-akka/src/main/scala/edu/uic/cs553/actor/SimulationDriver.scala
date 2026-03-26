package edu.uic.cs553.actor

import akka.actor.{ActorSystem, ActorRef, Props}
import edu.uic.cs553.config.SimConfig
import edu.uic.cs553.graph.{SimGraph, GraphGenerator, GraphSerializer}
import edu.uic.cs553.algorithm.DistributedAlgorithm
import edu.uic.cs553.echo.EchoExtinction
import edu.uic.cs553.petersonkearns.PetersonKearns
import edu.uic.cs553.metrics.MetricsCollector
import scala.concurrent.duration.*
import scala.concurrent.Await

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

    val graph: SimGraph = config.graph.topology match
      case "ring" =>
        // Ring topology: generates bidirectional ring edges.
        println("[SimulationDriver] Generating ring topology")
        GraphGenerator.generateRing(
          nodeCount     = config.graph.nodeCount,
          defaultLabels = config.defaultEdgeLabels,
          pdf           = config.traffic.pdf
        )

      case _ =>
        // Default: Erdos-Renyi random graph.
        println("[SimulationDriver] Generating Erdos-Renyi random graph")
        GraphGenerator.generateErdosRenyi(
          nodeCount       = config.graph.nodeCount,
          edgeProbability = config.graph.edgeProbability,
          seed            = config.graph.seed,
          ensureConnected = config.graph.ensureConnected,
          defaultLabels   = config.defaultEdgeLabels,
          pdf             = config.traffic.pdf
        )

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
    //   - allowedOnEdge: Map[Int, Set[String]] of inbound edge labels.
    //   - pdf: message probability distribution.
    //   - tick configuration.
    //   - algorithm instances.
    // ------------------------------------------------------------------

    graph.nodes.foreach { node =>
      // Compute neighbor ActorRefs from outgoing edges.
      val neighborIds: List[Int] = graph.outNeighbors(node.id)
      val neighborRefs: Map[Int, ActorRef] =
        neighborIds.flatMap(nid => actors.get(nid).map(nid -> _)).toMap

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

      // Combine inbound and outbound labels for the allowedOnEdge map.
      // This gives each neighbor the union of labels from both directions.
      val combinedLabels: Map[Int, Set[String]] =
        allNeighborIds.map { nid =>
          nid -> (inboundLabels.getOrElse(nid, Set.empty) ++
                  outboundLabels.getOrElse(nid, Set.empty))
        }.toMap

      val algorithms = algorithmFactory(node.id)

      val initMsg = NodeActor.Init(
        neighbors     = allNeighborRefs,
        allowedOnEdge = combinedLabels,
        pdf           = config.traffic.pdf,
        tickEnabled   = config.traffic.tickIntervalMs > 0,
        tickInterval  = config.traffic.tickIntervalMs.milliseconds,
        seed          = config.graph.seed + node.id, // Per-node deterministic seed
        algorithms    = algorithms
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
    // Step 10: Wait for the configured simulation duration.
    // ------------------------------------------------------------------

    println(s"[SimulationDriver] Simulation running for ${config.durationSeconds} seconds...")
    Thread.sleep(config.durationSeconds * 1000L)

    // ------------------------------------------------------------------
    // Step 11: Send GracefulStop to all actors.
    // ------------------------------------------------------------------

    println("[SimulationDriver] Sending GracefulStop to all actors")
    actors.values.foreach(_ ! NodeActor.GracefulStop)

    // Give actors a moment to process the stop message.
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
    Await.result(system.whenTerminated, 30.seconds)
    println("[SimulationDriver] Simulation complete")
