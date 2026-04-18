package edu.uic.cs553.graph

import scala.util.Random
import scala.annotation.tailrec

/**
 * GraphGenerator.scala -- Deterministic graph construction for simulations.
 *
 * Design rationale
 * ----------------
 * Reproducibility is paramount in simulation research: given the same seed,
 * the generator must yield the identical graph on every run.  We therefore
 * accept a `seed: Long` and create a dedicated `scala.util.Random` instance
 * rather than relying on the global RNG.
 *
 * Two topologies are supported:
 *
 *   1. **Erdos-Renyi G(n, p)** -- the classic random graph where each of the
 *      n*(n-1) possible directed edges is included independently with
 *      probability p.  An optional post-processing step ensures weak
 *      connectivity (required by most distributed algorithms) by finding
 *      connected components and bridging them with extra edges.
 *
 *   2. **Ring** -- the simplest connected topology, useful for algorithms like
 *      leader election (Peterson-Kearns) that assume a ring.
 *
 * All methods are pure functions that return a new [[SimGraph]]; no mutable
 * state escapes.  Every iteration uses `map`, `flatMap`, `foldLeft`, etc.
 */
object GraphGenerator:

  // -----------------------------------------------------------------------
  // Erdos-Renyi G(n, p)
  // -----------------------------------------------------------------------

  /**
   * Generate a directed random graph using the Erdos-Renyi G(n, p) model.
   *
   * @param nodeCount        Number of vertices (ids will be 0 until nodeCount).
   * @param edgeProbability  Probability that any directed edge (u, v) exists.
   * @param seed             RNG seed for deterministic reproduction.
   * @param ensureConnected  If true, extra edges are added after generation to
   *                         guarantee weak connectivity.
   * @param defaultLabels    Message-type labels assigned to every generated edge.
   *                         "CONTROL" is always added regardless of what the
   *                         caller passes -- the runtime relies on it.
   * @param pdf              Default probability distribution assigned to every
   *                         node; keys are message types, values are probs.
   * @return An immutable [[SimGraph]].
   */
  def generateErdosRenyi(
    nodeCount:       Int,
    edgeProbability: Double,
    seed:            Long,
    ensureConnected: Boolean,
    defaultLabels:   Set[String],
    pdf:             Map[String, Double]
  ): SimGraph =
    generateErdosRenyi(
      nodeCount,
      edgeProbability,
      seed,
      ensureConnected,
      defaultLabels,
      pdfFor = (_: Int) => pdf
    )

  /**
   * Overload accepting a per-node PDF selector.  Every other parameter has the
   * same meaning as the base overload; the selector lets callers attach
   * heterogeneous distributions (e.g. Uniform for most nodes, Zipf for a few
   * "hot" nodes) without rebuilding the generator itself.
   */
  def generateErdosRenyi(
    nodeCount:       Int,
    edgeProbability: Double,
    seed:            Long,
    ensureConnected: Boolean,
    defaultLabels:   Set[String],
    pdfFor:          Int => Map[String, Double]
  ): SimGraph =
    val rng = new Random(seed)

    // Build the node list; each node receives the PDF chosen by `pdfFor`.
    val nodes: List[SimNode] =
      (0 until nodeCount).map(id => SimNode(id, pdfFor(id))).toList

    // Ensure CONTROL is always among the edge labels.
    val labels: Set[String] = defaultLabels + "CONTROL"

    // Generate all possible ordered pairs (u, v) where u != v, then keep
    // each with probability `edgeProbability`.  `flatMap` over two ranges
    // replaces nested for-loops.
    val candidateEdges: List[SimEdge] =
      (0 until nodeCount).toList.flatMap { u =>
        (0 until nodeCount).toList
          .filter(_ != u)                         // no self-loops
          .filter(_ => rng.nextDouble() < edgeProbability)
          .map(v => SimEdge(u, v, labels))
      }

    val baseGraph = SimGraph(nodes, candidateEdges)

    // Optionally enforce weak connectivity by bridging disjoint components.
    if ensureConnected then connectGraph(baseGraph, labels)
    else baseGraph

  // -----------------------------------------------------------------------
  // Ring
  // -----------------------------------------------------------------------

  /**
   * Generate a bidirectional ring topology.
   *
   * The "canonical" ring direction is 0 -> 1 -> 2 -> ... -> (n-1) -> 0.
   * Reverse edges are also added so that algorithms requiring bidirectional
   * communication work out of the box.
   *
   * @param nodeCount     Number of vertices.
   * @param defaultLabels Labels for every edge (CONTROL is always added).
   * @param pdf           PDF assigned to every node.
   */
  def generateRing(
    nodeCount:     Int,
    defaultLabels: Set[String],
    pdf:           Map[String, Double]
  ): SimGraph =
    generateRing(nodeCount, defaultLabels, pdfFor = (_: Int) => pdf)

  /**
   * Ring overload accepting a per-node PDF selector.  Useful for experiments
   * where a subset of nodes should emit skewed traffic while the rest stay
   * uniform.
   */
  def generateRing(
    nodeCount:     Int,
    defaultLabels: Set[String],
    pdfFor:        Int => Map[String, Double]
  ): SimGraph =
    val labels = defaultLabels + "CONTROL"
    val nodes: List[SimNode] =
      (0 until nodeCount).map(id => SimNode(id, pdfFor(id))).toList

    // Forward edges forming the ring.
    val forwardEdges: List[SimEdge] =
      (0 until nodeCount).toList.map { i =>
        SimEdge(i, (i + 1) % nodeCount, labels)
      }

    // Reverse edges so each link is bidirectional.
    val reverseEdges: List[SimEdge] =
      forwardEdges.map(e => SimEdge(e.to, e.from, e.allowedMessages))

    SimGraph(nodes, forwardEdges ++ reverseEdges)

  // -----------------------------------------------------------------------
  // Connectivity repair (private)
  // -----------------------------------------------------------------------

  /**
   * Ensure weak connectivity by identifying connected components and adding
   * one bridging edge (plus its reverse) between consecutive components.
   *
   * Algorithm:
   *   1. Partition nodes into weakly-connected components via iterative BFS
   *      (tail-recursive, no `while` loops).
   *   2. Sort components by the smallest node id in each.
   *   3. For each adjacent pair of components, add edges between their
   *      smallest-id members in both directions.
   *
   * This guarantees at most (k-1) extra edge pairs where k is the number of
   * original components -- a minimal footprint on the random topology.
   */
  private def connectGraph(graph: SimGraph, labels: Set[String]): SimGraph =
    val components = findComponents(graph)

    // If already connected (single component) return as-is.
    if components.size <= 1 then graph
    else
      // Sort components by their minimum node id for determinism.
      val sorted = components.sortBy(_.min)

      // Bridge consecutive components with bidirectional edges.
      // `zip` with the tail gives adjacent-pair sliding window.
      val bridgeEdges: List[SimEdge] =
        sorted.zip(sorted.tail).flatMap { (compA, compB) =>
          val a = compA.min
          val b = compB.min
          List(
            SimEdge(a, b, labels),
            SimEdge(b, a, labels)
          )
        }

      SimGraph(graph.nodes, graph.edges ++ bridgeEdges)

  /**
   * Find all weakly-connected components of the graph.
   *
   * Returns a list of sets, each set containing the node ids of one
   * component.  Uses a fold over unvisited nodes; each unvisited node
   * triggers a BFS that consumes its entire component.
   */
  private def findComponents(graph: SimGraph): List[Set[Int]] =
    // Build undirected adjacency map once.
    val adj: Map[Int, Set[Int]] =
      graph.edges.foldLeft(Map.empty[Int, Set[Int]]) { (acc, e) =>
        val withFwd = acc.updated(e.from, acc.getOrElse(e.from, Set.empty) + e.to)
        withFwd.updated(e.to, withFwd.getOrElse(e.to, Set.empty) + e.from)
      }

    // Tail-recursive BFS from a starting node, returning the set of all
    // reachable node ids.
    @tailrec
    def bfs(frontier: List[Int], visited: Set[Int]): Set[Int] =
      frontier match
        case Nil => visited
        case _   =>
          val next = frontier
            .flatMap(n => adj.getOrElse(n, Set.empty))
            .filterNot(visited.contains)
            .distinct
          bfs(next, visited ++ next)

    // Fold over all node ids; accumulate (components, globalVisited).
    val allIds = graph.nodes.map(_.id)
    val (components, _) =
      allIds.foldLeft((List.empty[Set[Int]], Set.empty[Int])) {
        case ((comps, visited), nid) =>
          if visited.contains(nid) then (comps, visited)
          else
            val component = bfs(List(nid), Set(nid))
            (component :: comps, visited ++ component)
      }

    components
