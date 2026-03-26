package edu.uic.cs553.graph

/**
 * SimGraph.scala -- Core graph model for the distributed-systems simulator.
 *
 * Design rationale
 * ----------------
 * A distributed algorithm operates over a *communication graph* where vertices
 * are processes and edges are channels.  Each vertex carries a probability
 * distribution (PDF) over message types that governs how often it generates
 * each type of application-level message.  Each directed edge carries a set of
 * *allowed* message-type labels that act as a channel filter: only messages
 * whose type is in the set may traverse the edge.
 *
 * The graph is intentionally kept as an immutable value object (case classes +
 * List) so that:
 *   1. it can be serialized trivially (see GraphSerializer),
 *   2. it can be shared across Akka actors without synchronization,
 *   3. property-based tests can construct arbitrary graphs cheaply.
 *
 * All helper methods use only functional collection combinators -- no `while`
 * or indexed `for` loops -- to satisfy the project coding standard.
 */

import scala.annotation.tailrec

// ---------------------------------------------------------------------------
// Domain model
// ---------------------------------------------------------------------------

/**
 * A graph vertex representing a process in the simulation.
 *
 * @param id  Unique numeric identifier (used as the Akka actor name suffix).
 * @param pdf Probability distribution over message types.  Keys are message
 *            type labels (e.g. "DATA", "CONTROL"); values are probabilities
 *            that must sum to 1.0 (within tolerance -- see PDFSampler).
 */
case class SimNode(id: Int, pdf: Map[String, Double])

/**
 * A directed communication channel between two processes.
 *
 * @param from            Source node id.
 * @param to              Destination node id.
 * @param allowedMessages Set of message-type labels that may traverse this
 *                        edge.  An empty set means *no* application messages
 *                        can flow; control/algorithm messages are always
 *                        allowed by the runtime independently of this filter.
 */
case class SimEdge(from: Int, to: Int, allowedMessages: Set[String])

/**
 * An immutable directed graph of [[SimNode]]s and [[SimEdge]]s.
 *
 * The adjacency information is stored in flat lists rather than an adjacency
 * map so that JSON serialization stays simple and the mental model is easy to
 * reason about.  For the graph sizes we target (tens to low hundreds of nodes)
 * this is perfectly adequate.  If performance ever matters we can add a lazily
 * computed adjacency-map cache.
 */
case class SimGraph(nodes: List[SimNode], edges: List[SimEdge]):

  // -----------------------------------------------------------------------
  // Adjacency queries
  // -----------------------------------------------------------------------

  /** Return the ids of all nodes reachable from `nodeId` via a single edge. */
  def outNeighbors(nodeId: Int): List[Int] =
    edges
      .filter(_.from == nodeId)
      .map(_.to)

  /** Return the ids of all nodes that have a directed edge *into* `nodeId`. */
  def inNeighbors(nodeId: Int): List[Int] =
    edges
      .filter(_.to == nodeId)
      .map(_.from)

  /**
   * Return the allowed message labels on the edge from `from` to `to`.
   *
   * If multiple parallel edges exist (unusual but not forbidden by the model)
   * their label sets are merged.  If no such edge exists the result is empty.
   */
  def edgeLabels(from: Int, to: Int): Set[String] =
    edges
      .filter(e => e.from == from && e.to == to)
      .flatMap(_.allowedMessages)
      .toSet

  /** Look up a node by its id.  O(n) -- fine for our graph sizes. */
  def nodeById(id: Int): Option[SimNode] =
    nodes.find(_.id == id)

  // -----------------------------------------------------------------------
  // Connectivity
  // -----------------------------------------------------------------------

  /**
   * Check whether the graph is connected when edges are treated as
   * *undirected*.  This is the standard notion of weak connectivity for a
   * digraph.
   *
   * Implementation: tail-recursive BFS using an explicit frontier list and a
   * visited set.  No `while` loop or mutable queue.
   */
  def isConnected: Boolean =
    nodes match
      case Nil      => true   // vacuously connected
      case hd :: _  =>
        // Build an undirected adjacency map once for efficiency.
        val undirected: Map[Int, Set[Int]] =
          edges.foldLeft(Map.empty[Int, Set[Int]]) { (acc, e) =>
            val withFwd = acc.updated(e.from, acc.getOrElse(e.from, Set.empty) + e.to)
            withFwd.updated(e.to, withFwd.getOrElse(e.to, Set.empty) + e.from)
          }

        // Tail-recursive BFS: process one frontier layer per recursion step.
        @tailrec
        def bfs(frontier: List[Int], visited: Set[Int]): Set[Int] =
          frontier match
            case Nil => visited
            case _   =>
              val nextFrontier = frontier
                .flatMap(n => undirected.getOrElse(n, Set.empty))
                .filterNot(visited.contains)
                .distinct
              bfs(nextFrontier, visited ++ nextFrontier)

        val reachable = bfs(List(hd.id), Set(hd.id))
        // Every node id must appear in the reachable set.
        nodes.forall(n => reachable.contains(n.id))

  // -----------------------------------------------------------------------
  // Topology transformations
  // -----------------------------------------------------------------------

  /**
   * Produce a new [[SimGraph]] where every directed edge (u,v) also has a
   * reverse edge (v,u).  If the reverse edge already exists its allowed-
   * message set is left unchanged; otherwise the new reverse edge copies the
   * label set of the original.
   *
   * This is useful for algorithms that require bidirectional communication
   * (e.g. Echo/Extinction).
   */
  def asUndirected: SimGraph =
    // Collect existing (from, to) pairs for quick membership checks.
    val existingPairs: Set[(Int, Int)] =
      edges.map(e => (e.from, e.to)).toSet

    // For every edge that lacks a reverse, create the reverse.
    val reverseEdges: List[SimEdge] =
      edges
        .filterNot(e => existingPairs.contains((e.to, e.from)))
        .map(e => SimEdge(e.to, e.from, e.allowedMessages))

    SimGraph(nodes, edges ++ reverseEdges)

  /**
   * Extract or enforce a *ring* topology from the current node set.
   *
   * Nodes are sorted by id and linked into a cycle:
   *   0 -> 1 -> 2 -> ... -> (n-1) -> 0
   *
   * Edges from the original graph are discarded; only the ring edges (with
   * their reverse counterparts for bidirectional communication) are kept.
   * Each ring edge inherits the union of all original edge labels so that
   * existing message types remain deliverable.
   */
  def toRing: SimGraph =
    val sortedNodes = nodes.sortBy(_.id)
    // Gather all labels used anywhere in the original graph as a default.
    val allLabels: Set[String] =
      edges.flatMap(_.allowedMessages).toSet

    val ringEdges: List[SimEdge] = sortedNodes match
      case Nil         => Nil
      case single :: Nil =>
        // A single-node ring is a self-loop (degenerate but well-defined).
        List(SimEdge(single.id, single.id, allLabels))
      case _           =>
        val ids = sortedNodes.map(_.id)
        // Forward ring edges: each node points to the next, last wraps to first.
        val forward = ids.zip(ids.tail :+ ids.head).map { (src, dst) =>
          SimEdge(src, dst, allLabels)
        }
        // Backward ring edges for bidirectional communication.
        val backward = forward.map(e => SimEdge(e.to, e.from, e.allowedMessages))
        forward ++ backward

    SimGraph(sortedNodes, ringEdges)
