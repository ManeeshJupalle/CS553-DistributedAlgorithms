package edu.uic.cs553.graph

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class GraphGeneratorSpec extends AnyFlatSpec with Matchers:

  "GraphGenerator.generateErdosRenyi" should "create the correct number of nodes" in {
    val graph = GraphGenerator.generateErdosRenyi(
      nodeCount = 10,
      edgeProbability = 0.3,
      seed = 42L,
      ensureConnected = true,
      defaultLabels = Set("CONTROL", "PING"),
      pdf = Map("PING" -> 0.5, "GOSSIP" -> 0.5)
    )
    graph.nodes.size shouldBe 10
  }

  it should "produce a connected graph when ensureConnected is true" in {
    val graph = GraphGenerator.generateErdosRenyi(
      nodeCount = 15,
      edgeProbability = 0.1,
      seed = 99L,
      ensureConnected = true,
      defaultLabels = Set("DATA"),
      pdf = Map("DATA" -> 1.0)
    )
    graph.isConnected shouldBe true
  }

  it should "include CONTROL in every edge's allowed set" in {
    val graph = GraphGenerator.generateErdosRenyi(
      nodeCount = 8,
      edgeProbability = 0.5,
      seed = 7L,
      ensureConnected = false,
      defaultLabels = Set("PING"),
      pdf = Map("PING" -> 1.0)
    )
    // CONTROL is always force-added by the generator regardless of defaultLabels
    graph.edges.foreach { edge =>
      edge.allowedMessages should contain("CONTROL")
    }
  }

  it should "produce deterministic results with the same seed" in {
    val params = () => GraphGenerator.generateErdosRenyi(
      nodeCount = 12,
      edgeProbability = 0.4,
      seed = 123L,
      ensureConnected = true,
      defaultLabels = Set("CONTROL", "DATA"),
      pdf = Map("DATA" -> 0.6, "CONTROL" -> 0.4)
    )
    val graph1 = params()
    val graph2 = params()
    graph1 shouldBe graph2
  }

  it should "assign the provided PDF to every node" in {
    val expectedPdf = Map("A" -> 0.3, "B" -> 0.7)
    val graph = GraphGenerator.generateErdosRenyi(
      nodeCount = 5,
      edgeProbability = 0.5,
      seed = 1L,
      ensureConnected = false,
      defaultLabels = Set("CONTROL"),
      pdf = expectedPdf
    )
    graph.nodes.foreach { node =>
      node.pdf shouldBe expectedPdf
    }
  }

  "GraphGenerator.generateRing" should "create exactly 2*N edges for N nodes" in {
    val n = 6
    val graph = GraphGenerator.generateRing(
      nodeCount = n,
      defaultLabels = Set("TOKEN"),
      pdf = Map("TOKEN" -> 1.0)
    )
    // A ring with N nodes has N forward edges + N backward edges = 2N
    graph.edges.size shouldBe (2 * n)
  }

  it should "produce a connected graph" in {
    val graph = GraphGenerator.generateRing(
      nodeCount = 10,
      defaultLabels = Set("CONTROL"),
      pdf = Map("CONTROL" -> 1.0)
    )
    graph.isConnected shouldBe true
  }

  it should "ensure each node has exactly two outgoing edges" in {
    val n = 5
    val graph = GraphGenerator.generateRing(
      nodeCount = n,
      defaultLabels = Set("MSG"),
      pdf = Map("MSG" -> 1.0)
    )
    // In a bidirectional ring, each node has exactly 2 outgoing edges
    // (one forward, one backward)
    (0 until n).foreach { nodeId =>
      graph.outNeighbors(nodeId).size shouldBe 2
    }
  }
