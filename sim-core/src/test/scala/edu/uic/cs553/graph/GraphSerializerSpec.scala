package edu.uic.cs553.graph

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class GraphSerializerSpec extends AnyFlatSpec with Matchers:

  "GraphSerializer" should "round-trip serialize and deserialize a SimGraph" in {
    val graph = GraphGenerator.generateErdosRenyi(
      nodeCount = 5,
      edgeProbability = 0.5,
      seed = 42L,
      ensureConnected = true,
      defaultLabels = Set("CONTROL"),
      pdf = Map("PING" -> 1.0)
    )
    val json = GraphSerializer.toJson(graph)
    val restored = GraphSerializer.fromJson(json)
    restored shouldBe graph
  }

  it should "round-trip a ring graph preserving all edge labels" in {
    val graph = GraphGenerator.generateRing(
      nodeCount = 4,
      defaultLabels = Set("TOKEN", "DATA"),
      pdf = Map("TOKEN" -> 0.5, "DATA" -> 0.5)
    )
    val json = GraphSerializer.toJson(graph)
    val restored = GraphSerializer.fromJson(json)
    restored.edges.size shouldBe graph.edges.size
    restored.nodes.size shouldBe graph.nodes.size
    // Verify all edge labels survived the round-trip
    restored.edges.zip(graph.edges).foreach { (restoredEdge, originalEdge) =>
      restoredEdge.allowedMessages shouldBe originalEdge.allowedMessages
    }
  }

  it should "produce valid JSON containing node and edge data" in {
    val graph = SimGraph(
      nodes = List(SimNode(0, Map("X" -> 1.0)), SimNode(1, Map("X" -> 1.0))),
      edges = List(SimEdge(0, 1, Set("CONTROL", "X")))
    )
    val json = GraphSerializer.toJson(graph)
    // The JSON string should contain identifiable fragments of the data
    json should include("\"id\"")
    json should include("\"pdf\"")
    json should include("\"from\"")
    json should include("\"to\"")
    json should include("\"allowedMessages\"")
  }
