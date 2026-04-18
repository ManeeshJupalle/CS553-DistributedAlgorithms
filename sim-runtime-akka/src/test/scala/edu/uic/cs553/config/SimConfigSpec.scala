package edu.uic.cs553.config

import com.typesafe.config.ConfigFactory
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * SimConfigSpec.scala -- Parsing tests for the new HOCON fields added as
 * part of the project-spec compliance pass:
 *
 *   - `sim.externalInputs`  (input-node computation-initiation mechanism)
 *   - `sim.traffic.family`  and `sim.traffic.zipfSkew`  (PDF family)
 *   - `sim.traffic.perNode` (per-node PDF override)
 *   - `sim.graph.loadFrom`  (NetGameSim-style graph artifact intake)
 *
 * We feed HOCON as an in-memory string so the tests do not depend on the
 * filesystem or ordering of the `conf/` directory.
 */
class SimConfigSpec extends AnyFlatSpec with Matchers:

  /** Shared baseline HOCON that leaves the optional blocks unset. */
  private val baseHocon: String =
    """
      |sim {
      |  graph {
      |    nodeCount       = 5
      |    edgeProbability = 0.2
      |    seed            = 7
      |    ensureConnected = true
      |    topology        = "random"
      |  }
      |  messages.types = ["CONTROL", "PING", "WORK"]
      |  edgeLabeling.default = ["CONTROL", "PING"]
      |  traffic {
      |    tickIntervalMs = 50
      |    defaultPdf = [
      |      { msg = "PING", p = 0.6 }
      |      { msg = "WORK", p = 0.4 }
      |    ]
      |  }
      |  algorithm       = "echo-extinction"
      |  durationSeconds = 5
      |  initiators      = "all"
      |  failures { enabled = false, injectAt = [], failNodes = [] }
      |}
      |""".stripMargin

  private def parse(hocon: String): SimConfig =
    val root = ConfigFactory.parseString(hocon).resolve()
    SimConfig.fromConfig(root.getConfig("sim"))

  // ---------------------------------------------------------------------
  // Backward compatibility
  // ---------------------------------------------------------------------

  "SimConfig.fromConfig" should "default externalInputs/perNode/graphLoadFrom to empty for legacy configs" in {
    val cfg = parse(baseHocon)
    cfg.externalInputs shouldBe empty
    cfg.traffic.perNodeOverrides shouldBe empty
    cfg.graphLoadFrom shouldBe None
    cfg.traffic.family shouldBe "custom"
  }

  // ---------------------------------------------------------------------
  // External inputs (input-node computation initiation)
  // ---------------------------------------------------------------------

  it should "parse a list of externalInputs into ExternalInputSpec values" in {
    val extended =
      baseHocon.replace("failures { enabled = false, injectAt = [], failNodes = [] }",
        """failures { enabled = false, injectAt = [], failNodes = [] }
          |externalInputs = [
          |  { node = 0, atMillis = 100, kind = "STIMULUS", payload = "kickoff" }
          |  { node = 3, atMillis = 500, kind = "WAKEUP" }
          |]
          |""".stripMargin)
    val cfg = parse(extended)
    cfg.externalInputs should have size 2
    cfg.externalInputs.head shouldBe ExternalInputSpec(0, 100L, "STIMULUS", "kickoff")
    // Second entry omits the payload; default must be the empty string.
    cfg.externalInputs(1) shouldBe ExternalInputSpec(3, 500L, "WAKEUP", "")
  }

  // ---------------------------------------------------------------------
  // PDF family + zipf skew
  // ---------------------------------------------------------------------

  it should "parse traffic.family and traffic.zipfSkew when provided" in {
    val zipfHocon = baseHocon.replace(
      "tickIntervalMs = 50",
      "tickIntervalMs = 50\n    family = \"zipf\"\n    zipfSkew = 1.5"
    )
    val cfg = parse(zipfHocon)
    cfg.traffic.family shouldBe "zipf"
    cfg.traffic.zipfSkew shouldBe 1.5
  }

  // ---------------------------------------------------------------------
  // Per-node PDF override
  // ---------------------------------------------------------------------

  it should "parse per-node PDF overrides into a Map keyed by node id" in {
    val perNodeHocon = baseHocon.replace(
      "defaultPdf = [",
      """perNode = [
        |      {
        |        node = 2
        |        pdf  = [ { msg = "WORK", p = 0.9 }, { msg = "PING", p = 0.1 } ]
        |      }
        |    ]
        |    defaultPdf = [""".stripMargin
    )
    val cfg = parse(perNodeHocon)
    cfg.traffic.perNodeOverrides should have size 1
    cfg.traffic.perNodeOverrides(2) shouldBe Map("WORK" -> 0.9, "PING" -> 0.1)
  }

  // ---------------------------------------------------------------------
  // Graph artifact intake
  // ---------------------------------------------------------------------

  it should "parse graph.loadFrom into SimConfig.graphLoadFrom when present" in {
    val loadHocon = baseHocon.replace(
      "topology        = \"random\"",
      "topology        = \"random\"\n    loadFrom        = \"output/graph-echo-extinction-5n.json\""
    )
    val cfg = parse(loadHocon)
    cfg.graphLoadFrom shouldBe Some("output/graph-echo-extinction-5n.json")
  }
