package edu.uic.cs553.config

import com.typesafe.config.{Config, ConfigFactory}
import scala.jdk.CollectionConverters.*

/**
 * SimConfig.scala -- Typed wrapper around HOCON configuration for the simulator.
 *
 * Design rationale
 * ----------------
 * Typesafe Config (HOCON) is already on the classpath because Akka depends on
 * it.  Rather than introduce yet another config library, we parse the raw
 * `com.typesafe.config.Config` tree into a hierarchy of Scala 3 case classes.
 * This gives us:
 *
 *   1. Compile-time safety -- typos in field names surface at parse time.
 *   2. Pattern-matching friendly data -- callers destructure with `match`.
 *   3. Immutability -- case classes are values; no mutation surprises.
 *
 * The [[SimConfig.fromFile]] factory reads a HOCON file, resolves
 * substitutions, and maps each section into its corresponding case class.
 * Defaults are embedded in `conf/sim-default.conf` and can be overridden by
 * experiment-specific config files.
 *
 * Coding standards
 * ----------------
 *   - Scala 3.3.4 syntax (case classes, `*` wildcard imports).
 *   - No `while`/`for` loops with induction variables -- collection
 *     combinators only.
 *   - Minimal `var` usage (none in this file).
 */

// ---------------------------------------------------------------------------
// Configuration model -- nested case classes mirroring the HOCON structure
// ---------------------------------------------------------------------------

/**
 * Top-level simulation configuration.
 *
 * @param graph            Graph topology parameters.
 * @param messageTypes     List of message type labels used in the simulation.
 * @param defaultEdgeLabels Default set of labels assigned to every edge.
 * @param traffic          Traffic generation parameters (tick interval, PDF).
 * @param algorithm        Name of the distributed algorithm to run
 *                         ("echo-extinction" or "peterson-kearns").
 * @param durationSeconds  How long the simulation should run before shutdown.
 * @param initiators       Which nodes act as algorithm initiators.
 *                         "all" means every node; otherwise a comma-separated
 *                         list of node ids (e.g. "0,3,7").
 * @param failures         Failure injection configuration.
 */
case class SimConfig(
  graph:             GraphConfig,
  messageTypes:      List[String],
  defaultEdgeLabels: Set[String],
  traffic:           TrafficConfig,
  algorithm:         String,
  durationSeconds:   Int,
  initiators:        String,
  failures:          FailureConfig
)

/**
 * Graph topology configuration.
 *
 * @param nodeCount       Number of nodes (processes) in the simulation.
 * @param edgeProbability Edge probability for Erdos-Renyi generation.
 *                        Ignored when `topology` is "ring".
 * @param seed            RNG seed for deterministic graph construction.
 * @param ensureConnected Whether to add bridging edges to guarantee weak
 *                        connectivity.  Always true for "ring".
 * @param topology        "random" for Erdos-Renyi G(n,p) or "ring" for a
 *                        bidirectional ring.
 */
case class GraphConfig(
  nodeCount:       Int,
  edgeProbability: Double,
  seed:            Long,
  ensureConnected: Boolean,
  topology:        String
)

/**
 * Traffic generation configuration.
 *
 * @param tickIntervalMs  Interval in milliseconds between periodic ticks.
 *                        Each tick may generate a random message according
 *                        to the PDF.
 * @param pdf             Probability distribution over message types.
 *                        Keys are message type labels; values are
 *                        probabilities that should sum to 1.0.
 */
case class TrafficConfig(
  tickIntervalMs: Int,
  pdf:            Map[String, Double]
)

/**
 * Failure injection configuration for fault-tolerance experiments.
 *
 * @param enabled   Whether failure injection is active.
 * @param injectAt  Timestamps (in milliseconds from simulation start) at
 *                  which failures should be injected.
 * @param failNodes Node ids that should be "killed" when a failure event
 *                  fires.
 */
case class FailureConfig(
  enabled:   Boolean,
  injectAt:  List[Long],
  failNodes: List[Int]
)

// ---------------------------------------------------------------------------
// Companion object -- factory methods for loading config from disk
// ---------------------------------------------------------------------------

object SimConfig:

  /**
   * Load a [[SimConfig]] from a HOCON file path.
   *
   * The file is parsed, substitutions are resolved, and the `sim { ... }`
   * block is mapped into the case-class hierarchy.
   *
   * @param path Filesystem path to the .conf file.
   * @return A fully-populated [[SimConfig]] instance.
   * @throws com.typesafe.config.ConfigException if required keys are missing.
   */
  def fromFile(path: String): SimConfig =
    val raw = ConfigFactory.parseFile(new java.io.File(path)).resolve()
    fromConfig(raw.getConfig("sim"))

  /**
   * Load a [[SimConfig]] from a [[Config]] object that already points at
   * the `sim` block.
   *
   * This overload is useful for testing and for programmatic config
   * construction.
   */
  def fromConfig(sim: Config): SimConfig =
    // -- Graph section --
    val gc = sim.getConfig("graph")
    val graphCfg = GraphConfig(
      nodeCount       = gc.getInt("nodeCount"),
      edgeProbability = gc.getDouble("edgeProbability"),
      seed            = gc.getLong("seed"),
      ensureConnected = gc.getBoolean("ensureConnected"),
      topology        = gc.getString("topology")
    )

    // -- Message types --
    val msgTypes: List[String] =
      sim.getStringList("messages.types").asScala.toList

    // -- Default edge labels --
    val defaultLabels: Set[String] =
      sim.getStringList("edgeLabeling.default").asScala.toSet

    // -- Traffic section --
    val tc = sim.getConfig("traffic")
    val pdfEntries = tc.getConfigList("defaultPdf").asScala.toList
    // Map each { msg = "X", p = 0.Y } object into a (String, Double) pair.
    val pdf: Map[String, Double] =
      pdfEntries.map(e => e.getString("msg") -> e.getDouble("p")).toMap

    val trafficCfg = TrafficConfig(
      tickIntervalMs = tc.getInt("tickIntervalMs"),
      pdf            = pdf
    )

    // -- Failures section --
    val fc = sim.getConfig("failures")
    val failureCfg = FailureConfig(
      enabled   = fc.getBoolean("enabled"),
      injectAt  = fc.getLongList("injectAt").asScala.toList.map(_.toLong),
      failNodes = fc.getIntList("failNodes").asScala.toList.map(_.toInt)
    )

    SimConfig(
      graph             = graphCfg,
      messageTypes      = msgTypes,
      defaultEdgeLabels = defaultLabels,
      traffic           = trafficCfg,
      algorithm         = sim.getString("algorithm"),
      durationSeconds   = sim.getInt("durationSeconds"),
      initiators        = sim.getString("initiators"),
      failures          = failureCfg
    )
