package edu.uic.cs553.config

import com.typesafe.config.{Config, ConfigFactory, ConfigException}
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
 * @param externalInputs   Driver-scheduled external stimuli sent to specific
 *                         input-nodes at specific times (non-failure injections).
 * @param graphLoadFrom    Optional path to a pre-existing graph JSON.  When set,
 *                         the driver loads the graph from disk instead of
 *                         generating a new one (NetGameSim-style artifact intake).
 */
case class SimConfig(
  graph:             GraphConfig,
  messageTypes:      List[String],
  defaultEdgeLabels: Set[String],
  traffic:           TrafficConfig,
  algorithm:         String,
  durationSeconds:   Int,
  initiators:        String,
  failures:          FailureConfig,
  externalInputs:    List[ExternalInputSpec] = Nil,
  graphLoadFrom:     Option[String]          = None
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
 * @param tickIntervalMs Interval in milliseconds between periodic ticks.
 *                       Each tick may generate a random message according to
 *                       the PDF.
 * @param pdf            Base probability distribution over message types.
 *                       Either parsed directly from an explicit probability
 *                       table (family = "custom") or synthesised by
 *                       [[edu.uic.cs553.pdf.PDFSampler.buildPDF]] when family
 *                       is "uniform" or "zipf".
 * @param family         Distribution family name: "uniform", "zipf", or
 *                       "custom".  Defaults to "custom" for backward
 *                       compatibility with legacy configs.
 * @param zipfSkew       Skew exponent used when family is "zipf".
 * @param perNodeOverrides Optional per-node PDF overrides keyed by node id.
 *                         When set, the listed nodes use their override PDF
 *                         instead of the base PDF.
 */
case class TrafficConfig(
  tickIntervalMs:   Int,
  pdf:              Map[String, Double],
  family:           String                   = "custom",
  zipfSkew:         Double                   = 1.0,
  perNodeOverrides: Map[Int, Map[String, Double]] = Map.empty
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

/**
 * A single external stimulus delivered by the simulation driver.
 *
 * External inputs cover the "input nodes accept injected messages from the
 * driver" mechanism required by the project spec.  They are scheduled
 * independently of the failure-injection schedule so that input-triggered
 * computation (algorithm kick-offs, workload pulses, etc.) can be modelled
 * without overloading the FAIL semantics.
 *
 * @param nodeId   Target node id for the input.
 * @param atMillis Delivery time relative to simulation start, in ms.
 * @param kind     Free-form label describing the stimulus (e.g. "STIMULUS",
 *                 "WAKEUP").  Not interpreted by the runtime beyond routing.
 * @param payload  Free-form payload string delivered to the algorithm layer.
 */
case class ExternalInputSpec(
  nodeId:   Int,
  atMillis: Long,
  kind:     String,
  payload:  String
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

    // Optional pre-generated graph load path. NetGameSim-style artifact intake.
    val graphLoadFrom: Option[String] =
      if gc.hasPath("loadFrom") then Some(gc.getString("loadFrom")) else None

    // -- Message types --
    val msgTypes: List[String] =
      sim.getStringList("messages.types").asScala.toList

    // -- Default edge labels --
    val defaultLabels: Set[String] =
      sim.getStringList("edgeLabeling.default").asScala.toSet

    // -- Traffic section --
    val tc = sim.getConfig("traffic")

    val family: String =
      if tc.hasPath("family") then tc.getString("family").toLowerCase else "custom"

    val zipfSkew: Double =
      if tc.hasPath("zipfSkew") then tc.getDouble("zipfSkew") else 1.0

    // Parse the explicit PDF table when provided. When family is uniform/zipf
    // and no explicit table is given, the driver derives the PDF from
    // PDFSampler.buildPDF using messageTypes (minus CONTROL, which is reserved).
    val explicitPdf: Map[String, Double] =
      if tc.hasPath("defaultPdf") then
        tc.getConfigList("defaultPdf").asScala.toList
          .map(e => e.getString("msg") -> e.getDouble("p"))
          .toMap
      else Map.empty

    // Per-node PDF overrides. Each entry names a node id and its full PDF.
    val perNodeOverrides: Map[Int, Map[String, Double]] =
      if tc.hasPath("perNode") then
        tc.getConfigList("perNode").asScala.toList.map { entry =>
          val nodeId = entry.getInt("node")
          val pdf = entry.getConfigList("pdf").asScala.toList
            .map(e => e.getString("msg") -> e.getDouble("p"))
            .toMap
          nodeId -> pdf
        }.toMap
      else Map.empty

    val trafficCfg = TrafficConfig(
      tickIntervalMs   = tc.getInt("tickIntervalMs"),
      pdf              = explicitPdf,
      family           = family,
      zipfSkew         = zipfSkew,
      perNodeOverrides = perNodeOverrides
    )

    // -- Failures section --
    val fc = sim.getConfig("failures")
    val failureCfg = FailureConfig(
      enabled   = fc.getBoolean("enabled"),
      injectAt  = fc.getLongList("injectAt").asScala.toList.map(_.toLong),
      failNodes = fc.getIntList("failNodes").asScala.toList.map(_.toInt)
    )

    // -- External inputs (driver-scheduled, non-failure stimuli) --
    val externalInputs: List[ExternalInputSpec] =
      if sim.hasPath("externalInputs") then
        sim.getConfigList("externalInputs").asScala.toList.map { entry =>
          ExternalInputSpec(
            nodeId   = entry.getInt("node"),
            atMillis = entry.getLong("atMillis"),
            kind     = if entry.hasPath("kind") then entry.getString("kind") else "STIMULUS",
            payload  = if entry.hasPath("payload") then entry.getString("payload") else ""
          )
        }
      else Nil

    SimConfig(
      graph             = graphCfg,
      messageTypes      = msgTypes,
      defaultEdgeLabels = defaultLabels,
      traffic           = trafficCfg,
      algorithm         = sim.getString("algorithm"),
      durationSeconds   = sim.getInt("durationSeconds"),
      initiators        = sim.getString("initiators"),
      failures          = failureCfg,
      externalInputs    = externalInputs,
      graphLoadFrom     = graphLoadFrom
    )
