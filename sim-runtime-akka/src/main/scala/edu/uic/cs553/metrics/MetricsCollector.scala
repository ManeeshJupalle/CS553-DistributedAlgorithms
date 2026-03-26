package edu.uic.cs553.metrics

import com.codahale.metrics.MetricRegistry
import java.util.concurrent.atomic.AtomicLong

/**
 * MetricsCollector.scala -- Dropwizard Metrics instrumentation for the simulator.
 *
 * Design rationale
 * ----------------
 * The project's build.sbt includes commented-out support for Lightbend
 * Cinnamon, which provides zero-code Akka telemetry.  However, Cinnamon
 * requires a commercial Lightbend subscription and access to a private Maven
 * repository.  Since this is an academic project, we instead use Dropwizard
 * Metrics (io.dropwizard.metrics:metrics-core) as a lightweight, open-source
 * alternative.
 *
 * Dropwizard Metrics is thread-safe by design: its `Counter`, `Meter`, and
 * `Histogram` classes use `java.util.concurrent.atomic` operations internally.
 * This means multiple Akka actor threads can call `recordMessageSent` etc.
 * concurrently without external synchronization.
 *
 * The [[MetricsCollector]] is created once by the [[SimulationDriver]] and
 * shared (by reference) with every [[NodeActor]].  Actors call the `record*`
 * methods during message processing.  At the end of the simulation, the
 * driver calls [[printSummary]] to dump everything to stdout.
 *
 * If Cinnamon becomes available in the future, this class can be retired and
 * replaced by Cinnamon's automatic instrumentation -- the rest of the code
 * doesn't know or care which metrics backend is in use.
 *
 * Coding standards
 * ----------------
 *   - Scala 3.3.4 syntax.
 *   - No loops -- all iteration uses Dropwizard's built-in reporters or
 *     Scala collection methods.
 *   - No `var` in this file -- all state lives inside the MetricRegistry.
 */
class MetricsCollector:

  // -----------------------------------------------------------------------
  // Dropwizard MetricRegistry -- the single source of truth for all metrics
  // -----------------------------------------------------------------------

  /**
   * Central registry.  All counters, meters, histograms, and timers are
   * created on-demand via `registry.counter(name)` / `registry.meter(name)`
   * etc.  Dropwizard lazily creates the metric on first access and returns
   * the same instance on subsequent calls, so there's no risk of duplicates.
   */
  private val registry = new MetricRegistry()

  /**
   * Tracks the total number of messages sent across the entire simulation.
   * Uses an AtomicLong for lock-free thread safety because multiple actors
   * may record sends concurrently.
   */
  private val totalSent = new AtomicLong(0L)

  /**
   * Tracks the total number of messages received across the entire simulation.
   */
  private val totalReceived = new AtomicLong(0L)

  /**
   * Tracks the total number of messages dropped due to edge-label violations.
   */
  private val totalDropped = new AtomicLong(0L)

  // -----------------------------------------------------------------------
  // Recording methods -- called by NodeActors during message processing
  // -----------------------------------------------------------------------

  /**
   * Record that a message was sent from a node.
   *
   * Creates a per-node, per-type counter so that the final report shows
   * traffic breakdowns.  The counter name follows the convention:
   *   `node.<nodeId>.sent.<msgType>`
   *
   * @param nodeId  The sending node's id.
   * @param msgType The message type label (e.g. "PING", "GOSSIP").
   */
  def recordMessageSent(nodeId: Int, msgType: String): Unit =
    registry.counter(s"node.$nodeId.sent.$msgType").inc()
    registry.counter(s"global.sent.$msgType").inc()
    totalSent.incrementAndGet()

  /**
   * Record that a message was successfully received and processed.
   *
   * @param nodeId  The receiving node's id.
   * @param msgType The message type label.
   */
  def recordMessageReceived(nodeId: Int, msgType: String): Unit =
    registry.counter(s"node.$nodeId.received.$msgType").inc()
    registry.counter(s"global.received.$msgType").inc()
    totalReceived.incrementAndGet()

  /**
   * Record that a message was dropped because its type was not in the
   * allowed set for the edge it arrived on.
   *
   * This is an important observability signal: a high drop rate may
   * indicate a misconfigured edge-labeling scheme.
   *
   * @param nodeId  The receiving node's id (where the drop occurred).
   * @param msgType The message type that was rejected.
   */
  def recordMessageDropped(nodeId: Int, msgType: String): Unit =
    registry.counter(s"node.$nodeId.dropped.$msgType").inc()
    registry.counter(s"global.dropped.$msgType").inc()
    totalDropped.incrementAndGet()

  /**
   * Record a significant algorithm lifecycle event.
   *
   * Used for events like "echo-initiated", "leader-elected",
   * "extinction-complete", etc.  These counters help verify algorithm
   * correctness.
   *
   * @param algorithm The algorithm name (e.g. "echo-extinction").
   * @param event     The event label (e.g. "wave-initiated").
   */
  def recordAlgorithmEvent(algorithm: String, event: String): Unit =
    registry.counter(s"algorithm.$algorithm.$event").inc()

  /**
   * Record a duration measurement in milliseconds.
   *
   * Useful for timing algorithm convergence, message round-trip times, etc.
   * Uses a Dropwizard Histogram for statistical aggregation (min, max, mean,
   * percentiles).
   *
   * @param key    The metric key (e.g. "echo.convergence_ms").
   * @param millis The duration in milliseconds.
   */
  def recordDuration(key: String, millis: Long): Unit =
    registry.histogram(s"duration.$key").update(millis)

  /**
   * Increment a generic counter by one.
   *
   * Catch-all for ad-hoc metrics that don't fit the send/receive/drop
   * pattern.
   *
   * @param key The counter name.
   */
  def incrementCounter(key: String): Unit =
    registry.counter(key).inc()

  // -----------------------------------------------------------------------
  // Reporting -- called once at the end of the simulation
  // -----------------------------------------------------------------------

  /**
   * Print a summary of all collected metrics to stdout.
   *
   * This method iterates over the registry's counters, histograms, and
   * meters, printing each with its current value.  The output is intended
   * for the terminal / CI log -- for machine-readable export, use
   * Dropwizard's CsvReporter or JmxReporter.
   *
   * Thread safety: this should only be called after all actors have
   * stopped, so no concurrent modifications are expected.  Even if they
   * were, Dropwizard's iterators are safe under concurrent mutation.
   */
  def printSummary(): Unit =
    println("=" * 72)
    println("  SIMULATION METRICS SUMMARY")
    println("=" * 72)
    println()
    println(s"  Total messages sent:     ${totalSent.get()}")
    println(s"  Total messages received: ${totalReceived.get()}")
    println(s"  Total messages dropped:  ${totalDropped.get()}")
    println()

    // -- Counters --
    println("  ── Counters ──")
    val counters = registry.getCounters()
    // Convert Java Map to Scala for functional iteration.
    import scala.jdk.CollectionConverters.*
    counters.asScala.toList.sortBy(_._1).foreach { (name, counter) =>
      println(f"    $name%-50s ${counter.getCount}%10d")
    }
    println()

    // -- Histograms --
    val histograms = registry.getHistograms()
    if !histograms.isEmpty then
      println("  ── Histograms (durations) ──")
      histograms.asScala.toList.sortBy(_._1).foreach { (name, hist) =>
        val snap = hist.getSnapshot
        println(f"    $name%-40s count=${hist.getCount}%d  " +
                f"min=${snap.getMin}%d  max=${snap.getMax}%d  " +
                f"mean=${snap.getMean}%.2f  p99=${snap.get99thPercentile}%.2f")
      }
      println()

    println("=" * 72)
