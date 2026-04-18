package edu.uic.cs553

import edu.uic.cs553.config.SimConfig
import edu.uic.cs553.actor.SimulationDriver

/**
 * SimMain.scala -- Command-line entry point for the distributed simulator.
 *
 * Design rationale
 * ----------------
 * This object provides a simple CLI that parses command-line arguments,
 * loads a HOCON configuration file, applies any command-line overrides,
 * and launches the simulation via [[SimulationDriver.run]].
 *
 * We intentionally avoid external CLI libraries (scopt, picocli, etc.) to
 * keep the dependency footprint minimal.  Argument parsing is done with a
 * functional fold over the args list, which is idiomatic Scala and avoids
 * mutable state.
 *
 * Usage
 * -----
 * {{{
 *   sbt "simCli/run --config conf/sim-default.conf"
 *   sbt "simCli/run --config conf/experiment1.conf --algorithm echo-extinction"
 *   sbt "simCli/run --config conf/experiment2.conf --run 60 --out output/exp2"
 * }}}
 *
 * Supported arguments
 * -------------------
 *   --config <path>       Path to the HOCON configuration file (required).
 *   --algorithm <name>    Override the algorithm setting from the config.
 *                         Supported: "echo-extinction", "peterson-kearns".
 *   --nodes <count>       Override the number of nodes in the simulation.
 *   --graph <path>        (Reserved) Path to a pre-generated graph JSON file.
 *   --run <seconds>       Override the simulation duration in seconds.
 *   --out <dir>           (Reserved) Output directory for results.
 *
 * Coding standards
 * ----------------
 *   - Scala 3.3.4 syntax.
 *   - No while/for loops -- functional fold for argument parsing.
 *   - Minimal var usage (none in this file).
 */
object SimMain:

  /**
   * Main entry point.
   *
   * Parses arguments, loads config, applies overrides, and runs the
   * simulation.  Exits with code 1 on errors.
   */
  def main(args: Array[String]): Unit =

    println("=" * 60)
    println("  CS 553 Distributed Systems Simulator")
    println("  University of Illinois Chicago")
    println("=" * 60)
    println()

    // ------------------------------------------------------------------
    // Step 1: Parse command-line arguments using a functional fold.
    //
    // The fold accumulates parsed values into a CliArgs case class.
    // Each iteration consumes one or two elements from the args list
    // (the flag and its value).
    // ------------------------------------------------------------------

    val cliArgs = parseArgs(args.toList)

    // Validate: --config is required.
    cliArgs.configPath match
      case None =>
        System.err.println("ERROR: --config <path> is required")
        System.err.println()
        printUsage()
        System.exit(1)

      case Some(configPath) =>
        println(s"[SimMain] Loading configuration from: $configPath")

        // --------------------------------------------------------------
        // Step 2: Load the SimConfig from the HOCON file.
        // --------------------------------------------------------------

        val baseConfig: SimConfig =
          try
            SimConfig.fromFile(configPath)
          catch
            case ex: Exception =>
              System.err.println(s"ERROR: Failed to load config: ${ex.getMessage}")
              System.exit(1)
              // Unreachable, but satisfies the compiler's type checker.
              throw ex

        // --------------------------------------------------------------
        // Step 3: Apply command-line overrides to the loaded config.
        //
        // Each override creates a new copy of the config (case class
        // copy method) with the overridden field.
        // --------------------------------------------------------------

        val configWithAlgorithm: SimConfig = cliArgs.algorithm match
          case Some(algo) =>
            println(s"[SimMain] Overriding algorithm: ${baseConfig.algorithm} -> $algo")
            baseConfig.copy(algorithm = algo)
          case None => baseConfig

        val configWithNodes: SimConfig = cliArgs.nodeCount match
          case Some(n) =>
            println(s"[SimMain] Overriding node count: ${configWithAlgorithm.graph.nodeCount} -> $n")
            configWithAlgorithm.copy(graph = configWithAlgorithm.graph.copy(nodeCount = n))
          case None => configWithAlgorithm

        val configWithProb: SimConfig = cliArgs.edgeProbability match
          case Some(p) =>
            println(s"[SimMain] Overriding edge probability: ${configWithNodes.graph.edgeProbability} -> $p")
            configWithNodes.copy(graph = configWithNodes.graph.copy(edgeProbability = p))
          case None => configWithNodes

        val configWithDuration: SimConfig = cliArgs.runDuration match
          case Some(dur) =>
            println(s"[SimMain] Overriding duration: ${configWithProb.durationSeconds}s -> ${dur}s")
            configWithProb.copy(durationSeconds = dur)
          case None => configWithProb

        // --graph <path> forces the driver to load a pre-generated graph
        // JSON (NetGameSim-style artifact intake) instead of synthesising
        // a fresh one.  This lets graders reproduce exact topologies by
        // checking an artifact into the repo or passing one on the CLI.
        val configWithGraphPath: SimConfig = cliArgs.graphPath match
          case Some(path) =>
            println(s"[SimMain] Overriding graph source: loading from $path")
            configWithDuration.copy(graphLoadFrom = Some(path))
          case None => configWithDuration

        val finalConfig = configWithGraphPath

        // Log the final configuration.
        println()
        println(s"[SimMain] Final configuration:")
        println(s"  Algorithm:       ${finalConfig.algorithm}")
        println(s"  Topology:        ${finalConfig.graph.topology}")
        println(s"  Node count:      ${finalConfig.graph.nodeCount}")
        println(s"  Edge probability: ${finalConfig.graph.edgeProbability}")
        println(s"  Seed:            ${finalConfig.graph.seed}")
        println(s"  Tick interval:   ${finalConfig.traffic.tickIntervalMs}ms")
        println(s"  Duration:        ${finalConfig.durationSeconds}s")
        println(s"  Initiators:      ${finalConfig.initiators}")
        println(s"  Failures:        ${finalConfig.failures.enabled}")
        println()

        // --------------------------------------------------------------
        // Step 4: Launch the simulation.
        // --------------------------------------------------------------

        SimulationDriver.run(finalConfig)

        println()
        println("[SimMain] Done.")

  // ====================================================================
  // Argument parsing
  // ====================================================================

  /**
   * Parsed command-line arguments.
   *
   * All fields are Options because every argument is optional (except
   * --config, which is validated after parsing).
   */
  private case class CliArgs(
    configPath:      Option[String] = None,
    algorithm:       Option[String] = None,
    nodeCount:       Option[Int]    = None,
    edgeProbability: Option[Double] = None,
    graphPath:       Option[String] = None,
    runDuration:     Option[Int]    = None,
    outputDir:       Option[String] = None
  )

  /**
   * Parse the argument list into a [[CliArgs]] using a tail-recursive
   * helper.
   *
   * Each flag is consumed along with its following value argument.
   * Unknown flags are warned about and skipped.
   *
   * This approach uses `match` on the head of the list rather than an
   * indexed loop, satisfying the "no while/for with induction variables"
   * coding standard.
   */
  private def parseArgs(args: List[String]): CliArgs =
    // Tail-recursive parse: consume head elements in pairs (flag + value).
    @scala.annotation.tailrec
    def loop(remaining: List[String], acc: CliArgs): CliArgs =
      remaining match
        case Nil => acc

        case "--config" :: value :: tail =>
          loop(tail, acc.copy(configPath = Some(value)))

        case "--algorithm" :: value :: tail =>
          loop(tail, acc.copy(algorithm = Some(value)))

        case "--nodes" :: value :: tail =>
          val count = value.toIntOption.getOrElse {
            System.err.println(s"WARNING: invalid --nodes value '$value', ignoring")
            acc.nodeCount.getOrElse(10)
          }
          loop(tail, acc.copy(nodeCount = Some(count)))

        case "--probability" :: value :: tail =>
          val prob = value.toDoubleOption.getOrElse {
            System.err.println(s"WARNING: invalid --probability value '$value', ignoring")
            acc.edgeProbability.getOrElse(0.3)
          }
          loop(tail, acc.copy(edgeProbability = Some(prob)))

        case "--graph" :: value :: tail =>
          loop(tail, acc.copy(graphPath = Some(value)))

        case "--run" :: value :: tail =>
          val duration = value.toIntOption.getOrElse {
            System.err.println(s"WARNING: invalid --run value '$value', ignoring")
            acc.runDuration.getOrElse(15)
          }
          loop(tail, acc.copy(runDuration = Some(duration)))

        case "--out" :: value :: tail =>
          loop(tail, acc.copy(outputDir = Some(value)))

        case unknown :: tail =>
          System.err.println(s"WARNING: unknown argument '$unknown', skipping")
          loop(tail, acc)

    loop(args, CliArgs())

  /**
   * Print usage information to stderr.
   */
  private def printUsage(): Unit =
    System.err.println("Usage: sbt \"simCli/run --config <path> [options]\"")
    System.err.println()
    System.err.println("Options:")
    System.err.println("  --config <path>       Path to HOCON config file (required)")
    System.err.println("  --algorithm <name>    Override algorithm (echo-extinction, peterson-kearns)")
    System.err.println("  --nodes <count>       Override number of nodes")
    System.err.println("  --probability <p>     Override edge probability (0.0-1.0)")
    System.err.println("  --graph <path>        Path to pre-generated graph JSON")
    System.err.println("  --run <seconds>       Override simulation duration")
    System.err.println("  --out <dir>           Output directory for results")
