package edu.uic.cs553.graph

import upickle.default.*

import java.nio.file.{Files, Path, Paths}
import java.nio.charset.StandardCharsets

/**
 * GraphSerializer.scala -- JSON persistence for [[SimGraph]].
 *
 * Design rationale
 * ----------------
 * We use **upickle** for JSON because:
 *   - It has first-class Scala 3 support (no macro workarounds).
 *   - Derivation of ReadWriter instances for case classes is one-liner.
 *   - The generated JSON is human-readable, which is critical for debugging
 *     and for the project report where we display sample graph configs.
 *
 * The `given` ReadWriter instances are defined in the companion object so that
 * they are in implicit scope wherever `SimNode`, `SimEdge`, or `SimGraph` are
 * used with upickle.  Scala 3's `given`/`using` mechanism replaces the older
 * `implicit val` idiom.
 *
 * File I/O uses `java.nio.file` for safe path handling.  Errors propagate as
 * exceptions to the caller (the CLI / test harness) because this is a batch
 * simulation tool, not a long-running service -- fail-fast is appropriate.
 */
object GraphSerializer:

  // -----------------------------------------------------------------------
  // upickle ReadWriter derivations (Scala 3 `given` syntax)
  // -----------------------------------------------------------------------

  /**
   * Derived ReadWriter for [[SimNode]].
   *
   * upickle's `macroRW` macro generates a codec that serializes every
   * constructor parameter by name.  The resulting JSON looks like:
   *   { "id": 0, "pdf": { "DATA": 0.5, "CONTROL": 0.5 } }
   */
  given ReadWriter[SimNode] = macroRW[SimNode]

  /**
   * Derived ReadWriter for [[SimEdge]].
   *
   * `allowedMessages` (a Set[String]) serializes as a JSON array, which is
   * fine -- upickle handles standard-library collections automatically.
   */
  given ReadWriter[SimEdge] = macroRW[SimEdge]

  /**
   * Derived ReadWriter for [[SimGraph]].
   *
   * Because the nested types already have givens in scope, this derivation
   * "just works" for the full graph structure.
   */
  given ReadWriter[SimGraph] = macroRW[SimGraph]

  // -----------------------------------------------------------------------
  // Serialization API
  // -----------------------------------------------------------------------

  /**
   * Serialize a [[SimGraph]] to a pretty-printed JSON string.
   *
   * Pretty-printing (indent = 2) is chosen over compact JSON because the
   * primary consumers are humans reviewing simulation setups.
   */
  def toJson(graph: SimGraph): String =
    write(graph, indent = 2)

  /**
   * Deserialize a [[SimGraph]] from a JSON string.
   *
   * @throws upickle.core.AbortException if the JSON does not match the
   *         expected schema.
   */
  def fromJson(json: String): SimGraph =
    read[SimGraph](json)

  // -----------------------------------------------------------------------
  // File I/O
  // -----------------------------------------------------------------------

  /**
   * Write the graph as JSON to the given file path.
   *
   * Parent directories are created automatically so callers don't need to
   * pre-create the output folder.
   */
  def toFile(graph: SimGraph, path: String): Unit =
    val target = Paths.get(path)
    // Ensure parent directory exists (no-op if it already does).
    Option(target.getParent).foreach(Files.createDirectories(_))
    Files.writeString(target, toJson(graph), StandardCharsets.UTF_8)

  /**
   * Read a [[SimGraph]] from a JSON file on disk.
   *
   * @throws java.nio.file.NoSuchFileException if the file does not exist.
   * @throws upickle.core.AbortException       if the content is not valid
   *         SimGraph JSON.
   */
  def fromFile(path: String): SimGraph =
    val content = Files.readString(Paths.get(path), StandardCharsets.UTF_8)
    fromJson(content)
