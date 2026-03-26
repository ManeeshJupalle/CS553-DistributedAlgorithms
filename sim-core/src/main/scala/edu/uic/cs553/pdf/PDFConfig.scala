package edu.uic.cs553.pdf

import scala.util.Random

/**
 * PDFConfig.scala -- Probability distributions over message types.
 *
 * Design rationale
 * ----------------
 * Each node in the simulation graph emits messages according to a discrete
 * probability distribution (PDF) over the set of message types.  This file
 * provides:
 *
 *   1. A sealed `enum` for the supported distribution families (Uniform and
 *      Zipf).  Scala 3 enums give us exhaustiveness checking for free.
 *
 *   2. A `PDFSampler` utility object that can *build* a PDF from a list of
 *      message types and a family, *validate* that a PDF sums to 1.0, and
 *      *sample* a message type from a PDF using a provided RNG.
 *
 * Why Zipf?
 * ---------
 * Real-world distributed systems often exhibit skewed communication patterns:
 * a few message types dominate traffic while others are rare.  Zipf's law
 * models this nicely with a single `skew` parameter (s).  When s = 0 the
 * distribution degenerates to uniform; as s grows the first-ranked message
 * type dominates.
 *
 * All functions are pure; randomness is injected via an explicit
 * `scala.util.Random` argument so that callers control determinism.
 */

// ---------------------------------------------------------------------------
// Distribution family enum
// ---------------------------------------------------------------------------

/**
 * Supported distribution families for building a PDF over message types.
 *
 * Using Scala 3 `enum` instead of `sealed trait` + `case object` gives us:
 *   - Exhaustive pattern matching enforced by the compiler
 *   - Ordinal and `values` for free
 *   - Compact syntax
 */
enum DistributionFamily:
  /** Every message type is equally likely: P(type_k) = 1/N. */
  case Uniform

  /**
   * Zipf (power-law) distribution: P(type_k) = (1/k^s) / H(N,s)
   * where H(N,s) = sum_{j=1}^{N} 1/j^s is the generalised harmonic number.
   *
   * @param skew The exponent s.  s = 0 gives uniform; s = 1 gives classic
   *             Zipf; larger s increases skew toward the first-ranked type.
   */
  case Zipf(skew: Double)

// ---------------------------------------------------------------------------
// PDFSampler utility
// ---------------------------------------------------------------------------

/**
 * Utility object for building, validating, and sampling from discrete
 * probability distributions over message types.
 */
object PDFSampler:

  /**
   * Build a normalised PDF over the given message types.
   *
   * @param messageTypes Non-empty list of message type labels.
   * @param family       Distribution family to apply.
   * @return A Map from message type to its probability.  Values sum to 1.0
   *         (within floating-point precision).
   * @throws IllegalArgumentException if `messageTypes` is empty.
   */
  def buildPDF(
    messageTypes: List[String],
    family:       DistributionFamily
  ): Map[String, Double] =
    require(messageTypes.nonEmpty, "Cannot build a PDF over zero message types")

    family match
      case DistributionFamily.Uniform =>
        // Each type gets equal probability 1/N.
        val prob = 1.0 / messageTypes.size
        messageTypes.map(mt => mt -> prob).toMap

      case DistributionFamily.Zipf(skew) =>
        // Zipf formula: weight(k) = 1 / k^s  for k = 1, 2, ..., N
        // The rank index k starts at 1 (not 0), so we zip with a 1-based
        // index produced by `zipWithIndex` followed by `+ 1`.
        val rawWeights: List[(String, Double)] =
          messageTypes.zipWithIndex.map { (mt, idx) =>
            val rank = idx + 1
            mt -> (1.0 / math.pow(rank.toDouble, skew))
          }

        // Normalise: divide each weight by the sum of all weights (H(N,s)).
        val harmonicSum = rawWeights.map(_._2).sum
        rawWeights.map { (mt, w) => mt -> (w / harmonicSum) }.toMap

  /**
   * Validate that a PDF's probabilities sum to 1.0 within the given
   * tolerance, and that no individual probability is negative.
   *
   * @param pdf       The distribution to validate.
   * @param tolerance Maximum allowed deviation of the sum from 1.0.
   * @return `true` iff the PDF is well-formed.
   */
  def validatePDF(pdf: Map[String, Double], tolerance: Double = 0.01): Boolean =
    val allNonNegative = pdf.values.forall(_ >= 0.0)
    val sumClose       = math.abs(pdf.values.sum - 1.0) <= tolerance
    allNonNegative && sumClose

  /**
   * Sample a single message type from the PDF using the supplied RNG.
   *
   * Algorithm: classic *inverse-CDF* (alias: *roulette-wheel*) sampling.
   * Generate a uniform random number r in [0, 1), then walk through the
   * cumulative distribution until we exceed r.  The walk is implemented as
   * a `foldLeft` that short-circuits via an `Either` to avoid processing
   * the remaining entries once the sample is found.
   *
   * @param pdf The probability distribution (must be valid -- see
   *            [[validatePDF]]).
   * @param rng A `scala.util.Random` instance; the caller controls the seed.
   * @return The sampled message type label.
   * @throws NoSuchElementException if the PDF is empty.
   */
  def sample(pdf: Map[String, Double], rng: Random): String =
    require(pdf.nonEmpty, "Cannot sample from an empty PDF")

    val r = rng.nextDouble()

    // Walk the entries, accumulating probability mass.  We use `Either`:
    //   Left(accumulatedMass) -- still searching
    //   Right(chosenType)     -- found our sample
    val result: Either[Double, String] =
      pdf.toList.foldLeft[Either[Double, String]](Left(0.0)) {
        case (Right(found), _)       => Right(found)   // already sampled
        case (Left(cumulative), (mt, prob)) =>
          val newCumulative = cumulative + prob
          if newCumulative > r then Right(mt)
          else Left(newCumulative)
      }

    // If floating-point rounding prevented selection (very rare edge case
    // when r ~ 1.0), fall back to the last entry.
    result.getOrElse(pdf.keys.last)
