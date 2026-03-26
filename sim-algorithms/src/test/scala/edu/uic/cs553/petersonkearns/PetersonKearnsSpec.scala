package edu.uic.cs553.petersonkearns

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PetersonKearnsSpec extends AnyFlatSpec with Matchers:

  "VectorClock.merge" should "compute component-wise maximum" in {
    val a = Map(0 -> 3, 1 -> 1, 2 -> 0)
    val b = Map(0 -> 1, 1 -> 4, 2 -> 2)
    val merged = VectorClock.merge(a, b)
    merged shouldBe Map(0 -> 3, 1 -> 4, 2 -> 2)
  }

  it should "handle disjoint key sets by treating missing entries as zero" in {
    val a = Map(0 -> 5)
    val b = Map(1 -> 3)
    val merged = VectorClock.merge(a, b)
    merged shouldBe Map(0 -> 5, 1 -> 3)
  }

  "VectorClock.increment" should "increment only the specified component" in {
    val vc = Map(0 -> 1, 1 -> 2, 2 -> 3)
    val incremented = VectorClock.increment(vc, 1)
    incremented shouldBe Map(0 -> 1, 1 -> 3, 2 -> 3)
  }

  it should "create the component if it does not exist" in {
    val vc = Map(0 -> 1)
    val incremented = VectorClock.increment(vc, 5)
    incremented(5) shouldBe 1
    incremented(0) shouldBe 1
  }

  "VectorClock.happensBefore" should "return true for causal ordering" in {
    val a = Map(0 -> 1, 1 -> 0)
    val b = Map(0 -> 2, 1 -> 1)
    VectorClock.happensBefore(a, b) shouldBe true
    VectorClock.happensBefore(b, a) shouldBe false
  }

  it should "return false for concurrent events" in {
    val a = Map(0 -> 2, 1 -> 0)
    val b = Map(0 -> 0, 1 -> 2)
    VectorClock.happensBefore(a, b) shouldBe false
    VectorClock.happensBefore(b, a) shouldBe false
    VectorClock.concurrent(a, b) shouldBe true
  }

  it should "return false when comparing identical clocks" in {
    val a = Map(0 -> 3, 1 -> 3)
    VectorClock.happensBefore(a, a) shouldBe false
  }

  "VectorClock.concurrent" should "return false when one clock dominates" in {
    val a = Map(0 -> 1, 1 -> 1)
    val b = Map(0 -> 2, 1 -> 2)
    VectorClock.concurrent(a, b) shouldBe false
  }

  "Extension methods" should "chain merge and increment fluently" in {
    val vc1 = Map(0 -> 1, 1 -> 0)
    val vc2 = Map(0 -> 0, 1 -> 2)
    // Merge then increment node 0
    val result = vc1.merge(vc2).increment(0)
    result shouldBe Map(0 -> 2, 1 -> 2)
  }

  it should "support happensBefore via extension syntax" in {
    val a = Map(0 -> 1, 1 -> 0)
    val b = Map(0 -> 2, 1 -> 1)
    (a happensBefore b) shouldBe true
    (b happensBefore a) shouldBe false
  }
