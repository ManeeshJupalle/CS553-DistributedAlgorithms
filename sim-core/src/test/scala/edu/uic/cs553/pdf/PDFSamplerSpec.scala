package edu.uic.cs553.pdf

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PDFSamplerSpec extends AnyFlatSpec with Matchers:

  "PDFSampler.validatePDF" should "accept a valid PDF that sums to 1.0" in {
    PDFSampler.validatePDF(Map("A" -> 0.5, "B" -> 0.5)) shouldBe true
  }

  it should "reject a PDF that sums to less than 0.99" in {
    PDFSampler.validatePDF(Map("A" -> 0.3, "B" -> 0.3)) shouldBe false
  }

  it should "reject a PDF with negative probabilities" in {
    PDFSampler.validatePDF(Map("A" -> -0.5, "B" -> 1.5)) shouldBe false
  }

  "PDFSampler.sample" should "produce deterministic results with the same seed" in {
    val pdf = Map("A" -> 0.5, "B" -> 0.3, "C" -> 0.2)
    val rng1 = new scala.util.Random(42L)
    val rng2 = new scala.util.Random(42L)
    val samples1 = (1 to 100).map(_ => PDFSampler.sample(pdf, rng1)).toList
    val samples2 = (1 to 100).map(_ => PDFSampler.sample(pdf, rng2)).toList
    samples1 shouldBe samples2
  }

  it should "only produce values that are keys in the PDF" in {
    val pdf = Map("X" -> 0.25, "Y" -> 0.25, "Z" -> 0.5)
    val rng = new scala.util.Random(77L)
    val validKeys = pdf.keySet
    val samples = (1 to 200).map(_ => PDFSampler.sample(pdf, rng)).toList
    samples.foreach { s =>
      validKeys should contain(s)
    }
  }

  "PDFSampler.buildPDF" should "produce a valid uniform distribution" in {
    val pdf = PDFSampler.buildPDF(List("A", "B", "C", "D"), DistributionFamily.Uniform)
    PDFSampler.validatePDF(pdf) shouldBe true
    pdf.values.foreach(_ shouldBe 0.25)
  }

  it should "produce a valid Zipf distribution" in {
    val pdf = PDFSampler.buildPDF(List("A", "B", "C"), DistributionFamily.Zipf(1.0))
    PDFSampler.validatePDF(pdf) shouldBe true
    // First rank should have the highest probability
    pdf("A") should be > pdf("B")
    pdf("B") should be > pdf("C")
  }

  it should "produce a distribution that sums to 1.0 for Zipf with high skew" in {
    val pdf = PDFSampler.buildPDF(
      List("alpha", "beta", "gamma", "delta", "epsilon"),
      DistributionFamily.Zipf(2.0)
    )
    PDFSampler.validatePDF(pdf) shouldBe true
    // With skew=2.0, first-ranked item should dominate
    pdf("alpha") should be > pdf("epsilon")
  }
