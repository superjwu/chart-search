package edu.uchicago.jiaxuanwu.shazam

import org.scalatest.funsuite.AnyFunSuite

/** Pins the shape math. api/shape.test.js asserts the same fixture values: that is what guarantees the Lambda
  * hashes a query into the buckets the batch layer used for the same shape. */
class ShapeSpec extends AnyFunSuite {
  val prices: Array[Double] =
    Array.tabulate(60)(i => 100 * math.exp(0.002 * i + 0.01 * math.sin(i / 5.0) + 0.004 * math.cos(i / 2.0)))
  val z: Array[Double] = Shape.znorm(prices.map(math.log)).get

  test("z-shapes are zero-mean and unit-variance; PAA keeps P normalized points for any length") {
    assert(math.abs(z.sum) < 1e-9 && math.abs(z.map(v => v * v).sum / 60 - 1) < 1e-9)
    for (n <- Seq(60, 40, 37)) assert(Shape.paa(Shape.znorm(z.take(n)).get).length == Shape.P)
    assert(Shape.znorm(Array.fill(40)(5.0)).isEmpty)
  }

  test("fixture shared with the JS port") {
    val p = Shape.paa(z)
    val expected = Seq(-51, -45, -38, -29, -24, -28, -30, -24, -15, -9, -1, 13, 27, 32, 31, 33, 38, 39, 38, 46)
    assert(Shape.quantize(p).toSeq == expected.map(_.toByte))
    // to 1e-12, not bit-exact: Java's and V8's exp/log may differ in the last bit of the fixture prices
    assert(math.abs(p(0) + 1.603517160331357) < 1e-12 && math.abs(p(19) - 1.4233535605301757) < 1e-12)
  }

  test("a scaled copy hashes identically and correlates 1; entries pack to 28 bytes") {
    val a = Shape.paa(z)
    val b = Shape.paa(Shape.znorm(prices.map(v => math.log(v * 3.7))).get)
    (0 until Shape.T).foreach(t => assert(Shape.bucketKey("1d", a, t) == Shape.bucketKey("1d", b, t)))
    assert(Shape.qcorr(Shape.quantize(a), Shape.quantize(b)) > 0.9999)
    assert(Shape.entry(290, -2500, -374, Shape.quantize(a)).length == Shape.EntryBytes)
  }

  test("every template is a unit z-shape") {
    for ((_, _, f) <- Shape.templates) {
      val t = Shape.template(f, 40)
      assert(math.abs(Shape.dot(t, t) / 40 - 1) < 1e-9)
    }
  }

  test("a pattern matches itself, then waits L bars before it can count again") {
    val shapes = Shape.templateShapes(40)
    val hs = shapes.find(_._1 == "hs").get._2
    val free = scala.collection.mutable.Map[String, Int]().withDefaultValue(0)
    assert(Shape.matched(hs, 39, 40, shapes, free).toSet == Set("ALL", "hs"))
    assert(Shape.matched(hs, 40, 40, shapes, free).isEmpty)
    assert(Shape.matched(hs, 79, 40, shapes, free).toSet == Set("ALL", "hs"))
  }
}
