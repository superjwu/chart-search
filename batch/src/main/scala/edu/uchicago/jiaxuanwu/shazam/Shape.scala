package edu.uchicago.jiaxuanwu.shazam

import java.nio.{ByteBuffer, ByteOrder}
import scala.collection.mutable

/** A window is L bars of history whose outcome is measured H bars later; the index keeps every stride-th one. */
case class Timeframe(name: String, L: Int, H: Int, stride: Int)

/** Shape math shared by the batch and speed layers. api/shape.js repeats znorm/paa/quantize/bucketKey with the
  * same floating-point operations in the same order, so a query hashes exactly like the historical windows. */
object Shape {
  val Daily = Timeframe("1d", 40, 20, 1)
  val Minute = Timeframe("1m", 60, 30, 10)
  val P = 20                     // PAA segments per window
  val T = 3                      // LSH tables
  val B = 12                     // SimHash bits per table
  val Q = 32.0                   // int8 scale of a z-scored PAA value
  val EntryBytes = 2 + 4 + 2 + P // index entry: symId u16 | t i32 | forward log return i16 (bp) | paa int8[P]
  val MatchCorr = 0.85           // a window "is" a pattern when its z-shape correlates this well with the template

  val planes: Array[Array[Double]] = {
    val random = new java.util.Random(53014)
    Array.fill(T * B, P)(random.nextGaussian())
  }

  def dot(a: Array[Double], b: Array[Double]): Double = {
    var sum = 0.0
    var i = 0
    while (i < a.length) { sum += a(i) * b(i); i += 1 }
    sum
  }

  def znorm(s: Array[Double]): Option[Array[Double]] = {
    val mean = s.sum / s.length
    val sd = math.sqrt(s.map(v => (v - mean) * (v - mean)).sum / s.length)
    if (sd < 1e-9) None else Some(s.map(v => (v - mean) / sd))
  }

  /** Means of P equal (fractional) segments, re-normalized so dot / P is a correlation. */
  def paa(s: Array[Double]): Array[Double] = {
    val n = s.length
    val means = Array.tabulate(P) { k =>
      val (a, b) = (k.toDouble * n / P, (k + 1).toDouble * n / P)
      val cells = math.floor(a).toInt until math.min(math.ceil(b).toInt, n)
      cells.map(j => (math.min(b, j + 1.0) - math.max(a, j.toDouble)) * s(j)).sum / (b - a)
    }
    znorm(means).getOrElse(new Array[Double](P))
  }

  def quantize(p: Array[Double]): Array[Byte] = p.map(v => math.max(-127L, math.min(127L, math.round(v * Q))).toByte)

  def qcorr(a: Array[Byte], b: Array[Byte]): Double = {
    val d = a.indices.map(i => a(i) * b(i)).sum
    val (na, nb) = (a.map(v => v * v).sum, b.map(v => v * v).sum)
    if (na == 0 || nb == 0) 0.0 else d / math.sqrt(na.toDouble * nb)
  }

  /** HBase row of table t: the B sign bits of the PAA against that table's random hyperplanes. */
  def bucketKey(tf: String, p: Array[Double], t: Int): String = {
    val bits = (0 until B).foldLeft(0)((h, b) => h << 1 | (if (dot(planes(t * B + b), p) >= 0) 1 else 0))
    f"$tf|$t|$bits%03x"
  }

  private def littleEndian(n: Int) = ByteBuffer.allocate(n).order(ByteOrder.LITTLE_ENDIAN)

  def entry(symId: Int, t: Int, fwdBp: Long, q: Array[Byte]): Array[Byte] = littleEndian(EntryBytes)
    .putShort(symId.toShort).putInt(t).putShort(math.max(-32767, math.min(32767, fwdBp)).toShort).put(q).array()

  def floats(a: Array[Double]): Array[Byte] = {
    val b = littleEndian(a.length * 4)
    a.foreach(v => b.putFloat(v.toFloat))
    b.array()
  }

  def ints(a: Array[Int]): Array[Byte] = {
    val b = littleEndian(a.length * 4)
    a.foreach(b.putInt)
    b.array()
  }

  /** Textbook shapes on [0, 1], scored by the batch and speed layers (the Myth-busting and Live tabs). */
  private def bump(x: Double, c: Double, w: Double) = math.exp(-math.pow((x - c) / w, 2))
  val templates: Seq[(String, String, Double => Double)] = Seq(
    ("hs", "Head & shoulders", x =>
      0.55 * bump(x, 0.2, 0.09) + bump(x, 0.5, 0.1) + 0.55 * bump(x, 0.8, 0.09) + 0.15 * x * (1 - x)),
    ("dbottom", "Double bottom", x => -bump(x, 0.3, 0.1) - bump(x, 0.7, 0.1) + 0.3 * x),
    ("vrec", "V recovery", x => math.abs(x - 0.5) * 2),
    ("cup", "Cup & handle", x =>
      if (x < 0.75) 1 - math.sin(x / 0.75 * math.Pi) * 0.8
      else 1 - 0.18 * math.sin((x - 0.75) / 0.25 * math.Pi) + (if (x > 0.95) (x - 0.95) * 4 else 0)),
    ("breakout", "Breakout", x => if (x < 0.7) 0.05 * math.sin(x * 40) else (x - 0.7) * 3),
    ("pumpdump", "Pump & dump", x => if (x < 0.6) math.pow(x / 0.6, 2) else 1 - (x - 0.6) / 0.4 * 0.9),
    ("knife", "Falling knife", x => -(x * x)),
    ("meltup", "Melt-up", x => math.pow(x, 2.5)))

  def template(f: Double => Double, L: Int): Array[Double] = znorm(Array.tabulate(L)(i => f(i.toDouble / (L - 1)))).get
  def templateShapes(L: Int): Seq[(String, Array[Double])] = templates.map(t => t._1 -> template(t._3, L))

  /** Patterns the window z (ending at bar e) matches. Each pattern counts at most once per L bars (`free` holds the
    * next bar it may match again), so overlapping windows are not counted twice. "ALL" takes every L-th window. */
  def matched(z: Array[Double], e: Int, L: Int, shapes: Seq[(String, Array[Double])],
              free: mutable.Map[String, Int]): Seq[String] = {
    val hits = "ALL" +: shapes.collect { case (k, t) if dot(z, t) / L >= MatchCorr => k }
    hits.filter(k => e >= free(k)).map { k => free(k) = e + L; k }
  }
}
