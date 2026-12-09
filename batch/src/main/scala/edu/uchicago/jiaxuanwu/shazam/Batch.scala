package edu.uchicago.jiaxuanwu.shazam

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.json4s.DefaultFormats
import org.json4s.jackson.Serialization.write

/** A price series windows are cut from: one symbol's daily history, or one symbol-session of minute bars.
  * t = epoch day (daily) or New York minutes since 1970-01-01 (minute). */
case class Series(sym: String, key: String, x: Array[Double], t: Array[Int])

/** Batch views -> serving views (ORC; hql/load_hbase.hql copies them into HBase):
  *   lsh       "tf|table|bucket" -> packed entries of every window hashed there (SimHash LSH)
  *   series1d  "SYM" -> daily closes + day numbers;   day1m "SYM|yyyymmdd" -> one session's minute closes
  *   patterns  "P|tf|pattern" -> count, ups and summed bp of what followed each textbook shape ("ALL" = baseline)
  *   meta      name -> JSON (symbol ids, LSH hyperplanes, sizes, baseline, each symbol's last minute session) */
object Batch {
  val Cap = 20000 // entries per bucket row (560 kB); a crowded bucket keeps a deterministic sample
  implicit val formats: DefaultFormats.type = DefaultFormats

  def daily(spark: SparkSession): RDD[Series] = {
    import spark.implicits._
    spark.read.orc(s"${Lake.Batch}/bars_1d")
      .groupBy("sym").agg(sort_array(collect_list(struct("day", "adjclose"))).as("bars"))
      .as[(String, Seq[(Int, Double)])].rdd
      .map { case (sym, bars) => Series(sym, sym, bars.map(_._2).toArray, bars.map(_._1).toArray) }
  }

  /** Sessions with at least 80% of their minutes traded (and 2 hours long); gaps are forward-filled. */
  def minute(spark: SparkSession): RDD[Series] = {
    import spark.implicits._
    spark.read.orc(s"${Lake.Batch}/bars_1m")
      .groupBy("sym", "d").agg(collect_list(struct("idx", "c")).as("bars"))
      .as[(String, Int, Seq[(Short, Float)])].rdd
      .flatMap { case (sym, d, bars) =>
        val close = bars.map(b => b._1.toInt -> b._2.toDouble).toMap
        val len = close.keys.max + 1
        var last = close(close.keys.min) // a leading gap takes the first traded minute
        val x = Array.tabulate(len) { i => last = close.getOrElse(i, last); last }
        val open = java.time.LocalDate.of(d / 10000, d / 100 % 100, d % 100).toEpochDay.toInt * 1440 + 570
        if (bars.length < 0.8 * len || len < 120) None
        else Some(Series(sym, s"$sym|$d", x, Array.tabulate(len)(open + _)))
      }
  }

  /** (end index, z-normalized log prices, forward log return) of every window whose outcome is known. */
  def windows(s: Series, tf: Timeframe, stride: Int): Iterator[(Int, Array[Double], Double)] = {
    val lx = s.x.map(math.log)
    (tf.L - 1 to s.x.length - 1 - tf.H by stride).iterator.flatMap { e =>
      Shape.znorm(lx.slice(e - tf.L + 1, e + 1)).map(z => (e, z, lx(e + tf.H) - lx(e)))
    }
  }

  /** ((tf, pattern), (matches, ups, summed bp)) of one series. */
  def patterns(s: Series, tf: Timeframe, shapes: Seq[(String, Array[Double])]) = {
    val free = scala.collection.mutable.Map[String, Int]().withDefaultValue(0)
    windows(s, tf, 1).flatMap { case (e, z, fwd) =>
      val outcome = (1L, if (fwd > 0) 1L else 0L, math.round(fwd * 1e4))
      Shape.matched(z, e, tf.L, shapes, free).map(k => ((tf.name, k), outcome))
    }
  }

  def main(args: Array[String]): Unit = {
    val spark = Lake.spark("batch")
    import spark.implicits._
    val sets = Seq(Shape.Daily -> daily(spark).cache(), Shape.Minute -> minute(spark).cache())
    val syms = sets.flatMap(_._2.map(_.sym).distinct().collect()).distinct.sorted
    val id = spark.sparkContext.broadcast(syms.zipWithIndex.toMap)
    def out(name: String) = s"${Lake.Serving}/$name"

    // LSH index: every window goes into one bucket per table
    val entries = sets.map { case (tf, rdd) =>
      rdd.flatMap(s => windows(s, tf, tf.stride).flatMap { case (e, z, fwd) =>
        val p = Shape.paa(z)
        val entry = Shape.entry(id.value(s.sym), s.t(e), math.round(fwd * 1e4), Shape.quantize(p))
        (0 until Shape.T).map(t => (Shape.bucketKey(tf.name, p, t), entry))
      })
    }.reduce(_ union _)
    entries.groupByKey(2000).map { case (key, all) =>
      val kept = if (all.size <= Cap) all.toArray else all.toArray.sortBy(java.util.Arrays.hashCode).take(Cap)
      (key, kept.flatten, all.size.toLong)
    }.toDF("rowkey", "w", "n").write.mode("overwrite").orc(out("lsh"))

    // price series, to chart the analogs and to query by ticker
    val (d, m) = (sets(0)._2, sets(1)._2)
    d.map(s => (s.sym, Shape.floats(s.x), Shape.ints(s.t))).toDF("rowkey", "c", "d")
      .write.mode("overwrite").orc(out("series1d"))
    m.map(s => (s.key, Shape.floats(s.x))).toDF("rowkey", "c")
      .write.mode("overwrite").orc(out("day1m"))

    // pattern statistics: sums and counts (never averages), so the speed layer can keep adding to the same cells
    val stats = sets.map { case (tf, rdd) =>
      val shapes = Shape.templateShapes(tf.L)
      rdd.flatMap(patterns(_, tf, shapes)).reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2, a._3 + b._3))
    }.reduce(_ union _).collect().toMap
    val names = Shape.templates.map(t => t._1 -> t._2).toMap + ("ALL" -> "All history (baseline)")
    stats.toSeq.map { case ((tf, k), (n, up, bp)) =>
      (s"P|$tf|$k", n, up, bp, write(Map("tf" -> tf, "pattern" -> k, "name" -> names(k))))
    }.toDF("rowkey", "n", "up", "sum_bp", "json").coalesce(1).write.mode("overwrite").orc(out("patterns"))

    // meta rows
    val lsh = spark.read.orc(out("lsh"))
    val params = sets.map { case (tf, rdd) =>
      val (n, up, _) = stats((tf.name, "ALL"))
      val returns = rdd.flatMap(s => windows(s, tf, tf.L).map(_._3)).toDF("r") // non-overlapping windows
      val median = returns.stat.approxQuantile("r", Array(0.5), 0.001)(0)
      val indexed = lsh.where(col("rowkey").startsWith(s"${tf.name}|0|")).agg(sum("n")).first().getLong(0)
      tf.name -> Map("L" -> tf.L, "H" -> tf.H, "windows" -> indexed,
        "baseline" -> Map("n" -> n, "upShare" -> up.toDouble / n, "median" -> (math.exp(median) - 1)))
    }.toMap
    val lastSession = m.map(s => (s.sym, s.key.split('|')(1))).reduceByKey((a, b) => if (a > b) a else b)
      .collect().toMap
    Seq(
      "symbols" -> write(syms),
      "params" -> write(params ++ Map("B" -> Shape.B, "planes" -> Shape.planes.map(_.toSeq).toSeq)),
      "lastSession1m" -> write(lastSession)
    ).toDF("rowkey", "json").coalesce(1).write.mode("overwrite").orc(out("meta"))
    println(s"symbols=${syms.length} ${write(params)}")
  }
}
