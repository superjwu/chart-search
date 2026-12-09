package edu.uchicago.jiaxuanwu.shazam

import java.nio.{ByteBuffer, ByteOrder}
import java.time.{Instant, LocalDate, ZoneId}
import scala.collection.mutable
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Get, Increment, Put, Table}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.SparkConf
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.streaming.kafka010._
import org.json4s._
import org.json4s.jackson.JsonMethods.parse
import org.json4s.jackson.Serialization.write

/** Speed layer: Kafka minute bars -> each symbol's last 60 minutes -> analog forecast in HBase ("live"), scored
  * 30 minutes later with atomic counters ("scoreboard") that also add the window to the pattern sums and counts. */
object StreamLive {
  // day = epoch day, idx = minute (09:30 = 0), replay: a past session `alpaca.py replay` resends
  case class Bar(sym: String, day: Int, idx: Int, close: Double, replay: Boolean)
  case class Call(idx: Int, close: Double, pred: Int, patterns: Seq[String])
  case class Analog(symId: Int, t: Int, fwdBp: Int, r: Double)

  /** One symbol's session so far (state lives in the driver: the job runs in local mode). */
  class Session(val day: Int, val replay: Boolean) {
    val closes: Array[Double] = Array.fill(390)(Double.NaN)
    var calls: Vector[Call] = Vector()
    val free: mutable.Map[String, Int] = mutable.Map[String, Int]().withDefaultValue(0)
  }

  val tf = Shape.Minute
  val F = Bytes.toBytes("f")
  implicit val formats: Formats = DefaultFormats
  val shapes = Shape.templateShapes(tf.L)
  val patternNames = Shape.templates.map(t => t._1 -> t._2).toMap
  val sessions = mutable.Map[String, Session]()

  def label(t: Int) = f"${LocalDate.ofEpochDay(t / 1440)} ${t % 1440 / 60}%02d:${t % 60}%02d"

  def parseBar(json: String): Option[Bar] = scala.util.Try {
    val j = parse(json)
    val ny = Instant.parse((j \ "t").extract[String]).atZone(ZoneId.of("America/New_York"))
    val idx = ny.getHour * 60 + ny.getMinute - 570
    val replay = (j \ "src").extractOpt[String].exists(_.startsWith("replay"))
    Bar((j \ "sym").extract[String], ny.toLocalDate.toEpochDay.toInt, idx, (j \ "c").extract[Double], replay)
  }.toOption.filter(b => b.idx >= 0 && b.idx < 390 && b.close > 0)

  def cell(table: Table, row: String, column: String): Option[Array[Byte]] =
    Option(table.get(new Get(Bytes.toBytes(row))).getValue(F, Bytes.toBytes(column)))

  def increment(table: Table, row: String, columns: (String, Long)*): Unit = {
    val inc = new Increment(Bytes.toBytes(row))
    columns.foreach { case (c, v) => inc.addColumn(F, Bytes.toBytes(c), v) }
    table.increment(inc)
  }

  /** The API's lookup (api/search.js), simplified: the 3 LSH buckets, int8 re-rank, the best 50 with one per
    * symbol-day, all from before `day` (a replayed session, or one a batch rerun already indexed, is in the index). */
  def analogs(lsh: Table, p: Array[Double], day: Int): Seq[Analog] = {
    val q = Shape.quantize(p)
    val hits = (0 until Shape.T).flatMap(t => cell(lsh, Shape.bucketKey(tf.name, p, t), "w")).flatMap { w =>
      val b = ByteBuffer.wrap(w).order(ByteOrder.LITTLE_ENDIAN)
      val paa = new Array[Byte](Shape.P)
      Seq.fill(w.length / Shape.EntryBytes) {
        val (symId, t, fwdBp) = (b.getShort & 0xFFFF, b.getInt, b.getShort.toInt)
        b.get(paa)
        Analog(symId, t, fwdBp, Shape.qcorr(q, paa))
      }
    }
    hits.filter(_.t / 1440 < day).groupBy(a => (a.symId, a.t / 1440)).values.map(_.maxBy(_.r)).toSeq
      .sortBy(-_.r).take(50)
  }

  /** Score the calls whose outcome (30 minutes later) is now known, and add their windows to the pattern counts
    * (not a replay's: the batch layer already counted that session). */
  def score(sym: String, s: Session, x: Array[Double], board: Table, patterns: Table): Unit = {
    val (due, waiting) = s.calls.partition(_.idx + tf.H < x.length)
    s.calls = waiting
    for (c <- due) {
      val fwd = math.log(x(c.idx + tf.H) / c.close)
      if (c.pred != 0 && fwd != 0) { // a flat half hour is neither a hit nor a miss
        val hit = if (math.signum(fwd).toInt == c.pred) 1L else 0L
        increment(board, "S_ALL", "n" -> 1L, "hits" -> hit)
        increment(board, s"S_$sym", "n" -> 1L, "hits" -> hit)
      }
      val up = if (fwd > 0) 1L else 0L
      if (!s.replay)
        for (k <- c.patterns) increment(patterns, s"P|1m|$k", "n" -> 1L, "up" -> up, "sum_bp" -> math.round(fwd * 1e4))
    }
  }

  /** A new call on the last 60 minutes: its analogs' forecast becomes the symbol's row in the live view. */
  def forecast(sym: String, s: Session, x: Array[Double], z: Array[Double], symbols: Seq[String],
               lsh: Table, live: Table): Unit = {
    val cur = x.length - 1
    val hits = analogs(lsh, Shape.paa(z), s.day)
    val fwd = hits.map(_.fwdBp / 1e4).sorted
    val median = if (fwd.isEmpty) 0.0 else fwd(fwd.length / 2)
    val matched = Shape.matched(z, cur, tf.L, shapes, s.free)
    s.calls :+= Call(cur, x(cur), math.signum(median).toInt, matched)
    val best = hits.headOption.map { h =>
      Map("sym" -> symbols.lift(h.symId).getOrElse("?"), "when" -> label(h.t), "r" -> h.r)
    }
    val view = Map(
      "sym" -> sym,
      "when" -> label(s.day * 1440 + 570 + cur),
      "last" -> x(cur),
      "n" -> hits.length,
      "upShare" -> (if (fwd.isEmpty) 0.0 else fwd.count(_ > 0).toDouble / fwd.length),
      "median" -> (math.exp(median) - 1),
      "best" -> best,
      "patterns" -> matched.filter(_ != "ALL").map(patternNames))
    live.put(new Put(Bytes.toBytes(s"L_$sym")).addColumn(F, Bytes.toBytes("json"), Bytes.toBytes(write(view))))
  }

  def process(conn: Connection, bars: Seq[Bar]): Unit = {
    val names = Seq("live", "scoreboard", "patterns", "lsh", "meta")
    val tables = names.map(n => conn.getTable(TableName.valueOf(s"jiaxuanwu_shazam_$n")))
    val Seq(live, board, patterns, lsh, meta) = tables
    try {
      val symbols = parse(Bytes.toString(cell(meta, "symbols", "json").get)).extract[Seq[String]]
      for ((sym, symBars) <- bars.groupBy(_.sym)) {
        val today = symBars.map(_.day).max
        val s = sessions.get(sym).filter(_.day == today).getOrElse(new Session(today, symBars.exists(_.replay)))
        sessions(sym) = s
        symBars.filter(_.day == today).foreach(b => s.closes(b.idx) = b.close)
        increment(board, "S_ALL", "bars" -> symBars.length)
        increment(board, s"S_$sym", "bars" -> symBars.length)

        // the session up to its latest bar, gaps forward-filled (a leading gap takes the first bar)
        val cur = s.closes.lastIndexWhere(!_.isNaN)
        var last = s.closes.find(!_.isNaN).get
        val x = s.closes.take(cur + 1).map { v => if (!v.isNaN) last = v; last }
        score(sym, s, x, board, patterns)
        if (cur >= tf.L - 1 && !s.calls.exists(_.idx == cur))
          Shape.znorm(x.takeRight(tf.L).map(math.log)).foreach(z => forecast(sym, s, x, z, symbols, lsh, live))
      }
    } finally tables.foreach(_.close())
  }

  def main(args: Array[String]): Unit = {
    val ssc = new StreamingContext(new SparkConf().setAppName("jiaxuanwu-shazam-live"), Seconds(10))
    val kafka = Map[String, Object](
      "bootstrap.servers" -> args(0), "group.id" -> "jiaxuanwu-shazam-live",
      "key.deserializer" -> classOf[StringDeserializer], "value.deserializer" -> classOf[StringDeserializer],
      "auto.offset.reset" -> "latest", "enable.auto.commit" -> (false: java.lang.Boolean),
      // MSK IAM auth, as in the course's client.properties
      "security.protocol" -> "SASL_SSL", "sasl.mechanism" -> "AWS_MSK_IAM",
      "sasl.jaas.config" -> "software.amazon.msk.auth.iam.IAMLoginModule required;",
      "sasl.client.callback.handler.class" -> "software.amazon.msk.auth.iam.IAMClientCallbackHandler")
    val stream = KafkaUtils.createDirectStream[String, String](ssc, LocationStrategies.PreferConsistent,
      ConsumerStrategies.Subscribe[String, String](Seq("jiaxuanwu_shazam_bars"), kafka))
    lazy val conn = ConnectionFactory.createConnection(HBaseConfiguration.create())

    stream.foreachRDD { (rdd, time) =>
      val offsets = rdd.asInstanceOf[HasOffsetRanges].offsetRanges
      val messages = rdd.map(_.value)
      val bars = messages.collect().toSeq.flatMap(parseBar)
      if (bars.nonEmpty) {
        // lambda architecture: every live bar also lands, untouched, in the master dataset
        val day = LocalDate.ofEpochDay(bars.map(_.day).max).toString.replace("-", "")
        messages.coalesce(1).saveAsTextFile(s"${Lake.Base}/raw/alpaca/live/day=$day/batch-${time.milliseconds}")
        try {
          process(conn, bars)
          println(s"${Instant.now()} ${bars.length} bars")
        } catch {
          case e: java.io.IOException => println(s"${Instant.now()} HBase unavailable, batch skipped: ${e.getMessage}")
        }
      }
      stream.asInstanceOf[CanCommitOffsets].commitAsync(offsets)
    }
    ssc.start()
    ssc.awaitTermination()
  }
}
