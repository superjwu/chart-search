package edu.uchicago.jiaxuanwu.shazam

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{Column, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** HDFS layout: an immutable raw zone, ORC batch views (Hive external tables), ORC serving views (loaded into
  * HBase). */
object Lake {
  val Base = "hdfs:///jiaxuanwu/shazam"
  val Batch = s"$Base/batch"
  val Serving = s"$Base/serving"

  def spark(app: String): SparkSession = SparkSession.builder()
    .appName(s"jiaxuanwu-shazam-$app").config("spark.sql.session.timeZone", "UTC").getOrCreate()

  def sym(c: Column): Column = regexp_replace(upper(c), "-", ".") // Yahoo writes BRK-B, Alpaca BRK.B
}

/** Raw Yahoo chart payloads -> batch/bars_1d: one row per finished symbol-day of a stock, ETF or index. */
object IngestDaily {
  val Schema: String = Seq(
    "meta struct<symbol:string, gmtoffset:bigint, instrumentType:string, regularMarketTime:bigint,",
    "  currentTradingPeriod:struct<regular:struct<start:bigint, end:bigint>>>,",
    "timestamp array<bigint>,",
    "indicators struct<quote:array<struct<open:array<double>, high:array<double>, low:array<double>,",
    "  close:array<double>, volume:array<bigint>>>, adjclose:array<struct<adjclose:array<double>>>>"
  ).mkString(" ")

  def main(args: Array[String]): Unit = {
    val spark = Lake.spark("ingest-daily")
    val quote = col("indicators.quote")(0)
    def at(c: Column) = c(col("i"))
    // A file fetched while its session was still trading ends with a bar whose "close" is only the last trade so far.
    val session = col("meta.currentTradingPeriod.regular")
    val unfinished = col("i") === size(col("timestamp")) - 1 && col("ts") >= session("start") &&
      col("meta.regularMarketTime") < session("end")
    spark.read.schema(Schema).json(s"${Lake.Base}/raw/yahoo/daily_chart")
      .where(col("meta.instrumentType").isin("EQUITY", "ETF", "INDEX")) // crypto/futures files stay raw-only
      .select(col("*"), posexplode(col("timestamp")).as(Seq("i", "ts")))
      .where(!coalesce(unfinished, lit(false)))
      .select(
        Lake.sym(col("meta.symbol")).as("sym"),
        floor((col("ts") + col("meta.gmtoffset")) / 86400).cast("int").as("day"),
        at(quote("open")).as("open"), at(quote("high")).as("high"), at(quote("low")).as("low"),
        at(quote("close")).as("close"),
        coalesce(at(col("indicators.adjclose")(0)("adjclose")), at(quote("close"))).as("adjclose"),
        at(quote("volume")).as("volume"))
      .where(col("close") > 0 && col("adjclose") > 0)
      .withColumn("date", date_format(date_add(lit("1970-01-01").cast("date"), col("day")), "yyyy-MM-dd"))
      .dropDuplicates("sym", "day")
      .repartition(8).write.mode("overwrite").orc(s"${Lake.Batch}/bars_1d")
  }
}

/** Raw Alpaca bars -> batch/bars_1m: regular-session bars keyed by New York date and minute (09:30 = 0). Two
  * sources: the historical backfill (SIP, the full tape) and the speed layer's archive of every bar it streamed
  * (IEX, close and volume only). A session found in both keeps only its backfill bars. */
object IngestMinute {
  val BackfillSchema = "payload struct<bars:map<string, array<struct<t:string, o:double, h:double, l:double, " +
    "c:double, v:double, n:bigint, vw:double>>>>"
  val LiveSchema = "sym string, t string, c double, v double"

  def main(args: Array[String]): Unit = {
    val spark = Lake.spark("ingest-minute")
    val backfill = spark.read.schema(BackfillSchema).json(s"${Lake.Base}/raw/alpaca/bars_1m/symbol=*/part-*.jsonl.gz")
      .select(explode(col("payload.bars")).as(Seq("sym", "bars")))
      .select(col("sym"), explode(col("bars")).as("b"))
      .select(col("sym"), col("b.*"), lit(false).as("live"))
    val liveFiles = s"${Lake.Base}/raw/alpaca/live/day=*/batch-*/part-*"
    val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)
    val bars =
      if (Option(fs.globStatus(new Path(liveFiles))).forall(_.isEmpty)) backfill // no speed layer run yet
      else {
        val live = spark.read.schema(LiveSchema).json(liveFiles).withColumn("live", lit(true))
        backfill.unionByName(live, allowMissingColumns = true) // live bars have no o, h, l, n, vw
      }

    val ny = from_utc_timestamp(to_timestamp(col("t")), "America/New_York")
    val minuteOfDay = hour(ny) * 60 + minute(ny)
    def float(c: String) = col(c).cast("float").as(c)
    bars
      .where(minuteOfDay >= 570 && minuteOfDay < 960 && col("c") > 0) // extended-hours bars stay in the raw zone
      .select(
        Lake.sym(col("sym")).as("sym"),
        date_format(ny, "yyyyMMdd").cast("int").as("d"),
        (minuteOfDay - 570).cast("smallint").as("idx"),
        float("o"), float("h"), float("l"), float("c"),
        col("v").cast("bigint").as("v"), col("n").cast("int").as("n"), float("vw"),
        year(ny).as("year"),
        col("live"))
      .withColumn("liveOnly", min("live").over(Window.partitionBy("sym", "d"))) // false: the session was backfilled
      .where(col("live") === col("liveOnly"))
      .drop("live", "liveOnly")
      .dropDuplicates("sym", "d", "idx")
      .repartition(col("year"), col("sym")).sortWithinPartitions("sym", "d", "idx")
      .write.mode("overwrite").partitionBy("year").orc(s"${Lake.Batch}/bars_1m")
  }
}
