package edu.uchicago.jiaxuanwu.shazam

import java.time.LocalDate
import org.apache.spark.ml.classification.{GBTClassifier, LogisticRegression}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import org.json4s.DefaultFormats
import org.json4s.jackson.Serialization.write

/** SparkML: can a model learn from a window's shape (+ volatility, net move, time of day) whether the next H bars
  * go up? Trains on the past, tests on the future. Metrics -> serving/meta_ml (meta row "ml"), models -> /models. */
object ShapeML {
  implicit val formats: DefaultFormats.type = DefaultFormats
  val Features = (0 until Shape.P).map(i => s"shape_$i") ++ Seq("log_volatility", "window_return", "minute_of_session")

  def run(series: RDD[Series], tf: Timeframe, stride: Int, split: LocalDate, embargo: Int): Map[String, Any] = {
    val spark = Lake.spark("ml")
    import spark.implicits._
    val all = series.flatMap(s => Batch.windows(s, tf, stride).map { case (e, z, fwd) =>
      val returns = (e - tf.L + 2 to e).map(i => math.log(s.x(i) / s.x(i - 1)))
      val volatility = math.log(math.sqrt(returns.map(r => r * r).sum / returns.length) + 1e-6)
      val move = math.log(s.x(e) / s.x(e - tf.L + 1))
      val minuteOfSession = if (tf == Shape.Minute) e.toDouble else 0.0
      (s.t(e), if (fwd > 0) 1.0 else 0.0, Vectors.dense(Shape.paa(z) ++ Array(volatility, move, minuteOfSession)))
    }).toDF("t", "label", "features").cache()

    val splitT = split.toEpochDay.toInt * (if (tf == Shape.Minute) 1440 else 1)
    val before = all.filter(col("t") < splitT - embargo) // the embargo keeps training outcomes out of the test period
    val train = before.sample(math.min(1.0, 1.5e6 / before.count()), 53014L).cache()
    val test = all.filter(col("t") >= splitT).cache()
    val logreg = new LogisticRegression().setMaxIter(50).setRegParam(0.001).fit(train)
    val gbt = new GBTClassifier().setMaxIter(40).setMaxDepth(5).setSubsamplingRate(0.5).setSeed(53014L).fit(train)
    logreg.write.overwrite().save(s"${Lake.Base}/models/logreg_${tf.name}")
    gbt.write.overwrite().save(s"${Lake.Base}/models/gbt_${tf.name}")

    val auc = new BinaryClassificationEvaluator() // area under the ROC curve: 0.5 is a coin flip
    Map("split" -> split.toString, "train" -> train.count(), "test" -> test.count(),
      "testUp" -> test.agg(avg("label")).first().getDouble(0),
      "logreg" -> auc.evaluate(logreg.transform(test)), "gbt" -> auc.evaluate(gbt.transform(test)),
      "topFeatures" -> Features.zip(gbt.featureImportances.toArray).sortBy(-_._2).take(3).map(_._1))
  }

  def main(args: Array[String]): Unit = {
    val spark = Lake.spark("ml")
    import spark.implicits._
    val ml = write(Map(
      "1d" -> run(Batch.daily(spark), Shape.Daily, 5, LocalDate.of(2012, 1, 1), 30),   // train 1962-2011, test 2012+
      "1m" -> run(Batch.minute(spark), Shape.Minute, 30, LocalDate.of(2024, 1, 1), 0))) // train 2016-2023, test 2024+
    Seq(("ml", ml)).toDF("rowkey", "json").coalesce(1).write.mode("overwrite").orc(s"${Lake.Serving}/meta_ml")
    println(s"ml $ml")
  }
}
