-- Hive external tables over the ORC batch views Spark writes (schema-on-read; dropping a table keeps the data).
CREATE EXTERNAL TABLE IF NOT EXISTS jiaxuanwu_shazam_bars_1d (
  sym string, `day` int, open double, high double, low double, close double, adjclose double, volume bigint,
  `date` string)
STORED AS ORC LOCATION '/jiaxuanwu/shazam/batch/bars_1d';

CREATE EXTERNAL TABLE IF NOT EXISTS jiaxuanwu_shazam_bars_1m (
  sym string, d int, idx smallint, o float, h float, l float, c float, v bigint, n int, vw float)
PARTITIONED BY (year int)
STORED AS ORC LOCATION '/jiaxuanwu/shazam/batch/bars_1m';
MSCK REPAIR TABLE jiaxuanwu_shazam_bars_1m;
