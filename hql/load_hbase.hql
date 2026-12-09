-- Serving layer: copy the ORC views Batch and ShapeML wrote into HBase through the HBaseStorageHandler, like the
-- course's WriteToHBase.hql. #b cells are binary: packed little-endian arrays for the Lambda, big-endian longs for
-- counters (the speed layer increments the same pattern cells).

-- 1. Hive tables over the ORC serving views (recreated, so their schema follows the jobs)
DROP TABLE IF EXISTS jiaxuanwu_shazam_lsh_stage;
DROP TABLE IF EXISTS jiaxuanwu_shazam_series1d_stage;
DROP TABLE IF EXISTS jiaxuanwu_shazam_day1m_stage;
DROP TABLE IF EXISTS jiaxuanwu_shazam_patterns_stage;
DROP TABLE IF EXISTS jiaxuanwu_shazam_meta_stage;
DROP TABLE IF EXISTS jiaxuanwu_shazam_meta_ml_stage;
CREATE EXTERNAL TABLE jiaxuanwu_shazam_lsh_stage (rowkey string, w binary, n bigint)
  STORED AS ORC LOCATION '/jiaxuanwu/shazam/serving/lsh';
CREATE EXTERNAL TABLE jiaxuanwu_shazam_series1d_stage (rowkey string, c binary, d binary)
  STORED AS ORC LOCATION '/jiaxuanwu/shazam/serving/series1d';
CREATE EXTERNAL TABLE jiaxuanwu_shazam_day1m_stage (rowkey string, c binary)
  STORED AS ORC LOCATION '/jiaxuanwu/shazam/serving/day1m';
CREATE EXTERNAL TABLE jiaxuanwu_shazam_patterns_stage (rowkey string, n bigint, up bigint, sum_bp bigint, json string)
  STORED AS ORC LOCATION '/jiaxuanwu/shazam/serving/patterns';
CREATE EXTERNAL TABLE jiaxuanwu_shazam_meta_stage (rowkey string, json string)
  STORED AS ORC LOCATION '/jiaxuanwu/shazam/serving/meta';
CREATE EXTERNAL TABLE jiaxuanwu_shazam_meta_ml_stage (rowkey string, json string)
  STORED AS ORC LOCATION '/jiaxuanwu/shazam/serving/meta_ml';

-- 2. Hive tables over the HBase tables (created once by create_hbase_tables.txt)
DROP TABLE IF EXISTS jiaxuanwu_shazam_lsh_hb;
DROP TABLE IF EXISTS jiaxuanwu_shazam_series1d_hb;
DROP TABLE IF EXISTS jiaxuanwu_shazam_day1m_hb;
DROP TABLE IF EXISTS jiaxuanwu_shazam_patterns_hb;
DROP TABLE IF EXISTS jiaxuanwu_shazam_meta_hb;
CREATE EXTERNAL TABLE jiaxuanwu_shazam_lsh_hb (rowkey string, w binary, n bigint)
  STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
  WITH SERDEPROPERTIES ('hbase.columns.mapping' = ':key,f:w#b,f:n#b')
  TBLPROPERTIES ('hbase.table.name' = 'jiaxuanwu_shazam_lsh');
CREATE EXTERNAL TABLE jiaxuanwu_shazam_series1d_hb (rowkey string, c binary, d binary)
  STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
  WITH SERDEPROPERTIES ('hbase.columns.mapping' = ':key,f:c#b,f:d#b')
  TBLPROPERTIES ('hbase.table.name' = 'jiaxuanwu_shazam_series1d');
CREATE EXTERNAL TABLE jiaxuanwu_shazam_day1m_hb (rowkey string, c binary)
  STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
  WITH SERDEPROPERTIES ('hbase.columns.mapping' = ':key,f:c#b')
  TBLPROPERTIES ('hbase.table.name' = 'jiaxuanwu_shazam_day1m');
CREATE EXTERNAL TABLE jiaxuanwu_shazam_patterns_hb (rowkey string, n bigint, up bigint, sum_bp bigint, json string)
  STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
  WITH SERDEPROPERTIES ('hbase.columns.mapping' = ':key,f:n#b,f:up#b,f:sum_bp#b,f:json')
  TBLPROPERTIES ('hbase.table.name' = 'jiaxuanwu_shazam_patterns');
CREATE EXTERNAL TABLE jiaxuanwu_shazam_meta_hb (rowkey string, json string)
  STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
  WITH SERDEPROPERTIES ('hbase.columns.mapping' = ':key,f:json')
  TBLPROPERTIES ('hbase.table.name' = 'jiaxuanwu_shazam_meta');

-- 3. copy
INSERT OVERWRITE TABLE jiaxuanwu_shazam_lsh_hb SELECT * FROM jiaxuanwu_shazam_lsh_stage;
INSERT OVERWRITE TABLE jiaxuanwu_shazam_series1d_hb SELECT * FROM jiaxuanwu_shazam_series1d_stage;
INSERT OVERWRITE TABLE jiaxuanwu_shazam_day1m_hb SELECT * FROM jiaxuanwu_shazam_day1m_stage;
INSERT OVERWRITE TABLE jiaxuanwu_shazam_patterns_hb SELECT * FROM jiaxuanwu_shazam_patterns_stage;
INSERT OVERWRITE TABLE jiaxuanwu_shazam_meta_hb SELECT * FROM jiaxuanwu_shazam_meta_stage;
INSERT INTO TABLE jiaxuanwu_shazam_meta_hb SELECT * FROM jiaxuanwu_shazam_meta_ml_stage;
