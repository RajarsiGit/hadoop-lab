-- Lab 4: put Hive on top of files that already live in HDFS.
-- Run: docker compose exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -f /lab/hive/01-tables.sql

CREATE DATABASE IF NOT EXISTS weblogs;
USE weblogs;

-- EXTERNAL = Hive only stores the schema in its metastore. The data stays where the
-- LogGenerator wrote it, and DROP TABLE leaves the files alone.
-- RegexSerDe turns each raw log line into columns (all strings) at read time:
-- "schema on read".
DROP TABLE IF EXISTS access_logs;
CREATE EXTERNAL TABLE access_logs (
  ip      STRING,
  ts      STRING,
  method  STRING,
  url     STRING,
  status  STRING,
  bytes   STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES (
  'input.regex' = '^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] "(\\S+) (\\S+) \\S+" (\\d{3}) (\\d+|-)$'
)
STORED AS TEXTFILE
LOCATION '/data/logs';

-- The output of your custom MapReduce job (Lab 3) as a table: tab-separated text.
-- Hive skips files that start with "_", such as _SUCCESS.
DROP TABLE IF EXISTS path_stats_mr;
CREATE EXTERNAL TABLE path_stats_mr (
  path          STRING,
  hits          BIGINT,
  bytes         BIGINT,
  server_errors BIGINT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/output/path-stats';

-- A MANAGED table in a columnar format: Hive owns these files, under
-- /user/hive/warehouse/weblogs.db/access_logs_orc. DROP TABLE deletes them.
-- Malformed lines don't match the regex and come back as all-NULL rows; filter them out.
DROP TABLE IF EXISTS access_logs_orc;
CREATE TABLE access_logs_orc STORED AS ORC AS
SELECT
  ip,
  from_unixtime(unix_timestamp(ts, 'dd/MMM/yyyy:HH:mm:ss Z')) AS event_time,
  method,
  regexp_replace(url, '\\?.*$', '') AS path,
  CAST(status AS INT)   AS status,
  CAST(bytes AS BIGINT) AS bytes
FROM access_logs
WHERE ip IS NOT NULL;

SHOW TABLES;
