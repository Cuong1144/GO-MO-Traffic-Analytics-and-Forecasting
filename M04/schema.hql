CREATE DATABASE IF NOT EXISTS gomo_raw;

CREATE EXTERNAL TABLE IF NOT EXISTS gomo_raw.traffic (
  sensor_id STRING, entry_date STRING, traffic_intensity STRING,
  sensor_occupancy STRING, avg_speed STRING, read_error STRING, is_interpolated STRING
)
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING, `hour` STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
STORED AS TEXTFILE
LOCATION '/gomo/raw/traffic'
TBLPROPERTIES ('external.table.purge'='false');

CREATE EXTERNAL TABLE IF NOT EXISTS gomo_raw.sensors (
  id STRING, element_type STRING, district STRING, internal_code STRING,
  name STRING, utm_x STRING, utm_y STRING, longitude STRING, latitude STRING,
  lanes STRING, max_speed STRING, osm_name STRING
)
PARTITIONED BY (snapshot_id STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
STORED AS TEXTFILE
LOCATION '/gomo/raw/sensors'
TBLPROPERTIES ('external.table.purge'='false');
