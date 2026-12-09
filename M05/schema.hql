CREATE DATABASE IF NOT EXISTS @clean_db@;

CREATE EXTERNAL TABLE IF NOT EXISTS @clean_db@.traffic_enriched (
  sensor_id INT, entry_date TIMESTAMP,
  traffic_intensity INT, sensor_occupancy INT, avg_speed INT,
  read_error STRING, is_interpolated STRING,
  sensor_matched BOOLEAN, sensor_snapshot_id STRING,
  element_type STRING, district INT, internal_code STRING, name STRING,
  utm_x DOUBLE, utm_y DOUBLE, longitude DOUBLE, latitude DOUBLE,
  lanes INT, max_speed INT, osm_name STRING
)
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING, `hour` STRING)
STORED AS ORC
LOCATION '@clean_root@/traffic_enriched'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');

CREATE EXTERNAL TABLE IF NOT EXISTS @clean_db@.traffic_quality (
  sensor_snapshot_id STRING, join_strategy STRING, raw_rows BIGINT,
  invalid_key_rows BIGINT, duplicate_rows BIGINT, clean_rows BIGINT,
  matched_rows BIGINT, unmatched_rows BIGINT, unmatched_sensor_ids BIGINT,
  missing_measure_cells BIGINT, invalid_measure_cells BIGINT,
  invalid_flag_rows BIGINT
)
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING, `hour` STRING)
STORED AS ORC
LOCATION '@clean_root@/traffic_quality'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');
