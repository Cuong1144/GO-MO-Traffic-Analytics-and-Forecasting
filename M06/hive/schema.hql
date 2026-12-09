CREATE DATABASE IF NOT EXISTS ${hivevar:result_db};

CREATE EXTERNAL TABLE IF NOT EXISTS ${hivevar:result_db}.hourly_traffic (
  clock_hour STRING, sensors_in_window BIGINT, complete_panel_sensors BIGINT,
  clean_rows BIGINT, usable_slots BIGINT, interpolated_slots BIGINT,
  low_quality_slots BIGINT, unknown_quality_slots BIGINT,
  estimated_passages DECIMAL(20,2), panel_passages DECIMAL(20,2)
)
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING)
STORED AS ORC LOCATION '${hivevar:result_root}/hourly_traffic'
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS ${hivevar:result_db}.daily_traffic (
  included_hours ARRAY<STRING>, hours_with_data BIGINT, sensors_in_window BIGINT,
  complete_panel_sensors BIGINT, clean_rows BIGINT, usable_slots BIGINT,
  interpolated_slots BIGINT, low_quality_slots BIGINT, unknown_quality_slots BIGINT,
  estimated_passages DECIMAL(20,2), panel_passages DECIMAL(20,2)
)
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING)
STORED AS ORC LOCATION '${hivevar:result_root}/daily_traffic'
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS ${hivevar:result_db}.peak_hours (
  clock_hour STRING, peak_rank INT, complete_panel_sensors BIGINT,
  panel_passages DECIMAL(20,2)
)
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING)
STORED AS ORC LOCATION '${hivevar:result_root}/peak_hours'
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS ${hivevar:result_db}.location_comparison (
  sensor_id INT, sensor_matched BOOLEAN, sensor_snapshot_id STRING,
  name STRING, district INT, longitude DOUBLE, latitude DOUBLE,
  expected_slots BIGINT, clean_rows BIGINT, usable_slots BIGINT,
  interpolated_slots BIGINT, low_quality_slots BIGINT, unknown_quality_slots BIGINT,
  coverage_pct DECIMAL(7,2), estimated_passages DECIMAL(20,2),
  mean_rate_veh_per_hour DECIMAL(20,4)
)
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING)
STORED AS ORC LOCATION '${hivevar:result_root}/location_comparison'
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS ${hivevar:result_db}.top_locations (
  location_rank INT, sensor_id INT, sensor_snapshot_id STRING, name STRING, district INT,
  expected_slots BIGINT, estimated_passages DECIMAL(20,2), mean_rate_veh_per_hour DECIMAL(20,4)
)
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING)
STORED AS ORC LOCATION '${hivevar:result_root}/top_locations'
TBLPROPERTIES ('orc.compress'='SNAPPY');
