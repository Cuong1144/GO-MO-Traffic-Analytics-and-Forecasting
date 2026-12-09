SET hive.execution.engine=tez;
SET hive.stats.autogather=false;

-- A usable observation covers one 15-minute interval.
CREATE TEMPORARY TABLE m06_sensor_hour STORED AS ORC AS
WITH observations AS (
  SELECT `hour` AS clock_hour, sensor_id, entry_date, sensor_matched, sensor_snapshot_id,
    name, district, longitude, latitude, read_error, is_interpolated,
    ${hivevar:rate_expression} AS rate, ${hivevar:rate_origin} AS rate_origin,
    ROW_NUMBER() OVER (PARTITION BY `hour`, sensor_id
      ORDER BY sensor_matched DESC, entry_date DESC) AS metadata_order
  FROM ${hivevar:observation_table}
  WHERE ${hivevar:observation_filter}
)
SELECT clock_hour, sensor_id,
  COUNT(*) AS clean_rows, COUNT(rate) AS usable_slots, SUM(rate) AS rate_sum,
  COUNT(CASE WHEN rate IS NOT NULL AND rate_origin='source_interpolated' THEN 1 END) AS interpolated_slots,
  COUNT(CASE WHEN rate IS NOT NULL AND rate_origin<>'model_recovered' AND read_error='E' THEN 1 END) AS low_quality_slots,
  COUNT(CASE WHEN rate IS NOT NULL AND rate_origin<>'model_recovered' AND read_error IS NULL THEN 1 END) AS unknown_quality_slots,
  MAX(CASE WHEN metadata_order=1 AND sensor_matched THEN entry_date END) AS metadata_at,
  MAX(CASE WHEN metadata_order=1 AND sensor_matched THEN sensor_snapshot_id END) AS sensor_snapshot_id,
  MAX(CASE WHEN metadata_order=1 AND sensor_matched THEN name END) AS name,
  MAX(CASE WHEN metadata_order=1 AND sensor_matched THEN district END) AS district,
  MAX(CASE WHEN metadata_order=1 AND sensor_matched THEN longitude END) AS longitude,
  MAX(CASE WHEN metadata_order=1 AND sensor_matched THEN latitude END) AS latitude
FROM observations
GROUP BY clock_hour, sensor_id;

CREATE TEMPORARY TABLE m06_sensor_window STORED AS ORC AS
WITH ranked_metadata AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY sensor_id
    ORDER BY metadata_at DESC, clock_hour DESC) AS metadata_order
  FROM m06_sensor_hour
)
SELECT sensor_id, SUM(clean_rows) AS clean_rows, SUM(usable_slots) AS usable_slots,
  SUM(rate_sum) AS rate_sum, SUM(interpolated_slots) AS interpolated_slots,
  SUM(low_quality_slots) AS low_quality_slots, SUM(unknown_quality_slots) AS unknown_quality_slots,
  COUNT(CASE WHEN usable_slots=4 AND clean_rows=4 THEN 1 END)=${hivevar:hour_count} AS complete_panel,
  COUNT(metadata_at)>0 AS sensor_matched,
  MAX(CASE WHEN metadata_order=1 THEN sensor_snapshot_id END) AS sensor_snapshot_id,
  MAX(CASE WHEN metadata_order=1 THEN name END) AS name,
  MAX(CASE WHEN metadata_order=1 THEN district END) AS district,
  MAX(CASE WHEN metadata_order=1 THEN longitude END) AS longitude,
  MAX(CASE WHEN metadata_order=1 THEN latitude END) AS latitude
FROM ranked_metadata
GROUP BY sensor_id;

-- A1. Include every published input hour, including hours without usable observations.
WITH hour_stats AS (
  SELECT h.clock_hour, SUM(h.clean_rows) AS clean_rows, SUM(h.usable_slots) AS usable_slots,
    SUM(h.interpolated_slots) AS interpolated_slots, SUM(h.low_quality_slots) AS low_quality_slots,
    SUM(h.unknown_quality_slots) AS unknown_quality_slots, SUM(h.rate_sum) AS rate_sum,
    SUM(CASE WHEN w.complete_panel THEN h.rate_sum END) AS panel_rate_sum
  FROM m06_sensor_hour h JOIN m06_sensor_window w ON h.sensor_id=w.sensor_id
  GROUP BY h.clock_hour
),
panel_size AS (
  SELECT COUNT(*) AS sensors_in_window, COUNT(CASE WHEN complete_panel THEN 1 END) AS complete_panel_sensors
  FROM m06_sensor_window
)
INSERT OVERWRITE TABLE ${hivevar:result_db}.hourly_traffic PARTITION (${hivevar:day_spec})
SELECT q.`hour`, p.sensors_in_window, p.complete_panel_sensors,
  COALESCE(h.clean_rows, 0), COALESCE(h.usable_slots, 0), COALESCE(h.interpolated_slots, 0),
  COALESCE(h.low_quality_slots, 0), COALESCE(h.unknown_quality_slots, 0),
  CAST(h.rate_sum / 4.0 AS DECIMAL(20,2)), CAST(h.panel_rate_sum / 4.0 AS DECIMAL(20,2))
FROM (${hivevar:hours_query}) q
LEFT JOIN hour_stats h ON q.`hour`=h.clock_hour
CROSS JOIN panel_size p;

-- A4/A5. All sensors can be compared with coverage visible. Ranking requires a common window.
WITH ranked_locations AS (
  SELECT sensor_id, DENSE_RANK() OVER (ORDER BY rate_sum DESC) AS location_rank
  FROM m06_sensor_window
  WHERE sensor_matched AND complete_panel
)
FROM m06_sensor_window w LEFT JOIN ranked_locations r ON w.sensor_id=r.sensor_id
INSERT OVERWRITE TABLE ${hivevar:result_db}.location_comparison PARTITION (${hivevar:day_spec})
SELECT w.sensor_id, sensor_matched, sensor_snapshot_id, name, district, longitude, latitude,
  CAST(4 * ${hivevar:hour_count} AS BIGINT), clean_rows, usable_slots,
  interpolated_slots, low_quality_slots, unknown_quality_slots,
  CAST(100.0 * usable_slots / (4 * ${hivevar:hour_count}) AS DECIMAL(7,2)),
  CAST(rate_sum / 4.0 AS DECIMAL(20,2)),
  CAST(rate_sum / NULLIF(usable_slots, 0) AS DECIMAL(20,4))
INSERT OVERWRITE TABLE ${hivevar:result_db}.top_locations PARTITION (${hivevar:day_spec})
SELECT r.location_rank, w.sensor_id, sensor_snapshot_id, name, district,
  CAST(4 * ${hivevar:hour_count} AS BIGINT),
  CAST(rate_sum / 4.0 AS DECIMAL(20,2)),
  CAST(rate_sum / NULLIF(usable_slots, 0) AS DECIMAL(20,4))
WHERE r.location_rank <= 10;

-- A2/A3. Daily totals add the observed hours. Peak uses the same sensors in every hour.
INSERT OVERWRITE TABLE ${hivevar:result_db}.daily_traffic PARTITION (${hivevar:day_spec})
SELECT SORT_ARRAY(COLLECT_LIST(clock_hour)), COUNT(estimated_passages),
  MAX(sensors_in_window), MAX(complete_panel_sensors), SUM(clean_rows), SUM(usable_slots),
  SUM(interpolated_slots), SUM(low_quality_slots), SUM(unknown_quality_slots),
  CAST(SUM(estimated_passages) AS DECIMAL(20,2)), CAST(SUM(panel_passages) AS DECIMAL(20,2))
FROM ${hivevar:result_db}.hourly_traffic WHERE ${hivevar:day_filter};

INSERT OVERWRITE TABLE ${hivevar:result_db}.peak_hours PARTITION (${hivevar:day_spec})
SELECT clock_hour, DENSE_RANK() OVER (ORDER BY panel_passages DESC), complete_panel_sensors, panel_passages
FROM ${hivevar:result_db}.hourly_traffic
WHERE ${hivevar:day_filter} AND complete_panel_sensors > 0;
