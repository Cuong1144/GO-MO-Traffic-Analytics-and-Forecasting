SET hive.execution.engine=tez;

SELECT `hour`, COUNT(*), SUM(clean_rows)
FROM ${hivevar:clean_db}.traffic_quality WHERE ${hivevar:day_filter}
GROUP BY `hour` ORDER BY `hour`;

SELECT `hour`, COUNT(*), COUNT(traffic_intensity),
  CAST(SUM(CAST(traffic_intensity AS BIGINT)) / 4.0 AS DECIMAL(20,2))
FROM ${hivevar:clean_db}.traffic_enriched
WHERE ${hivevar:day_filter}
  AND (traffic_intensity IS NULL OR traffic_intensity >= 0)
  AND (read_error IS NULL OR read_error IN ('N','E'))
GROUP BY `hour` ORDER BY `hour`;

SELECT 'HOURLY', clock_hour, sensors_in_window, complete_panel_sensors, clean_rows,
  usable_slots, interpolated_slots, low_quality_slots, unknown_quality_slots,
  estimated_passages, panel_passages
FROM ${hivevar:result_db}.hourly_traffic WHERE ${hivevar:day_filter}
ORDER BY clock_hour;

SELECT 'DAILY', CONCAT_WS(',', included_hours), hours_with_data, sensors_in_window,
  complete_panel_sensors, clean_rows, usable_slots, interpolated_slots, low_quality_slots,
  unknown_quality_slots, estimated_passages, panel_passages
FROM ${hivevar:result_db}.daily_traffic WHERE ${hivevar:day_filter};

SELECT 'PEAK', clock_hour, peak_rank, complete_panel_sensors, panel_passages
FROM ${hivevar:result_db}.peak_hours WHERE ${hivevar:day_filter}
ORDER BY peak_rank, clock_hour;

SELECT 'LOCATIONS', COUNT(*), COUNT(DISTINCT sensor_id), COALESCE(SUM(clean_rows),0),
  COALESCE(SUM(usable_slots),0), SUM(estimated_passages),
  COUNT(CASE WHEN expected_slots<>4*${hivevar:hour_count}
               OR usable_slots>expected_slots THEN 1 END)
FROM ${hivevar:result_db}.location_comparison WHERE ${hivevar:day_filter};

SELECT 'TOP', location_rank, sensor_id, expected_slots, estimated_passages, mean_rate_veh_per_hour
FROM ${hivevar:result_db}.top_locations WHERE ${hivevar:day_filter}
ORDER BY location_rank, sensor_id;
