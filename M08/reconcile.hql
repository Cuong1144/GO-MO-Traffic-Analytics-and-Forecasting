SET hive.execution.engine=tez;

SELECT 'AUDIT', `hour`, sensor_snapshot_id, clean_rows
FROM gomo_clean.traffic_quality WHERE ${hivevar:day_filter} ORDER BY `hour`;

SELECT 'CLEAN', sensor_id, CAST(entry_date AS STRING), traffic_intensity, sensor_occupancy,
       avg_speed, max_speed, read_error, is_interpolated, sensor_matched
FROM gomo_clean.traffic_enriched WHERE ${hivevar:day_filter};

SELECT 'HIVE_SENSOR', sensor_id, clean_rows, usable_slots, estimated_passages,
       sensor_matched, expected_slots
FROM gomo_hive.location_comparison WHERE ${hivevar:day_filter};

SELECT 'NAMED_TOP', location_rank, sensor_id, BASE64(ENCODE(name,'UTF-8')), district,
       estimated_passages, mean_rate_veh_per_hour
FROM gomo_hive.top_locations WHERE ${hivevar:day_filter} ORDER BY location_rank, sensor_id;
