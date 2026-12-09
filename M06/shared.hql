WITH clean AS (
  SELECT *, TRUE AS from_clean,
    CASE WHEN NOT COALESCE(sensor_matched,false) THEN 'unmatched_sensor'
      WHEN read_error IS NULL THEN 'source_quality_unknown'
      WHEN read_error='E' THEN 'source_low_quality'
      WHEN read_error='S' THEN 'source_error'
      WHEN read_error<>'N' THEN 'invalid_read_error'
      WHEN is_interpolated IS NULL OR NOT (is_interpolated RLIKE '^(0|[01]{{3}})$') THEN 'invalid_interpolation_flag'
    END AS fill_rule
  FROM {prefix}_c
), recovered AS (
  SELECT sensor_id, entry_date,
    MAX(IF(metric='traffic_intensity', recovered_value, NULL)) AS inferred_rate,
    MAX(IF(metric='sensor_occupancy', recovered_value, NULL)) AS inferred_occ,
    MAX(IF(metric='traffic_intensity', reason, NULL)) AS rate_reason,
    MAX(IF(metric='sensor_occupancy', reason, NULL)) AS occ_reason
  FROM {prefix}_r GROUP BY sensor_id, entry_date
), merged AS (
  SELECT COALESCE(c.sensor_id,r.sensor_id) AS sensor_id, COALESCE(c.entry_date,r.entry_date) AS entry_date,
    c.traffic_intensity, c.sensor_occupancy, c.avg_speed, c.read_error, c.is_interpolated,
    COALESCE(c.sensor_matched,false) AS sensor_matched, COALESCE(c.sensor_snapshot_id,'{snapshot}') AS sensor_snapshot_id,
    c.element_type,c.district,c.internal_code,c.name,c.utm_x,c.utm_y,c.longitude,c.latitude,c.lanes,c.max_speed,c.osm_name,
    IF(c.from_clean,'clean','expected_missing_row') AS row_source,
    IF(r.rate_reason=CASE WHEN c.from_clean IS NULL THEN 'absent_row' WHEN c.fill_rule IS NOT NULL THEN c.fill_rule
       WHEN SUBSTR(c.is_interpolated,1,1)='1' THEN 'gomo_interpolated'
       WHEN c.traffic_intensity IS NULL THEN 'missing_value' ELSE 'observed' END, r.inferred_rate, NULL) AS model_rate,
    IF(r.occ_reason=CASE WHEN c.from_clean IS NULL THEN 'absent_row' WHEN c.fill_rule IS NOT NULL THEN c.fill_rule
       WHEN SUBSTR(c.is_interpolated,2,1)='1' THEN 'gomo_interpolated'
       WHEN c.sensor_occupancy IS NULL THEN 'missing_value' ELSE 'observed' END, r.inferred_occ, NULL) AS model_occupancy,
    r.rate_reason, r.occ_reason
  FROM clean c FULL OUTER JOIN recovered r ON c.sensor_id=r.sensor_id AND c.entry_date=r.entry_date
), selected AS (
  SELECT *, SUBSTR(CAST(entry_date AS STRING),12,2) AS clock_hour,
    CASE WHEN model_rate IS NOT NULL THEN model_rate
      WHEN traffic_intensity>=0 AND (read_error IS NULL OR read_error IN ('N','E')) THEN CAST(traffic_intensity AS DECIMAL(18,6)) END AS selected_rate,
    CASE WHEN model_occupancy IS NOT NULL THEN model_occupancy
      WHEN sensor_occupancy BETWEEN 0 AND 100 AND (read_error IS NULL OR read_error IN ('N','E')) THEN CAST(sensor_occupancy AS DECIMAL(18,6)) END AS selected_occupancy,
    IF(avg_speed>=0 AND (read_error IS NULL OR read_error IN ('N','E')), avg_speed, NULL) AS selected_speed
  FROM merged
)
INSERT OVERWRITE TABLE {prefix}_out
SELECT sensor_id, entry_date, traffic_intensity, sensor_occupancy, avg_speed, read_error, is_interpolated,
  sensor_matched, sensor_snapshot_id, element_type, district, internal_code, name, utm_x, utm_y,
  longitude, latitude, lanes, max_speed, osm_name, selected_rate, selected_occupancy, selected_speed,
  CASE WHEN model_rate IS NOT NULL THEN 'model_recovered' WHEN selected_rate IS NULL THEN 'missing'
    WHEN SUBSTR(is_interpolated,1,1)='1' THEN 'source_interpolated' ELSE 'original' END,
  CASE WHEN model_occupancy IS NOT NULL THEN 'model_recovered' WHEN selected_occupancy IS NULL THEN 'missing'
    WHEN SUBSTR(is_interpolated,2,1)='1' THEN 'source_interpolated' ELSE 'original' END,
  CASE WHEN selected_speed IS NULL THEN 'missing'
    WHEN SUBSTR(is_interpolated,3,1)='1' THEN 'source_interpolated' ELSE 'original' END,
  row_source, IF(model_rate IS NOT NULL,rate_reason,NULL), IF(model_occupancy IS NOT NULL,occ_reason,NULL), clock_hour
FROM selected
WHERE ASSERT_TRUE(sensor_snapshot_id='{snapshot}' AND sensor_id IS NOT NULL AND sensor_id>=0 AND
  entry_date IS NOT NULL AND TO_DATE(entry_date)=CAST('{day}' AS DATE) AND clock_hour IN ({hours}) AND
  MINUTE(entry_date) IN (0,15,30,45) AND SECOND(entry_date)=0 AND
  (row_source='clean' OR model_rate IS NOT NULL OR model_occupancy IS NOT NULL)) IS NULL;
