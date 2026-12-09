CREATE EXTERNAL TABLE IF NOT EXISTS {table} (
  manifest_version STRING, date_madrid STRING, included_hours STRING, clock_hour STRING, metric STRING,
  row_keys BIGINT, original_slots BIGINT, source_interpolated_slots BIGINT, model_slots BIGINT,
  missing_slots BIGINT, coverage_pct DECIMAL(9,4), rate_sum DECIMAL(30,6), model_rate_sum DECIMAL(30,6),
  estimated_passages DECIMAL(32,8), model_passages DECIMAL(32,8), model_passage_share_pct DECIMAL(9,4)
) STORED AS ORC LOCATION '{location}' TBLPROPERTIES ('orc.compress'='SNAPPY');

WITH metric_scope AS (
  SELECT `hour`, metric FROM m06_manifest_hours
  LATERAL VIEW EXPLODE(ARRAY('traffic_intensity','sensor_occupancy','avg_speed')) m AS metric
), measured AS (
  SELECT clock_hour, metric, origin, value
  FROM {input_view}
  LATERAL VIEW STACK(3,
    'traffic_intensity',rate_source,selected_rate,
    'sensor_occupancy',occupancy_source,selected_occupancy,
    'avg_speed',speed_source,CAST(selected_speed AS DECIMAL(18,6))) m AS metric, origin, value
), counts AS (
  SELECT s.`hour`, s.metric, COUNT(m.origin) AS row_keys,
    COUNT(IF(m.origin='original',1,NULL)) AS original_slots,
    COUNT(IF(m.origin='source_interpolated',1,NULL)) AS source_interpolated_slots,
    COUNT(IF(m.origin='model_recovered',1,NULL)) AS model_slots,
    COUNT(IF(m.origin='missing',1,NULL)) AS missing_slots,
    SUM(IF(s.metric='traffic_intensity',m.value,NULL)) AS rate_sum,
    SUM(IF(s.metric='traffic_intensity' AND m.origin='model_recovered',m.value,NULL)) AS model_rate_sum
  FROM metric_scope s LEFT JOIN measured m ON s.`hour`=m.clock_hour AND s.metric=m.metric
  GROUP BY s.`hour`, s.metric
), totals AS (
  SELECT * FROM counts
  UNION ALL
  SELECT 'DAY', metric, SUM(row_keys), SUM(original_slots), SUM(source_interpolated_slots), SUM(model_slots),
    SUM(missing_slots), SUM(rate_sum), SUM(model_rate_sum) FROM counts GROUP BY metric
)
INSERT OVERWRITE TABLE {table}
SELECT '{version}', '{day}', '{hours}', `hour`, metric, row_keys, original_slots, source_interpolated_slots,
  model_slots, missing_slots, CAST(100.0 * (row_keys-missing_slots) / NULLIF(row_keys,0) AS DECIMAL(9,4)),
  rate_sum, IF(rate_sum IS NOT NULL,COALESCE(model_rate_sum,0),NULL),
  CAST(CAST(rate_sum AS DECIMAL(30,6)) * CAST(0.25 AS DECIMAL(2,2)) AS DECIMAL(32,8)),
  CAST(CAST(IF(rate_sum IS NOT NULL,COALESCE(model_rate_sum,0),NULL) AS DECIMAL(30,6))
       * CAST(0.25 AS DECIMAL(2,2)) AS DECIMAL(32,8)),
  CAST(100.0 * COALESCE(model_rate_sum,0) / NULLIF(rate_sum,0) AS DECIMAL(9,4))
FROM totals;
