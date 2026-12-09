WITH traffic_sample AS (
  SELECT sensor_id, entry_date
  FROM gomo_raw.traffic
  WHERE year='2022' AND month='01' AND day='01' AND hour IN ('00','01','02','03')
), sensors_snapshot AS (
  SELECT id
  FROM gomo_raw.sensors
  WHERE snapshot_id='${hivevar:snapshot}'
)
SELECT COUNT(*) AS joined_rows,
       COUNT(DISTINCT CONCAT(traffic_sample.sensor_id, '|', traffic_sample.entry_date)) AS unique_keys,
       COUNT(sensors_snapshot.id) AS matching_sensor_rows
FROM traffic_sample LEFT JOIN sensors_snapshot ON traffic_sample.sensor_id=sensors_snapshot.id;
