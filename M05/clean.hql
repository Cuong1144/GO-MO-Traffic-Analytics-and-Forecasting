WITH sensor_typed AS (
  SELECT
    CASE WHEN TRIM(id) RLIKE '^[0-9]+([.]0+)?$' THEN CAST(REGEXP_REPLACE(TRIM(id),'[.]0+$','') AS INT) END AS sensor_id,
    CASE UPPER(TRIM(element_type)) WHEN 'URB' THEN 'URB' WHEN 'M30' THEN 'M30'
      WHEN 'OTHER' THEN 'other' END AS element_type,
    CASE WHEN TRIM(district) RLIKE '^[0-9]+([.]0+)?$' THEN CAST(REGEXP_REPLACE(TRIM(district),'[.]0+$','') AS INT) END AS district,
    NULLIF(TRIM(internal_code), '') AS internal_code,
    NULLIF(TRIM(name), '') AS name,
    CAST(TRIM(utm_x) AS DOUBLE) AS utm_x, CAST(TRIM(utm_y) AS DOUBLE) AS utm_y,
    CAST(TRIM(longitude) AS DOUBLE) AS longitude, CAST(TRIM(latitude) AS DOUBLE) AS latitude,
    CASE WHEN TRIM(lanes) RLIKE '^[0-9]+([.]0+)?$' THEN CAST(REGEXP_REPLACE(TRIM(lanes),'[.]0+$','') AS INT) END AS lanes,
    CASE WHEN TRIM(max_speed) RLIKE '^[0-9]+([.]0+)?$' THEN CAST(REGEXP_REPLACE(TRIM(max_speed),'[.]0+$','') AS INT) END AS max_speed,
    NULLIF(TRIM(osm_name), '') AS osm_name
  FROM @raw_db@.sensors
  WHERE snapshot_id = '@snapshot@'
),
sensor_normalized AS (
  SELECT sensor_id, element_type,
    CASE WHEN district BETWEEN 1 AND 21 THEN district END AS district,
    internal_code, name,
    CASE WHEN utm_x BETWEEN 100000 AND 900000 THEN utm_x END AS utm_x,
    CASE WHEN utm_y BETWEEN 0 AND 10000000 THEN utm_y END AS utm_y,
    CASE WHEN longitude BETWEEN -180 AND 180 AND latitude BETWEEN -90 AND 90 THEN longitude END AS longitude,
    CASE WHEN longitude BETWEEN -180 AND 180 AND latitude BETWEEN -90 AND 90 THEN latitude END AS latitude,
    CASE WHEN lanes > 0 THEN lanes END AS lanes,
    CASE WHEN max_speed > 0 THEN max_speed END AS max_speed, osm_name
  FROM sensor_typed WHERE sensor_id IS NOT NULL
),
sensor_ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY sensor_id ORDER BY
    (CASE WHEN element_type IS NULL THEN 1 ELSE 0 END
     + CASE WHEN internal_code IS NULL THEN 1 ELSE 0 END
     + CASE WHEN name IS NULL THEN 1 ELSE 0 END
     + CASE WHEN district IS NULL THEN 1 ELSE 0 END
     + CASE WHEN utm_x IS NULL OR utm_y IS NULL THEN 1 ELSE 0 END
     + CASE WHEN longitude IS NULL THEN 1 ELSE 0 END
     + CASE WHEN lanes IS NULL THEN 1 ELSE 0 END
     + CASE WHEN max_speed IS NULL THEN 1 ELSE 0 END
     + CASE WHEN osm_name IS NULL THEN 1 ELSE 0 END),
    element_type, district, internal_code, name, utm_x, utm_y,
    longitude, latitude, lanes, max_speed, osm_name) AS sensor_rank
  FROM sensor_normalized
),
traffic_source AS (
  SELECT `hour` AS partition_hour, TRIM(sensor_id) AS raw_id, TRIM(entry_date) AS raw_date,
    NULLIF(TRIM(traffic_intensity), '') AS raw_intensity,
    NULLIF(TRIM(sensor_occupancy), '') AS raw_occupancy,
    NULLIF(TRIM(avg_speed), '') AS raw_speed,
    NULLIF(UPPER(TRIM(read_error)), '') AS raw_error,
    NULLIF(TRIM(is_interpolated), '') AS raw_interpolated
  FROM @raw_db@.traffic
  WHERE `year`='@year@' AND `month`='@month@' AND `day`='@day@'
    AND `hour` IN (@hours@)
),
traffic_typed AS (
  SELECT *,
    CASE WHEN raw_id RLIKE '^[0-9]+([.]0+)?$' THEN CAST(REGEXP_REPLACE(raw_id,'[.]0+$','') AS INT) END AS sensor_id,
    CASE WHEN raw_date RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:(00|15|30|45):00$'
      AND SUBSTR(raw_date, 1, 13) = CONCAT('@date@ ', partition_hour)
      AND CAST(CAST(raw_date AS TIMESTAMP) AS STRING) = raw_date
      THEN CAST(raw_date AS TIMESTAMP) END AS entry_date,
    CASE WHEN raw_intensity RLIKE '^[+-]?[0-9]+([.]0+)?$' THEN CAST(REGEXP_REPLACE(raw_intensity,'[.]0+$','') AS INT) END AS intensity,
    CASE WHEN raw_occupancy RLIKE '^[+-]?[0-9]+([.]0+)?$' THEN CAST(REGEXP_REPLACE(raw_occupancy,'[.]0+$','') AS INT) END AS occupancy,
    CASE WHEN raw_speed RLIKE '^[+-]?[0-9]+([.]0+)?$' THEN CAST(REGEXP_REPLACE(raw_speed,'[.]0+$','') AS INT) END AS speed
  FROM traffic_source
),
traffic_normalized AS (
  SELECT *,
    CASE WHEN intensity >= 0 THEN intensity END AS traffic_intensity,
    CASE WHEN occupancy BETWEEN 0 AND 100 THEN occupancy END AS sensor_occupancy,
    CASE WHEN speed >= 0 THEN speed END AS avg_speed,
    CASE WHEN raw_error IN ('N','E','S') THEN raw_error END AS read_error,
    CASE WHEN raw_interpolated RLIKE '^(0|[01]{3})$' THEN raw_interpolated END AS is_interpolated
  FROM traffic_typed
),
traffic_ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY partition_hour, sensor_id, entry_date
    ORDER BY CASE read_error WHEN 'N' THEN 0 WHEN 'E' THEN 2 WHEN 'S' THEN 3 ELSE 1 END,
      (CASE WHEN traffic_intensity IS NULL THEN 1 ELSE 0 END
       + CASE WHEN sensor_occupancy IS NULL THEN 1 ELSE 0 END
       + CASE WHEN avg_speed IS NULL THEN 1 ELSE 0 END),
      CASE WHEN is_interpolated IS NULL THEN 4
        ELSE LENGTH(REGEXP_REPLACE(is_interpolated,'0','')) END,
      is_interpolated, traffic_intensity, sensor_occupancy, avg_speed
  ) AS traffic_rank
  FROM traffic_normalized
),
enriched AS (
  SELECT @hint@ t.*, s.sensor_id IS NOT NULL AS sensor_matched,
    s.element_type, s.district, s.internal_code, s.name, s.utm_x, s.utm_y,
    s.longitude, s.latitude, s.lanes, s.max_speed, s.osm_name,
    t.sensor_id IS NOT NULL AND t.entry_date IS NOT NULL AS valid_key
  FROM traffic_ranked t
  LEFT OUTER JOIN (SELECT * FROM sensor_ranked WHERE sensor_rank=1) s
    ON t.sensor_id=s.sensor_id
)
FROM enriched
@inserts@
