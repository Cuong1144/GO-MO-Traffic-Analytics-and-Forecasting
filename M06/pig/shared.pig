REGISTER '$udf_jar';
DEFINE AnalyzeSensor gomo.pig.AnalyzeSensor();
DEFINE ManifestHours gomo.pig.ManifestHours();

manifest = LOAD '$manifest' USING TextLoader() AS (line:chararray);
scope = FOREACH manifest GENERATE FLATTEN(ManifestHours(line, '$manifest_version')) AS
  (clock_hour:chararray, date_madrid:chararray, manifest_version:chararray);
common = LOAD '$input' USING gomo.pig.AnalyticsOrcStorage() AS (
  sensor_id:int, entry_date:datetime, traffic_intensity:int, sensor_occupancy:int, avg_speed:int,
  read_error:chararray, is_interpolated:chararray, sensor_matched:boolean, sensor_snapshot_id:chararray,
  element_type:chararray, district:int, internal_code:chararray, name:chararray, utm_x:double, utm_y:double,
  longitude:double, latitude:double, lanes:int, max_speed:int, osm_name:chararray,
  selected_rate:bigdecimal, selected_occupancy:bigdecimal, selected_speed:int, rate_source:chararray,
  occupancy_source:chararray, speed_source:chararray, row_source:chararray, rate_recovery_reason:chararray,
  occupancy_recovery_reason:chararray, clock_hour:chararray);
observations = FOREACH common GENERATE sensor_id, ToMilliSeconds(entry_date) AS clock_ms,
  traffic_intensity, sensor_occupancy, avg_speed, max_speed, read_error, is_interpolated, sensor_matched,
  selected_rate, selected_occupancy, rate_source, occupancy_source, speed_source;

per_sensor = GROUP observations BY sensor_id;
analysis = FOREACH per_sensor {
  ordered = ORDER observations BY clock_ms;
  GENERATE group AS sensor_id, COUNT_STAR(ordered) AS clean_rows,
    AnalyzeSensor(ordered) AS result:tuple(
      samples:bag{t:tuple(stamp:chararray, rate:bigdecimal, previous_rate:bigdecimal, delta:bigdecimal,
        delta_pct:double, occupancy:bigdecimal, speed:int, speed_limit:int, source_flag:chararray,
        interpolation:chararray, traffic_level:chararray, congestion_state:chararray, anomaly_codes:chararray,
        rate_source:chararray, previous_rate_source:chararray, occupancy_source:chararray,
        speed_source:chararray, raw_occupancy:int)},
      episodes:bag{t:tuple(start_at:chararray,end_exclusive:chararray,slots:int,duration_minutes:int,
        mean_occupancy:double,mean_speed:double)}, usable_rate_slots:int,usable_occupancy_slots:int,
      congestion_eligible_slots:int,congestion_signal_slots:int);
};

sensor_groups = FOREACH analysis GENERATE sensor_id, clean_rows, result.usable_rate_slots,
  result.usable_occupancy_slots, result.congestion_eligible_slots, result.congestion_signal_slots;
samples = FOREACH analysis GENERATE sensor_id, FLATTEN(result.samples) AS
  (stamp, rate, previous_rate, delta, delta_pct, occupancy, speed, speed_limit, source_flag, interpolation,
    traffic_level, congestion_state, anomaly_codes, rate_source, previous_rate_source, occupancy_source,
    speed_source, raw_occupancy);
traffic_variation = FOREACH samples GENERATE sensor_id, stamp, rate, previous_rate, delta, delta_pct,
  rate_source, previous_rate_source, source_flag, interpolation;
flagged = FILTER samples BY anomaly_codes IS NOT NULL;
anomalies = FOREACH flagged GENERATE sensor_id, stamp, rate, raw_occupancy, delta,
  source_flag, interpolation, anomaly_codes;
traffic_levels = FOREACH samples GENERATE sensor_id, stamp,
  (occupancy IS NULL ? (bigdecimal)raw_occupancy : occupancy), traffic_level,
  speed, speed_limit, congestion_state, occupancy_source, speed_source, source_flag, interpolation;
congestion = FOREACH analysis GENERATE sensor_id, FLATTEN(result.episodes);

rate_input = FOREACH common GENERATE clock_hour, selected_rate,
  (rate_source == 'original' ? 1L : 0L) AS original_slot,
  (rate_source == 'source_interpolated' ? 1L : 0L) AS interpolated_slot,
  (rate_source == 'model_recovered' ? 1L : 0L) AS model_slot,
  (rate_source == 'missing' ? 1L : 0L) AS missing_slot,
  (rate_source == 'model_recovered' ? selected_rate : (bigdecimal)0) AS model_rate;
per_hour = COGROUP scope BY clock_hour, rate_input BY clock_hour;
scoped = FILTER per_hour BY COUNT_STAR(scope) == 1;
hourly = FOREACH scoped GENERATE FLATTEN(scope), COUNT_STAR(rate_input),
  (COUNT_STAR(rate_input) == 0 ? 0L : SUM(rate_input.original_slot)),
  (COUNT_STAR(rate_input) == 0 ? 0L : SUM(rate_input.interpolated_slot)),
  (COUNT_STAR(rate_input) == 0 ? 0L : SUM(rate_input.model_slot)),
  (COUNT_STAR(rate_input) == 0 ? 0L : SUM(rate_input.missing_slot)),
  SUM(rate_input.selected_rate),
  (COUNT(rate_input.selected_rate) == 0 ? (bigdecimal)null : SUM(rate_input.model_rate));

STORE sensor_groups INTO '$output/sensor_groups' USING PigStorage('\t');
STORE traffic_variation INTO '$output/traffic_variation' USING PigStorage('\t');
STORE anomalies INTO '$output/anomalies' USING PigStorage('\t');
STORE traffic_levels INTO '$output/traffic_levels' USING PigStorage('\t');
STORE congestion INTO '$output/congestion' USING PigStorage('\t');
STORE hourly INTO '$output/hourly_traffic' USING PigStorage('\t');
