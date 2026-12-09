REGISTER '$udf_jar';
DEFINE AnalyzeSensor gomo.pig.AnalyzeSensor();

clean = LOAD '$input' USING OrcStorage();
observations = FOREACH clean GENERATE sensor_id,
  ToMilliSeconds(entry_date) AS clock_ms,
  traffic_intensity, sensor_occupancy, avg_speed, max_speed,
  read_error, is_interpolated, sensor_matched;

per_sensor = GROUP observations BY sensor_id;
analysis = FOREACH per_sensor {
  ordered = ORDER observations BY clock_ms;
  GENERATE group AS sensor_id, COUNT_STAR(ordered) AS clean_rows,
    AnalyzeSensor(ordered) AS result:tuple(
      samples:bag{t:tuple(stamp:chararray, rate:int, previous_rate:int, delta:long,
        delta_pct:double, occupancy:int, speed:int, speed_limit:int, source_flag:chararray,
        interpolation:chararray, traffic_level:chararray, congestion_state:chararray,
        anomaly_codes:chararray)},
      episodes:bag{t:tuple(start_at:chararray, end_exclusive:chararray,
        slots:int, duration_minutes:int, mean_occupancy:double, mean_speed:double)},
      usable_rate_slots:int, usable_occupancy_slots:int, congestion_eligible_slots:int,
      congestion_signal_slots:int);
};

sensor_groups = FOREACH analysis GENERATE sensor_id, clean_rows, result.usable_rate_slots,
  result.usable_occupancy_slots, result.congestion_eligible_slots, result.congestion_signal_slots;
samples = FOREACH analysis GENERATE sensor_id, FLATTEN(result.samples) AS
  (stamp, rate, previous_rate, delta, delta_pct, occupancy, speed, speed_limit, source_flag,
   interpolation, traffic_level, congestion_state, anomaly_codes);
traffic_variation = FOREACH samples GENERATE sensor_id, stamp, rate, previous_rate, delta, delta_pct;
flagged = FILTER samples BY anomaly_codes IS NOT NULL;
anomalies = FOREACH flagged GENERATE sensor_id, stamp, rate, occupancy, delta,
  source_flag, interpolation, anomaly_codes;
traffic_levels = FOREACH samples GENERATE sensor_id, stamp, occupancy, traffic_level,
  speed, speed_limit, congestion_state;
congestion = FOREACH analysis GENERATE sensor_id, FLATTEN(result.episodes);

STORE sensor_groups INTO '$output/sensor_groups' USING PigStorage('\t');
STORE traffic_variation INTO '$output/traffic_variation' USING PigStorage('\t');
STORE anomalies INTO '$output/anomalies' USING PigStorage('\t');
STORE traffic_levels INTO '$output/traffic_levels' USING PigStorage('\t');
STORE congestion INTO '$output/congestion' USING PigStorage('\t');
