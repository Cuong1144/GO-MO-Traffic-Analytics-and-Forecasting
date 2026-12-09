"""Verify M06 results and the provenance of the input rows."""
from collections import Counter, defaultdict
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from math import isclose
from uuid import uuid4

from M05.clean import hive, verify_files
from M06.hive import shared as branch
from M06.shared import CLEAN_COLUMNS, SHARED_COLUMNS, TEZ_SMALL, external
from M09.common import digest, encoded, slot, wall
from M09.release import RESULT_COLUMNS

METRICS = ("traffic_intensity", "sensor_occupancy", "avg_speed")
ORIGINS = ("original", "source_interpolated", "model_recovered", "missing")
STEP = timedelta(minutes=15)
BASE = ("sensor_id,CAST(entry_date AS STRING),traffic_intensity,sensor_occupancy,avg_speed,"
        "read_error,is_interpolated,sensor_matched,sensor_snapshot_id,"
        "BASE64(ENCODE(name,'UTF-8')),district,longitude,latitude,max_speed")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def nullable(text):
    return None if text in ("", "NULL", None) else text


def amount(text):
    return None if nullable(text) is None else Decimal(text)


def rounded(value, scale):
    return None if value is None else value.quantize(Decimal(scale), rounding=ROUND_HALF_UP)


def total(values):
    present = [value for value in values if value is not None]
    return sum(present, Decimal(0)) if present else None


def indexed(rows, size, label):
    result = {tuple(row[:size]): tuple(row[size:]) for row in rows}
    require(len(result) == len(rows), f"Duplicate keys in {label}")
    return result


def read_observations(manifest, clean, recovery):
    prefix = "gomo_m08_check.audit_" + uuid4().hex
    tables = {f"c{hour}": (CLEAN_COLUMNS, item["location"], BASE) for hour, item in clean.items()}
    tables["input"] = (SHARED_COLUMNS, manifest["orc_location"],
                       BASE + ",selected_rate,selected_occupancy,selected_speed,rate_source,occupancy_source,"
                              "speed_source,row_source,rate_recovery_reason,occupancy_recovery_reason,clock_hour")
    if recovery:
        tables["recovered"] = (",".join(f"{name} {kind}" for name, kind in RESULT_COLUMNS),
                               recovery["orc_location"], "t.*")
    setup = "CREATE DATABASE IF NOT EXISTS gomo_m08_check;\n"
    setup += "".join(external(f"{prefix}_{name}", schema, loc) for name, (schema, loc, _) in tables.items())
    query = "".join(f"SELECT '{name}', {fields} FROM {prefix}_{name} t;\n"
                    for name, (_, _, fields) in tables.items())
    try:
        output = hive(TEZ_SMALL + setup + query)
    finally:
        hive("".join(f"DROP TABLE IF EXISTS {prefix}_{name};\n" for name in tables))
    result = {name: [] for name in tables}
    for line in output.splitlines():
        name, *fields = line.split("\t")
        result[name].append(fields)
    return result


def observations(raw, manifest, clean, recovery):
    day = date.fromisoformat(manifest["date_madrid"])
    hours = manifest["included_hours"].split(",")
    source, recovered = {}, {}
    for hour, item in clean.items():
        rows = raw[f"c{hour}"]
        require(len(rows) == item["rows"], f"Wrong Clean row count for {hour}")
        for sensor, stamp, *fields in rows:
            at = slot(stamp)
            key = sensor, wall(at)
            require(at.date() == day and at.strftime("%H") == hour and key not in source,
                    f"Invalid Clean key {key}")
            source[key] = fields
    if recovery:
        canonical = []
        start, end = (slot(recovery[field]) for field in ("target_start", "target_end"))
        for sensor, stamp, metric, value, state, reason, version, model, release in raw["recovered"]:
            at = slot(stamp)
            key = sensor, wall(at), metric
            number = amount(value)
            require(key not in recovered and start <= at < end and metric in METRICS[:2]
                    and number is not None and number.is_finite() and 0 <= number <= (100 if metric == METRICS[1] else 2147483647)
                    and version == clean[at.strftime("%H")]["clean_version"] and state == "recovered"
                    and model == recovery["model_version"] and release == recovery["recovery_id"],
                    f"Invalid recovered key, value or version at {key}")
            recovered[key] = number, reason
            canonical.append((int(sensor), wall(at), metric, f"{number:.6f}", state, reason, version, model, release))
        require(len(recovered) == recovery["rows"] and digest(encoded(sorted(canonical))) == recovery["rows_sha256"],
                "Recovered row checksum differs from the selected release")

    counts = Counter()
    result = {}
    for sensor, stamp, *row in raw["input"]:
        at = slot(stamp)
        key = sensor, wall(at)
        base, values, origins = row[:12], tuple(map(amount, row[12:15])), tuple(row[15:18])
        row_source, rate_reason, occ_reason, hour = row[18:]
        original = source.get(key)
        require(key not in result and at.date() == day and hour == at.strftime("%H") and hour in hours,
                f"Duplicate or out-of-scope shared key {key}")
        require(base[6] == manifest["sensor_snapshot_id"] and
                ((base == original and row_source == "clean") if original is not None else
                 (row_source == "expected_missing_row" and base[5].lower() == "false"
                  and all(nullable(value) is None for i, value in enumerate(base) if i not in (5, 6))
                  and any((*key, metric) in recovered for metric in METRICS[:2]))),
                f"Shared row differs from verified Clean at {key}")
        error, bits = map(nullable, base[3:5])
        for i, metric in enumerate(METRICS):
            raw_value = amount(base[i])
            approval = recovered.pop((*key, metric), None)
            reason = nullable((rate_reason, occ_reason, None)[i])
            interpolated = bits and len(bits) == 3 and bits[i] == "1"
            if approval:
                eligible = original is None or (base[5].lower() == "true" and
                            (raw_value is None or error != "N" or not bits or interpolated))
                require(eligible and (values[i], reason) == approval and origins[i] == ORIGINS[2],
                        f"Invalid model substitution at {key} {metric}")
            else:
                valid = raw_value is not None and raw_value >= 0 and (i != 1 or raw_value <= 100)
                value = raw_value if valid and error in (None, "N", "E") else None
                origin = "missing" if value is None else "source_interpolated" if interpolated else "original"
                require(values[i] == value and origins[i] == origin and reason is None,
                        f"Shared value or origin differs at {key} {metric}")
        counts[hour] += 1
        result[key] = values, origins, base
    require(not recovered and source.keys() <= result.keys(), "Shared input omitted Clean keys or approved recoveries")
    require({hour: counts[hour] for hour in hours} == manifest["rows_by_hour"], "Shared input hours or row counts differ")
    return result


def by_hour(data, hours):
    groups = {hour: [] for hour in hours}
    for (_, stamp), row in data.items():
        groups[stamp[11:13]].append(row)
    return groups


def coverage_expected(data, hours):
    groups = by_hour(data, hours)
    groups["DAY"] = list(data.values())
    expected = {}
    for hour, rows in groups.items():
        for index, metric in enumerate(METRICS):
            origins = Counter(row[1][index] for row in rows)
            rate = total(row[0][index] for row in rows) if index == 0 else None
            model = (sum((row[0][index] for row in rows if row[1][index] == "model_recovered"), Decimal(0))
                     if rate is not None else None)
            expected[hour, metric] = (len(rows), *(origins[key] for key in ORIGINS),
                                      rounded(Decimal(100*(len(rows)-origins["missing"]))/len(rows), ".0001") if rows else None,
                                      rate, model, rate/4 if rate is not None else None,
                                      model/4 if model is not None else None, rounded(100*model/rate, ".0001") if rate else None)
    return expected


def stats(rows):
    available = [(values[0], origins[0], base[3]) for values, origins, base in rows if values[0] is not None]
    return (len(rows), len(available), sum(origin == ORIGINS[1] for _, origin, _ in available),
            sum(origin != ORIGINS[2] and error == "E" for _, origin, error in available),
            sum(origin != ORIGINS[2] and error == "NULL" for _, origin, error in available),
            total(rate for rate, _, _ in available))


def assert_hive_paths(database, spec, locations):
    query = "".join(f"DESCRIBE FORMATTED {database}.{name}"
                    + (f" PARTITION ({spec})" if name != "measurement_coverage" else "") + ";\n"
                    for name in locations)
    values = [line.split("\t")[1].strip() for line in hive(query).splitlines()
              if line.strip().startswith("Location:")]
    require([value.removeprefix("hdfs://127.0.0.1:19000") for value in values] == list(locations.values()),
            "Hive catalog locations differ from the archived branch paths")


def verify_hive(data, work, manifest, version, inventory):
    params = branch.parameters(work, manifest)
    database, predicate = params["result_db"], params["day_filter"]
    locations = branch.locations(work, manifest)
    assert_hive_paths(database, params["day_spec"], locations)
    fields = {
        "daily_traffic": "CONCAT_WS(',',included_hours),hours_with_data,sensors_in_window,complete_panel_sensors,"
                         "clean_rows,usable_slots,interpolated_slots,low_quality_slots,unknown_quality_slots,"
                         "estimated_passages,panel_passages",
        "location_comparison": "sensor_id,sensor_matched,sensor_snapshot_id,BASE64(ENCODE(name,'UTF-8')),district,"
                               "longitude,latitude,expected_slots,clean_rows,usable_slots,interpolated_slots,"
                               "low_quality_slots,unknown_quality_slots,coverage_pct,estimated_passages,mean_rate_veh_per_hour",
        "top_locations": "location_rank,sensor_id,sensor_snapshot_id,BASE64(ENCODE(name,'UTF-8')),district,"
                         "expected_slots,estimated_passages,mean_rate_veh_per_hour",
    }
    rows = {name: [] for name in locations}
    query = "".join(f"SELECT '{name}', {fields.get(name, 't.*')} "
                    f"FROM {database}.{name} t"
                    + (f" WHERE {predicate}" if name != "measurement_coverage" else "") + ";\n"
                    for name in locations)
    # Core tables have partition columns at the end of SELECT t.*.
    for line in hive(TEZ_SMALL + query).splitlines():
        name, *row = line.split("\t")
        rows[name].append(row[:-3] if name in ("hourly_traffic", "peak_hours") else row)
    hours = manifest["included_hours"].split(",")
    sensors = defaultdict(list)
    for (sensor, stamp), row in data.items():
        sensors[sensor].append((stamp, row))
    panel = {sensor for sensor, samples in sensors.items()
             if Counter(stamp[11:13] for stamp, row in samples if row[0][0] is not None) == dict.fromkeys(hours, 4)}
    panel_groups = by_hour({key: row for key, row in data.items() if key[0] in panel}, hours)
    groups = by_hour(data, hours)
    expected_hour = {}
    for hour in hours:
        *counts, rate = stats(groups[hour])
        panel_rate = total(row[0][0] for row in panel_groups[hour])
        expected_hour[hour,] = (len(sensors), len(panel), *counts, passes(rate), passes(panel_rate))
    numeric = lambda result: {key: tuple(map(amount, row)) for key, row in result.items()}
    require(numeric(indexed(rows["hourly_traffic"], 1, "Hive hourly")) == expected_hour,
            "Hive hourly totals, quality or panel differ")
    daily = (sum(row[7] is not None for row in expected_hour.values()), len(sensors), len(panel),
             *(sum(row[i] for row in expected_hour.values()) for i in range(2, 7)),
             *(total(row[i] for row in expected_hour.values()) for i in (7, 8)))
    require(len(rows["daily_traffic"]) == 1 and rows["daily_traffic"][0][0] == manifest["included_hours"]
            and tuple(map(amount, rows["daily_traffic"][0][1:])) == daily, "Hive daily totals or scope differ")
    peak_values = sorted({row[8] for row in expected_hour.values() if row[8] is not None}, reverse=True)
    peak = {key: (peak_values.index(row[8])+1, len(panel), row[8]) for key, row in expected_hour.items()
            if row[8] is not None}
    require(numeric(indexed(rows["peak_hours"], 1, "Hive peak")) == peak, "Hive peak hours differ")
    verify_locations(rows, sensors, panel, len(hours)*4)
    coverage = coverage_expected(data, hours)
    expected = {(version, manifest["date_madrid"], manifest["included_hours"], hour, metric): values
                for (hour, metric), values in coverage.items()}
    actual = numeric(indexed(rows["measurement_coverage"], 5, "Hive coverage"))
    for key in sorted(actual.keys() | expected.keys()):
        require(actual.get(key) == expected.get(key),
                f"Hive coverage differs at {key[3:]}: expected {expected.get(key)}, got {actual.get(key)}")
    counts = {name: len(value) for name, value in rows.items()}
    for name, path in locations.items():
        verify_files(path, counts[name], sorted(file for file in inventory if file.startswith(path + "/")))
    return counts, rows["measurement_coverage"], coverage


def passes(rate):
    return rounded(rate/4 if rate is not None else None, ".01")


def verify_locations(rows, sensors, panel, slots):
    locations, ranked = {}, {}
    for sensor, samples in sensors.items():
        *counts, rate = stats([row for _, row in samples])
        matching = [(stamp, row[2]) for stamp, row in samples if row[2][5].lower() == "true"]
        base = max(matching)[1][6:11] if matching else [None]*5
        locations[sensor,] = (str(bool(matching)).lower(), *map(nullable, base[:2]), *map(amount, base[2:]),
                              slots, *counts, rounded(Decimal(100*counts[1])/slots, ".01"),
                              passes(rate), rounded(rate/counts[1] if counts[1] else None, ".0001"))
        if matching and sensor in panel:
            ranked[sensor] = rate
    actual = indexed(rows["location_comparison"], 1, "Hive locations")
    require({key: (row[0].lower(), *map(nullable, row[1:3]), *map(amount, row[3:]))
             for key, row in actual.items()} == locations, "Hive location keys, metadata or measures differ")
    ranks = {value: rank for rank, value in enumerate(sorted(set(ranked.values()), reverse=True)[:10], 1)}
    top = {(str(ranks[rate]), sensor): (*locations[sensor,][1:4], slots, *locations[sensor,][-2:])
           for sensor, rate in ranked.items() if rate in ranks}
    actual = indexed(rows["top_locations"], 2, "Hive top locations")
    require({key: (*map(nullable, row[:2]), *map(amount, row[2:])) for key, row in actual.items()} == top,
            "Hive top location keys or ranks differ")


def verify_pig(pig, data):
    groups, anomalies, signals = defaultdict(Counter), {}, defaultdict(dict)
    variation = indexed(pig["traffic_variation"], 2, "Pig variation")
    levels = indexed(pig["traffic_levels"], 2, "Pig traffic levels")
    require(variation.keys() == levels.keys() == data.keys(), "Pig detail keys differ from the selected input")
    for (sensor, stamp), (values, origins, base) in data.items():
        at, key = slot(stamp), (sensor, stamp)
        rate, occupancy, _ = values
        error, bits = map(nullable, base[3:5])
        speed, limit = amount(base[2]), amount(base[11])
        previous = data.get((sensor, wall(at-STEP))) if rate is not None else None
        baseline = previous[0][0] if previous else None
        delta = rate-baseline if baseline is not None else None
        previous_origin = previous[1][0] if baseline is not None else None
        line = variation[key]
        require(tuple(map(amount, line[:3])) == (rate, baseline, delta)
                and tuple(map(nullable, line[4:])) == (origins[0], previous_origin, error, bits)
                and (isclose(float(line[3]), 100*float(delta)/float(baseline))
                     if baseline else not line[3]), f"Wrong Pig variation at {key}")
        level = ("UNKNOWN" if occupancy is None else "LOW" if occupancy < 10 else
                 "MODERATE" if occupancy < 25 else "HIGH")
        eligible = (base[5].lower() == "true" and error == "N" and bits in ("0", "000", "100")
                    and origins[1:] == ("original", "original") and occupancy is not None
                    and speed is not None and speed > 0 and limit is not None and limit > 0)
        signal = eligible and occupancy >= 25 and 2*speed <= limit
        state = ("SIGNAL" if signal else "NO_SIGNAL") if eligible else "INSUFFICIENT_DATA"
        line = levels[key]
        require((amount(line[0]), line[1], amount(line[2]), amount(line[3]), *map(nullable, line[4:]))
                == (amount(base[1]) if occupancy is None else occupancy, level, speed, limit,
                    state, *origins[1:], error, bits), f"Wrong Pig level or congestion state at {key}")
        groups[sensor].update(rows=1, rate=rate is not None, occupancy=occupancy is not None,
                              eligible=eligible, signal=signal)
        if signal:
            signals[sensor][at] = (occupancy, speed)
        codes = []
        if amount(base[0]) is None:
            codes.append("MISSING_INTENSITY")
        if amount(base[1]) is None:
            codes.append("MISSING_OCCUPANCY")
        if error in ("S", "E"):
            codes.append("SOURCE_ERROR" if error == "S" else "LOW_QUALITY_SOURCE")
        if delta is not None and abs(delta) >= 1000 and 2*abs(delta) >= baseline:
            codes.append("SHARP_CHANGE")
        if codes:
            anomalies[key] = (rate, amount(base[1]), delta, error, bits, ",".join(codes))
    actual = indexed(pig["anomalies"], 2, "Pig anomalies")
    require({key: (*map(amount, row[:3]), *map(nullable, row[3:])) for key, row in actual.items()} == anomalies,
            "Pig anomaly keys or reasons differ")
    expected = {(sensor,): tuple(counts[name] for name in ("rows", "rate", "occupancy", "eligible", "signal"))
                for sensor, counts in groups.items()}
    require({key: tuple(map(int, row)) for key, row in indexed(pig["sensor_groups"], 1, "Pig groups").items()}
            == expected, "Pig sensor groups differ")
    episodes = {}
    for sensor, samples in signals.items():
        for start in sorted(samples):
            if start-STEP in samples or start+STEP not in samples:
                continue
            end, rows = start, []
            while end in samples:
                rows.append(samples[end])
                end += STEP
            episodes[sensor, wall(start), wall(end)] = rows
    actual = indexed(pig["congestion"], 3, "Pig congestion episodes")
    require(actual.keys() == episodes.keys(), "Pig congestion episode keys differ")
    for key, (count, minutes, occupancy, speed) in actual.items():
        rows = episodes[key]
        require(int(count) == len(rows) and int(minutes) == len(rows)*15
                and all(isclose(float(value), float(sum(row[i] for row in rows)/len(rows)))
                        for i, value in enumerate((occupancy, speed))), f"Wrong Pig congestion episode at {key}")
