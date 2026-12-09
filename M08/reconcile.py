"""Independent cross-branch checks against the Clean observations."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from decimal import Decimal

from M06.hive.analytics import amount, require

SLOT = timedelta(minutes=15)


def nullable(value):
    return "" if value == "NULL" else value


def check(clean, pig, hive, sensors, hours):
    observations = {}
    for sensor, stamp, *values in clean:
        key = sensor, datetime.fromisoformat(stamp)
        require(key not in observations, f"Duplicate Clean key: {key}")
        observations[key] = tuple(values)
    variation = {(row[0], datetime.fromisoformat(row[1])): row[2:] for row in pig["traffic_variation"]}
    levels = {(row[0], datetime.fromisoformat(row[1])): row[2:] for row in pig["traffic_levels"]}
    anomalies = {(row[0], datetime.fromisoformat(row[1])): row[2:] for row in pig["anomalies"]}
    require(variation.keys() == observations.keys(), "Pig keys differ from the Clean keys")

    by_sensor = defaultdict(Counter)
    hour_counts = Counter()
    hour_rates = Counter()
    actual_anomalies = set()
    for (sensor, at), (intensity, occ, speed, limit, error, interpolation, matched) in observations.items():
        key = sensor, at
        hour = at.strftime("%H")
        counts = by_sensor[sensor]
        counts["rows"] += 1
        counts["matched"] += matched.upper() == "TRUE"
        usable = intensity != "NULL" and error != "S"
        rate = intensity if usable else ""
        require(variation[key][0] == rate, f"Wrong Pig rate for {key}")
        hour_counts[hour] += 1
        if usable:
            counts["usable"] += 1
            counts["rate"] += int(rate)
            counts[hour] += 1
            hour_rates[hour] += int(rate)

        level = "UNKNOWN"
        if occ != "NULL" and error != "S":
            level = "LOW" if int(occ) < 10 else "MODERATE" if int(occ) < 25 else "HIGH"
        eligible = (matched.upper() == "TRUE" and error == "N"
                    and interpolation in ("0", "000", "100") and occ != "NULL"
                    and speed != "NULL" and limit != "NULL" and int(speed) > 0 and int(limit) > 0)
        state = ("SIGNAL" if int(occ) >= 25 and 2 * int(speed) <= int(limit) else "NO_SIGNAL"
                 ) if eligible else "INSUFFICIENT_DATA"
        require(levels[key] == [nullable(occ), level, nullable(speed), nullable(limit), state],
                f"Wrong Pig classification at {key}")

        reasons = []
        if intensity == "NULL":
            reasons.append("MISSING_INTENSITY")
        if occ == "NULL":
            reasons.append("MISSING_OCCUPANCY")
        if error in ("S", "E"):
            reasons.append("SOURCE_ERROR" if error == "S" else "LOW_QUALITY_SOURCE")
        previous = observations.get((sensor, at - SLOT))
        if usable and previous and previous[0] != "NULL" and previous[4] != "S":
            delta = abs(int(rate) - int(previous[0]))
            if delta >= 1000 and delta * 2 >= int(previous[0]):
                reasons.append("SHARP_CHANGE")
        if reasons:
            actual_anomalies.add(key)
            expected = [rate, nullable(occ), variation[key][2], nullable(error), nullable(interpolation)]
            require(anomalies.get(key) == [*expected, ",".join(reasons)], f"Wrong Pig anomaly at {key}")
    require(anomalies.keys() == actual_anomalies, "Unexpected Pig anomaly keys")

    require(hour_counts == Counter(hours), "Clean counts by hour differ from the M05 audit")
    require(len(sensors) == len(by_sensor), "Hive did not return one row per Clean sensor")
    actual = {}
    for sensor, rows, usable, passages, matched, expected_slots in sensors:
        require(sensor not in actual and int(expected_slots) == 4 * len(hours),
                f"Duplicate sensor or wrong Hive window: {sensor}")
        actual[sensor] = int(rows), int(usable), amount(passages), matched.upper() == "TRUE"
    expected = {
        sensor: (c["rows"], c["usable"], Decimal(c["rate"]) / 4 if c["usable"] else None, bool(c["matched"]))
        for sensor, c in by_sensor.items()
    }
    require(actual == expected, "Hive location metrics differ from the Clean observations")
    panels = {sensor for sensor, c in by_sensor.items() if all(c[hour] == 4 for hour in hours)}
    panel_rates = Counter()
    for (sensor, at), (intensity, *_) in observations.items():
        if sensor in panels:
            panel_rates[at.strftime("%H")] += int(intensity)
    for hour, sensors_in_window, panel, *_, passages, panel_passages in hive["HOURLY"]:
        require(int(sensors_in_window) == len(expected) and int(panel) == len(panels)
                and amount(panel_passages) == (Decimal(panel_rates[hour]) / 4 if panels else None)
                and amount(passages) == (Decimal(hour_rates[hour]) / 4 if hour in hour_rates else None),
                f"Hive hourly totals or common panel differ at {hour}")
    ranking = {sensor: values[2] for sensor, values in expected.items()
               if sensor in panels and values[3]}
    ranks = {value: rank for rank, value in enumerate(sorted(set(ranking.values()), reverse=True)[:10], 1)}
    require([(int(rank), sensor, amount(passages)) for rank, sensor, _, passages, _ in hive["TOP"]]
            == sorted(((ranks[value], sensor, value) for sensor, value in ranking.items() if value in ranks),
                      key=lambda row: (row[0], int(row[1]))), "Hive top locations differ from Clean ranking")
    print(f"PASS Clean key and value reconciliation: {len(observations)} samples, {len(expected)} sensors",
          flush=True)
