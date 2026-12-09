"""Run and verify GO-MO Pig Analytics for one published Clean day."""
import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
import fcntl
from math import isclose
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from M05.clean import command, hive

HERE = Path(__file__).resolve().parent
TABLES = ("sensor_groups", "traffic_variation", "anomalies", "traffic_levels", "congestion")
SLOT = timedelta(minutes=15)


def hdfs(*args):
    return command("hdfs", "dfs", *args)


def exists(path):
    return subprocess.run(["hdfs", "dfs", "-test", "-e", path], check=False).returncode == 0


def read_tsv(path):
    parts = [line.split(maxsplit=7)[-1] for line in hdfs("-ls", path).splitlines()
             if line.startswith("-") and Path(line.split(maxsplit=7)[-1]).name.startswith("part-")]
    return [row.split("\t") for row in hdfs("-cat", *parts).splitlines()] if parts else []


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def verify(day, audit, output):
    tables = {name: read_tsv(f"{output}/{name}") for name in TABLES}
    groups = {row[0]: tuple(map(int, row[1:])) for row in tables["sensor_groups"]}
    hours = {hour: 0 for hour in audit}
    per_sensor = defaultdict(Counter)
    events = defaultdict(dict)
    levels, states = Counter(), Counter()
    variation = {}
    for sensor, stamp, rate, previous, delta, change in tables["traffic_variation"]:
        at = datetime.fromisoformat(stamp)
        require(at.date() == day and at.strftime("%H") in audit and at.minute % 15 == 0 and at.second == 0,
                f"Out-of-window sample: {stamp}")
        hours[at.strftime("%H")] += 1
        key = sensor, at
        require(key not in variation, f"Duplicate sample: {key}")
        variation[key] = (rate, previous, delta, change)
        per_sensor[sensor]["rows"] += 1
        per_sensor[sensor]["rate"] += bool(rate)
    for (sensor, at), (rate, previous, delta, change) in variation.items():
        last_rate = variation.get((sensor, at - SLOT), ("",))[0] if rate else ""
        require(previous == last_rate and (bool(delta) == bool(previous)), f"Incorrect baseline: {sensor} {at}")
        if previous:
            require(int(delta) == int(rate) - int(previous), f"Incorrect change: {sensor} {at}")
        if previous and int(previous):
            require(bool(change) and isclose(float(change), 100.0 * int(delta) / int(previous)),
                    f"Incorrect percentage: {sensor} {at}")
        else:
            require(not change, f"Unexpected percentage: {sensor} {at}")

    coverage_keys = set()
    for sensor, stamp, occupancy, level, speed, limit, state in tables["traffic_levels"]:
        at = datetime.fromisoformat(stamp)
        key = sensor, at
        require(key in variation and key not in coverage_keys, f"Invalid traffic level key: {key}")
        require(level in ("LOW", "MODERATE", "HIGH", "UNKNOWN") and
                state in ("SIGNAL", "NO_SIGNAL", "INSUFFICIENT_DATA"), f"Unknown classification: {key}")
        coverage_keys.add(key)
        levels[level] += 1
        states[state] += 1
        per_sensor[sensor]["occupancy"] += level != "UNKNOWN"
        per_sensor[sensor]["eligible"] += state != "INSUFFICIENT_DATA"
        if state == "SIGNAL":
            require(level == "HIGH" and 0 < 2 * int(speed) <= int(limit), f"Inconsistent signal: {key}")
            per_sensor[sensor]["signals"] += 1
            events[sensor][at] = int(occupancy), int(speed)
    require(coverage_keys == set(variation) and hours == audit, "Pig rows do not match the Clean partitions")
    require(groups == {sensor: tuple(counts[name] for name in ("rows", "rate", "occupancy", "eligible", "signals"))
                       for sensor, counts in per_sensor.items()} and len(groups) == len(tables["sensor_groups"]),
            "Sensor groups do not match the analysis records")
    anomalies = {(row[0], datetime.fromisoformat(row[1])) for row in tables["anomalies"]}
    require(anomalies <= set(variation) and len(anomalies) == len(tables["anomalies"])
            and all(row[-1] for row in tables["anomalies"]), "Invalid anomaly keys or reasons")

    episodes = {}
    for sensor, slots in events.items():
        for start in sorted(slots):
            if start - SLOT in slots or start + SLOT not in slots:
                continue
            end = start
            span = []
            while end in slots:
                span.append(slots[end])
                end += SLOT
            episodes[sensor, start, end] = span
    require(len(episodes) == len(tables["congestion"]), "Episode count differs from consecutive signals")
    for sensor, start, end, slots, minutes, occupancy, speed in tables["congestion"]:
        key = sensor, datetime.fromisoformat(start), datetime.fromisoformat(end)
        span = episodes.pop(key)
        require(int(slots) == len(span) and int(minutes) == len(span) * 15
                and isclose(float(occupancy), sum(v[0] for v in span) / len(span))
                and isclose(float(speed), sum(v[1] for v in span) / len(span)), f"Invalid episode: {key}")

    for name in TABLES:
        print("OUTPUT", name, len(tables[name]), sep="\t", flush=True)
    for hour, count in sorted(hours.items()):
        print("INPUT_HOUR", hour, count, sep="\t", flush=True)
    for label, counts in (("LEVEL", levels), ("CONGESTION_STATE", states)):
        for key, value in sorted(counts.items()):
            print(label, key, value, sep="\t", flush=True)
    return tables


def build_udf(directory):
    pig = os.environ["PIG_HOME"]
    hadoop = os.environ["HADOOP_HOME"]
    classpath = ":".join([*map(str, Path(pig).glob("pig-*-core-h3.jar")),
                          f"{pig}/lib/*", f"{pig}/lib/h3/*", f"{hadoop}/share/hadoop/common/*",
                          f"{hadoop}/share/hadoop/mapreduce/*"])
    command("javac", "-encoding", "UTF-8", "-cp", classpath, "-d", directory,
            *map(str, sorted((HERE / "src/gomo/pig").glob("*.java"))))
    jar = f"{directory}/m06-pig.jar"
    command("jar", "cf", jar, "-C", directory, "gomo")
    return jar


def run(day, run_id, *, clean_db="gomo_clean", clean_root="/gomo/clean", result_root="/gomo/results/pig"):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", run_id):
        raise ValueError("Invalid run ID")
    year, month, dom = day.isoformat().split("-")
    day_path = f"year={year}/month={month}/day={dom}"
    spec = f"`year`='{year}', `month`='{month}', `day`='{dom}'"
    predicate = spec.replace(", ", " AND ")
    parent = f"{result_root}/{day_path}"
    output = f"{parent}/run_id={run_id}"
    lock_name = f"/var/lib/gomo/.m06-pig-{day}-{run_id}.lock"
    with open(lock_name, "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if exists(output):
            raise ValueError(f"Run already published: {output}")
        audit = {}
        rows = hive(f"""
SHOW PARTITIONS {clean_db}.traffic_enriched PARTITION ({spec});
SELECT `hour`, COUNT(*), SUM(clean_rows)
FROM {clean_db}.traffic_quality WHERE {predicate} GROUP BY `hour`;
""").splitlines()
        partitions = []
        for row in rows:
            if row.startswith(day_path + "/hour="):
                partitions.append(row.rsplit("=", 1)[1])
            else:
                hour, count, clean = row.split("\t")
                require(count == "1", f"Expected one M05 audit row for {day} {hour}")
                audit[hour] = int(clean)
        hours = sorted(audit)
        require(hours and hours == sorted(partitions) and
                all(re.fullmatch(r"(0[0-9]|1[0-9]|2[0-3])", hour) for hour in hours),
                f"M05 has no paired Clean and audit partitions for {day}: {rows}")
        hour_glob = hours[0] if len(hours) == 1 else "{" + ",".join(hours) + "}"
        input_path = f"{clean_root}/traffic_enriched/{day_path}/hour={hour_glob}"
        staging = f"{parent}/.staging-{uuid4().hex}"
        hdfs("-mkdir", "-p", parent)
        print("RUN", day, run_id, "Tez", input_path, sep="\t", flush=True)
        with TemporaryDirectory(prefix="gomo-m06-pig-") as tmp:
            subprocess.run(
                ["pig", "-x", "tez", "-logfile", f"{tmp}/pig.log",
                 "-param", f"udf_jar={build_udf(tmp)}", "-param", f"input={input_path}",
                 "-param", f"output={staging}", str(HERE / "analytics.pig")],
                check=True, stdout=subprocess.DEVNULL,
            )
        tables = verify(day, audit, staging)
        hdfs("-mv", staging, output)
        print("PASS M06.B", output, sep="\t", flush=True)
        return tables


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--run-id", default=uuid4().hex[:12])
    args = parser.parse_args()
    run(args.date, args.run_id)
