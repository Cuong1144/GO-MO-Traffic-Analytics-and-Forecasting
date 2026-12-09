"""Create, register and verify GO-MO raw storage on the M00 cluster."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

HERE = Path(__file__).resolve().parent
BASE = "/gomo/raw"
SNAPSHOT = "go_mo_source_m04"
PILOT = ("2022-01-01 00", "2022-01-01 01")
KEYS = ("year", "month", "day", "hour")
TRAFFIC_PATH = re.compile(r"year=(\d{4})/month=(\d{2})/day=(\d{2})/hour=(\d{2})")
SENSORS_PATH = re.compile(r"snapshot_id=([a-zA-Z0-9_-]+)")
TARGET_SIZE = 128 * 1024**2


def hdfs(*args, capture=False):
    return subprocess.run(["hdfs", "dfs", *map(str, args)], check=True, capture_output=capture)


def hive(sql):
    return subprocess.check_output(
        ["beeline", "-u", "jdbc:hive2://127.0.0.1:10000/default", "-n", "gomo",
         "--silent=true", "--showHeader=false", "--outputformat=tsv2", "-e", sql],
        text=True, encoding="utf-8", stdin=subprocess.DEVNULL, start_new_session=True,
    ).strip()


def init():
    hdfs("-mkdir", "-p", f"{BASE}/traffic", f"{BASE}/sensors", f"{BASE}/.staging",
         "/gomo/clean", "/gomo/results")
    hive((HERE / "schema.hql").read_text(encoding="utf-8"))


def traffic_partition(stamp):
    return "/".join(f"{key}={val}" for key, val in zip(KEYS, re.split("[- ]", stamp)))


def scan_files():
    groups = defaultdict(list)
    for line in hdfs("-ls", "-R", f"{BASE}/traffic", f"{BASE}/sensors", capture=True).stdout.decode().splitlines():
        cols = line.split(maxsplit=7)
        if len(cols) != 8 or not cols[0].startswith("-"):
            continue
        location = Path(cols[7]).as_posix()
        dataset, *parts, filename = location.removeprefix(BASE + "/").split("/")
        if any(p.startswith((".", "_")) for p in [*parts, filename]):
            continue
        stem = "/".join(parts)
        match = (TRAFFIC_PATH if dataset == "traffic" else SENSORS_PATH).fullmatch(stem)
        if not match or filename.endswith((".tmp", ".part", "._COPYING_")):
            raise ValueError(f"Unexpected file in raw area: {location}")
        if dataset == "traffic":
            datetime.strptime("-".join(match.groups()), "%Y-%m-%d-%H")
        groups[dataset, stem].append(int(cols[4]))
    return groups


def register(groups):
    statements = []
    for (dataset, partition), sizes in sorted(groups.items()):
        if not any(sizes):
            continue
        match = (TRAFFIC_PATH if dataset == "traffic" else SENSORS_PATH).fullmatch(partition)
        keys = KEYS if dataset == "traffic" else ("snapshot_id",)
        spec = ", ".join(f"\x60{k}\x60='{v}'" for k, v in zip(keys, match.groups()))
        statements.append(f"ALTER TABLE gomo_raw.{dataset} ADD IF NOT EXISTS "
                          f"PARTITION ({spec}) LOCATION '{BASE}/{dataset}/{partition}';")
    # Keep each Beeline command within the Linux argument size limit.
    for offset in range(0, len(statements), 100):
        hive("\n".join(statements[offset:offset + 100]))


def inventory(groups):
    print("dataset\tpartition\tfiles\tbytes\tmax_bytes\tbelow_128MiB")
    for (dataset, part), sizes in sorted(groups.items()):
        print(dataset, part, len(sizes), sum(sizes), max(sizes),
              sum(size < TARGET_SIZE for size in sizes), sep="\t")


def put(source, directory):
    final = f"{directory}/{source.name}"
    hdfs("-mkdir", "-p", directory)
    if subprocess.run(["hdfs", "dfs", "-test", "-e", final], check=False).returncode == 0:
        if hdfs("-cat", final, capture=True).stdout != source.read_bytes():
            raise ValueError(f"Existing file has different content: {final}")
        return
    staged = f"{BASE}/.staging/{uuid4().hex}"
    hdfs("-put", source, staged)
    hdfs("-mv", staged, final)


def stage_pilot(data, traffic_extract=None):
    stats = {stamp: Counter() for stamp in PILOT}
    chunks = {stamp: bytearray() for stamp in PILOT}
    pattern = re.compile(rb"^[^,]+,(2022-01-01 0[01]):")
    traffic_file = traffic_extract or data / "traffic_data_2022.csv"
    with traffic_file.open("rb", buffering=8 * 1024**2) as source:
        if traffic_extract is None:
            next(source)
        for line in source:
            match = pattern.match(line) if b",2022-01-01 0" in line else None
            if match:
                stamp = match[1].decode()
                chunks[stamp].extend(line)
                flag = line.rstrip(b"\r\n").rsplit(b",", 1)[1].decode()
                stats[stamp][flag] += 1
            elif traffic_extract is not None:
                raise ValueError("Traffic extract contains a record outside the pilot hours")

    with TemporaryDirectory(prefix="gomo-m04-") as temp:
        root = Path(temp)
        for stamp in PILOT:
            if not chunks[stamp]:
                raise ValueError(f"No pilot data in {stamp}")
            path = root / "m04-traffic-2022-pilot.csv"
            path.write_bytes(chunks[stamp])
            put(path, f"{BASE}/traffic/{traffic_partition(stamp)}")
        path = root / "m04-sensors-source.csv"
        with (data / "traffic_sensors.csv").open("rb") as source:
            next(source)
            path.write_bytes(source.read())
        with path.open(encoding="utf-8", newline="") as source:
            rows = list(csv.reader(source, strict=True))
        if any(len(row) != 12 or any("\n" in value or "\r" in value or "\\" in value
                                    for value in row) for row in rows):
            raise ValueError("Pilot sensors violate the one-record-per-line CSV contract")
        put(path, f"{BASE}/sensors/snapshot_id={SNAPSHOT}")
    return stats, len(rows), sum("," in row[4] for row in rows)


def verify(stats, sensor_count, quoted_names):
    traffic = ("FROM gomo_raw.traffic WHERE \x60year\x60='2022' AND \x60month\x60='01' "
               "AND \x60day\x60='01' AND \x60hour\x60 IN ('00','01')")
    sensors = f"gomo_raw.sensors WHERE snapshot_id='{SNAPSHOT}'"
    hql = f"""
SELECT 'traffic', \x60hour\x60, COUNT(*), SUM(CASE WHEN SUBSTR(entry_date,1,13)
  = CONCAT('2022-01-01 ', \x60hour\x60) THEN 0 ELSE 1 END),
  SUM(CASE WHEN is_interpolated='010' THEN 1 ELSE 0 END)
{traffic} GROUP BY \x60hour\x60 ORDER BY \x60hour\x60;
SELECT 'sensors', COUNT(*), COUNT(DISTINCT id),
  SUM(CASE WHEN INSTR(name, ',')>0 THEN 1 ELSE 0 END) FROM {sensors};
SELECT 'join', COUNT(*), COUNT(s.id)
FROM (SELECT sensor_id {traffic}) t
LEFT JOIN (SELECT id FROM {sensors}) s ON t.sensor_id=s.id;
"""
    result = hive(hql)
    expected = {("traffic", stamp[-2:], str(sum(stats[stamp].values())), "0", str(stats[stamp]["010"]))
                for stamp in PILOT}
    total = str(sum(sum(counts.values()) for counts in stats.values()))
    expected.update({("sensors", str(sensor_count), str(sensor_count), str(quoted_names)),
                     ("join", total, total)})
    if {tuple(line.split("\t")) for line in result.splitlines()} != expected:
        raise RuntimeError(f"Hive counts differ from CSV:\n{result}\nExpected: {sorted(expected)}")
    print(result, flush=True)
    print("PASS M04 raw storage and Hive queries", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("init", "register", "inventory", "pilot"))
    parser.add_argument("--data", type=Path, default=HERE.parent / "data")
    parser.add_argument("--traffic-extract", type=Path, help="optional headerless extract of both pilot hours")
    args = parser.parse_args()
    if args.command == "init":
        init()
    elif args.command == "pilot":
        init()
        verify_data = stage_pilot(args.data, args.traffic_extract)
        groups = scan_files()
        register(groups)
        inventory(groups)
        verify(*verify_data)
    elif args.command == "register":
        register(scan_files())
    else:
        inventory(scan_files())


if __name__ == "__main__":
    main()
