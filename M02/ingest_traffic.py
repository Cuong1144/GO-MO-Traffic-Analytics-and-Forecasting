"""Replay GO-MO Traffic through Flume and publish verified hours to HDFS."""
import argparse
from contextlib import ExitStack
from datetime import datetime
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from urllib.error import HTTPError

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parent / "M04"))
from raw_storage import BASE, hive, register, traffic_partition
from M00.webhdfs import LOCAL_ENDPOINT, request
from M07.ready import publish as mark_ready
from M03.sensor_metadata import dfs

HEADER = b"sensor_id,entry_date,traffic_intensity,sensor_occupancy,avg_speed,read_error,is_interpolated"
ROOT = f"{BASE}/traffic"
STAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}")
LAB = "/var/lib/gomo"


def webhdfs(path, op, **params):
    method = "GET" if op in ("OPEN", "LISTSTATUS") else "PUT"
    return request(LOCAL_ENDPOINT, path, op, user="gomo", method=method, **params)


def files(path):
    try:
        return webhdfs(path, "LISTSTATUS")["FileStatuses"]["FileStatus"]
    except HTTPError as error:
        if error.code != 404:
            raise
        return []


def read(path):
    return webhdfs(path, "OPEN")


def mkdir(path):
    if not webhdfs(path, "MKDIRS")["boolean"]:
        raise RuntimeError(f"Cannot create {path}")


def move(source, target):
    if not webhdfs(source, "RENAME", destination=target)["boolean"]:
        raise RuntimeError(f"Cannot rename {source} to {target}")


def hour(value):
    if not STAMP.fullmatch(value):
        raise argparse.ArgumentTypeError("Use YYYY-MM-DDTHH")
    datetime.strptime(value, "%Y-%m-%dT%H")
    return value


def partition(key):
    return traffic_partition(key.replace("T", " "))


def split_hours(source, start, end, work, extract):
    """Hold at most one file handle per selected hour and read source incrementally."""
    output = work / "prepared"
    output.mkdir()
    writers, counts = {}, {}
    first, last = start.encode(), end.encode()
    first_size, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    needed = int((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds() / 3600) + 64
    if needed > first_size:
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(needed, hard) if hard != -1 else needed, hard))
    with source.open("rb", buffering=8 * 1024**2) as stream, ExitStack() as opened:
        if not extract and next(stream).rstrip(b"\r\n") != HEADER:
            raise ValueError(f"Unexpected header in {source}")
        for idx, line in enumerate(stream, 1):
            pos = line.find(b",") + 1
            if not pos:
                raise ValueError(f"No sensor delimiter at line {idx}")
            key = line[pos:pos+13]
            key = key[:10] + b"T" + key[11:]
            if first <= key < last:
                if line.count(b",") != 6:
                    raise ValueError(f"Wrong field count at line {idx}")
                if key not in writers:
                    name = hour(key.decode())
                    writers[key] = opened.enter_context((output / f"{name}.csv").open("wb"))
                    counts[key] = 0
                writers[key].write(line.rstrip(b"\r\n") + b"\n")
                counts[key] += 1
            elif extract:
                raise ValueError(f"Extract contains a row outside the time window at line {idx}")
            if idx % 10_000_000 == 0:
                print(f"Scanned {idx:,} source rows", flush=True)
    if not counts:
        raise ValueError("No Traffic records in the time window")
    return [(key.decode(), output / f"{key.decode()}.csv", counts[key]) for key in sorted(counts)]


def check_owner(dest, names, key, source, receipt):
    # Called under m02.lock, including retries after Flume but before Hive.
    owner = f"{dest}/_G01_OWNER"
    if receipt is None:
        if "_G01_OWNER" in names:
            raise RuntimeError(f"Partition reserved for G01: {dest}")
        return
    if not re.fullmatch(r"/gomo/(?:[a-zA-Z0-9_.=-]+/)+_W2\.json", receipt) or ".." in receipt.split("/"):
        raise ValueError("Invalid G01 receipt path")
    content = read(receipt)
    info = json.loads(content)
    if (info["hour"] != key or not receipt.endswith(f"/stream={info['stream_id']}/{partition(key)}/_W2.json")
            or info["sha256"] != sha256(source.read_bytes()).hexdigest()):
        raise ValueError("G01 receipt differs from the submitted hour")
    if "_G01_OWNER" not in names:
        if any(not name.startswith((".", "_")) for name in names):
            raise RuntimeError(f"Existing partition belongs to another source: {dest}")
        mkdir(dest)
        dfs("-put", "-", owner, data=content)
    if read(owner) != content:
        raise RuntimeError(f"Different G01 owner or version: {dest}")


def plan(batches, receipt=None):
    if receipt and len(batches) != 1:
        raise ValueError("One G01 receipt must cover exactly one hour")
    pending, replay = [], 0
    for key, path, count in batches:
        dest = f"{ROOT}/{partition(key)}"
        names = {entry["pathSuffix"] for entry in files(dest)}
        check_owner(dest, names, key, path, receipt)
        final = "traffic-flume.csv"
        legacy = "m04-traffic-2022-pilot.csv"
        visible = {name for name in names if not name.startswith((".", "_"))}
        if visible == {final} and read(f"{dest}/{final}") == path.read_bytes():
            replay += 1
            continue
        if visible and (visible != {legacy} or read(f"{dest}/{legacy}").replace(b"\r\n", b"\n") != path.read_bytes()):
            raise RuntimeError(f"Partition already contains different data: {dest}")
        pending.append((key, path, count, dest, legacy in visible))
    return pending, replay


def replay_flume(pending, work, stage, delay, time_limit):
    spool = work / "spool"
    spool.mkdir()
    conf = work / "flume.properties"
    conf.write_text((HERE / "flume.properties").read_text().replace("@WORK@", str(work))
                    .replace("@STAGE@", stage))
    log_path = work / "agent.log"
    with log_path.open("wb") as log:
        agent = subprocess.Popen(["flume-ng", "agent", "--name", "gomo", "--conf", "/opt/gomo/flume/conf",
                                  "--conf-file", str(conf)], cwd=work, stdout=log,
                                 stderr=subprocess.STDOUT, start_new_session=True)
        try:
            base = time.time()
            for seq, (key, path, _, _, _) in enumerate(pending):
                if agent.poll() is not None:
                    raise RuntimeError(f"Flume exited. See {log_path}")
                stamp = base + seq / 100
                os.utime(path, (stamp, stamp))
                os.replace(path, spool / path.name)
                if delay:
                    time.sleep(delay)
            deadline = time.monotonic() + time_limit
            while time.monotonic() < deadline:
                count = sum(1 for _ in spool.glob("*.COMPLETED"))
                if agent.poll() is not None:
                    raise RuntimeError(f"Flume exited. See {log_path}")
                if count == len(pending):
                    break
                print(f"Spool acknowledged {count}/{len(pending)} batches", flush=True)
                time.sleep(3)
            else:
                raise TimeoutError(f"Flume spool not complete. See {log_path}")

            for key, path, _, dest, had_legacy in pending:
                landed = f"{stage}/{path.name}"
                deadline = time.monotonic() + 90
                while time.monotonic() < deadline:
                    output = files(landed)
                    finished = [f["pathSuffix"] for f in output if not f["pathSuffix"].endswith(".tmp")]
                    if finished and len(finished) == len(output):
                        break
                    time.sleep(2)
                else:
                    raise TimeoutError(f"No closed HDFS files in {landed}")
                expected = (spool / (path.name + ".COMPLETED")).read_bytes()
                if len(finished) != 1 or read(f"{landed}/{finished[0]}") != expected:
                    raise RuntimeError(f"Flume did not reproduce batch {key} byte-for-byte")
                mkdir(dest)
                legacy = f"{dest}/m04-traffic-2022-pilot.csv"
                backup = f"{dest}/._m04-original.csv"
                if had_legacy:
                    move(legacy, backup)
                try:
                    move(f"{landed}/{finished[0]}", f"{dest}/traffic-flume.csv")
                except Exception:
                    if had_legacy:
                        move(backup, legacy)
                    raise
                print(f"Published {key}", flush=True)
        finally:
            if agent.poll() is None:
                agent.terminate()
                try:
                    agent.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    agent.kill()
                    agent.wait()


def verify(batches):
    groups = {}
    expected = {}
    for key, path, count in batches:
        part = partition(key)
        dest = f"{ROOT}/{part}"
        size = next(entry["length"] for entry in files(dest) if entry["pathSuffix"] == "traffic-flume.csv")
        groups["traffic", part] = [size]
        expected[key] = count
    register(groups)
    hourly = {}
    for key in expected:
        hourly.setdefault(key[:10], []).append(key[-2:])
    for day, hours in sorted(hourly.items()):
        year, month, date = day.split("-")
        hour_list = ",".join(f"'{h}'" for h in hours)
        rows = hive(f"""SELECT \x60hour\x60, COUNT(*),
          SUM(IF(SUBSTR(entry_date,1,13)=CONCAT('{day} ',\x60hour\x60),0,1))
          FROM gomo_raw.traffic WHERE \x60year\x60='{year}' AND \x60month\x60='{month}'
          AND \x60day\x60='{date}' AND \x60hour\x60 IN ({hour_list}) GROUP BY \x60hour\x60;""")
        want = {f"{h}\t{expected[day+'T'+h]}\t0" for h in hours}
        if set(rows.splitlines()) != want:
            raise RuntimeError(f"Hive counts for {day} differ from source: {rows!r} vs {want}")
        print(f"Hive {day}: {sum(expected[day+'T'+h] for h in hours)} rows in {len(hours)} hours", flush=True)
    return sum(expected.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--g01-receipt", help="Immutable HDFS _W2.json for a G01 handoff")
    parser.add_argument("--start", required=True, type=hour)
    parser.add_argument("--end", required=True, type=hour)
    parser.add_argument("--delay", type=float, default=0.25)
    parser.add_argument("--timeout", type=int, default=1800)
    parser.add_argument("--extract", action="store_true", help="Input is already filtered and headerless")
    args = parser.parse_args()
    if args.start >= args.end or args.delay < 0 or args.timeout < 1:
        parser.error("end must be after start; delay must be nonnegative; timeout must be positive")
    with (Path(LAB) / "m02.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with TemporaryDirectory(prefix="m02-", dir=LAB) as tmp:
            work = Path(tmp)
            batches = split_hours(args.csv, args.start, args.end, work, args.extract)
            pending, reused = plan(batches, args.g01_receipt)
            print(f"Prepared {len(batches)} hour batches; {len(pending)} to Flume; {reused} already verified", flush=True)
            if pending:
                stage = f"{BASE}/.staging/{work.name}"
                mkdir(stage)
                try:
                    replay_flume(pending, work, stage, args.delay, args.timeout)
                finally:
                    log = work / "agent.log"
                    if log.exists():
                        (Path(LAB) / "m02-last-flume.log").write_bytes(log.read_bytes())
            total = verify(batches)
            for key, _, _ in batches:
                mark_ready(datetime.strptime(key, "%Y-%m-%dT%H"))
            print(f"PASS M02 hours={len(batches)} rows={total} flume_batches={len(pending)} reused={reused}", flush=True)


if __name__ == "__main__":
    main()
