"""Bounded M13 load on the restored disk only. No V1 producer on the original machine."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
from math import ceil
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
from urllib.request import urlopen


def stats(values):
    series = sorted(values)
    return {"n": len(series), **{f"p{p}": series[ceil(len(series)*p/100)-1] if series else None
                                for p in (50, 95, 99)}}


def resources():
    cpu = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
    mem = {k: int(n) for k, n, *_ in map(str.split, Path("/proc/meminfo").read_text().splitlines())}
    io = [s.split() for s in Path("/proc/diskstats").read_text().splitlines()
          if s.split()[2].startswith("sd") and s.split()[2][-1].isalpha()]
    return dict(t=time.time(), monotonic=time.monotonic(), idle=cpu[3], ticks=sum(cpu), ram_kib=mem["MemTotal:"]-mem["MemAvailable:"],
                read=sum(int(r[5])*512 for r in io), written=sum(int(r[9])*512 for r in io),
                free=shutil.disk_usage("/").free,
                logs=sum(f.stat().st_size for f in Path("/var/log/gomo").rglob("*") if f.is_file()))


def probe(port, query):
    with urlopen(f"http://127.0.0.1:{port}/api/status?{query}", timeout=5) as response:
        return json.load(response)


def measure(args):
    if os.getenv("WSL_DISTRO_NAME") != "GO-MO-P0":
        raise RuntimeError("Refusing load outside the recovery clone")
    from M00 import stack
    from M12 import admin
    from M13 import events, producer
    from M10 import batch
    from M10.inference import DEFAULT_CHECKPOINT, Predictor
    import torch
    torch.set_num_threads(1)
    unit = stack.services()["gomo-kafka"]
    sockets = subprocess.check_output(["ss", "-ltnp", "sport", "=", ":9092"], text=True)
    if not unit["pid"] or f'pid={unit["pid"]},' not in sockets:
        raise RuntimeError("Broker is not local to this clone")
    stack.configure_g01()
    report = stack.inspect()
    if not report["ready"]:
        raise RuntimeError(("Restored stack is not ready",report["issues"]))
    client = admin.connect()
    run = "p0_" + str(time.time_ns())
    evidence = args.root.parent / "e2e_20261215"
    ref = json.loads((evidence / "final.json").read_bytes())
    fid = ref["forecast_id"]
    query = f"stream={ref['stream']}&forecast_id={fid}"
    if probe(8767, query)["forecast"]["release"]["id"] != fid:
        raise ValueError("Historical lookup failed")
    result = dict(load=args.load, stream=run, samples=[], api_errors=0, batch=[], old_id=fid)
    done = threading.Event()
    def observe():
        while not done.is_set():
            row = resources()
            try:
                start = time.monotonic()
                api = probe(8767, query)
                row["api_ms"] = (time.monotonic()-start)*1000
                row["monitor_age_ms"] = time.time()*1000-api["monitor"]["at_ms"]
                if api["forecast"]["release"]["id"] != fid or api["monitor"]["stale"]:
                    result["api_errors"] += 1
            except Exception:
                result["api_errors"] += 1
            result["samples"].append(row)
            done.wait(.5)
    sampler = threading.Thread(target=observe, daemon=True)
    sampler.start()
    def compute():
        model = Predictor.load(DEFAULT_CHECKPOINT, "cpu")
        src = json.loads((evidence/"m10-3.json").read_bytes())["identity"]["sources"][-1]
        start = time.time()
        window = batch.prepare(src["marker"], batch.CATALOG, model.sensor_ids, model.history,
                               model.horizon, batch.WebReads("http://127.0.0.1:19870"))
        values = model.predict_at(window.values, window.origin)
        result["batch"].append(dict(start=start, end=time.time(), shape=list(values.shape)))
    task = threading.Thread(target=compute) if args.load == "batch" else None
    if task:
        task.start()
    ack_ms = []
    failed = []
    writer = producer.producer()
    began = time.monotonic()
    def send(item):
        start = time.monotonic()
        def ack(error, msg):
            if error:
                failed.append(str(error))
            else:
                ack_ms.append((time.monotonic()-start)*1000)
        data = dict(item, ingested_at=datetime.now(timezone.utc).isoformat(timespec="milliseconds"))
        writer.produce(producer.RAW, key=str(item["sensor_id"]).encode(), value=events.encode(data), on_delivery=ack)
        writer.poll(0)
    if args.load == "csv":
        src = args.root.parent / "e2e_20261208_20220102T03/traffic-2022-01-02T03.csv"
        with tempfile.TemporaryDirectory() as tmp:
            csv = Path(tmp) / "input.csv"
            csv.write_text(",".join(events.HEADER)+"\n"+src.read_text())
            for event in events.history(csv, run):
                send(event)
        stream = "history_" + run
    else:
        ids = json.loads((evidence/"ids.json").read_bytes())[:120]
        for event in events.simulation(ids, events.instant("2022-01-10T10:00"), 32, run):
            send(event)
        stream = "sim_" + run
    if writer.flush(35) or failed or len(ack_ms) != (17672 if args.load == "csv" else 3840):
        raise RuntimeError(("ACK mismatch", len(ack_ms), failed[:1]))
    result["ack_callback_ms"] = stats(ack_ms)
    result["send_seconds"] = time.monotonic()-began
    ends = admin.end_offsets(client, admin.TOPICS)
    progress = []
    for _ in range(180):
        lag = {g: sum(ends[r.topic, p]-(n or 0) for p, n in admin.offsets(client, r).items())
               for g, r in admin.GROUPS.items()}
        progress.append(dict(t=time.monotonic()-began, lag=lag))
        if len(progress) >= 6 and not any(any(x["lag"].values()) for x in progress[-4:]):
            break
        time.sleep(.6)
        ends = admin.end_offsets(client, admin.TOPICS)
    if task:
        task.join()
    done.set()
    sampler.join()
    result["progress"] = progress
    result["raw_drain_per_s"] = len(ack_ms)/next(
        x["t"] for x in progress if x["lag"]["G01"] == x["lag"]["G02"] == 0)
    result["windows"] = {}
    for g in ("G03", "G04", "G05"):
        with closing(sqlite3.connect("file:"+stack.DB[g]+"?mode=ro", uri=True)) as db:
            spans = db.execute("SELECT finished-sent,finished-started,finished FROM m17_span "
                               "WHERE branch=? AND stream=?", (g, stream)).fetchall()
            result["windows"][g] = dict(total=len(spans), open=sum(not s[2] for s in spans),
                since_ingest_ms=stats(s[0] for s in spans if s[0] is not None),
                since_start_ms=stats(s[1] for s in spans if s[1] is not None))
    samples = result["samples"]
    for k in ("api_ms", "monitor_age_ms", "ram_kib"):
        result[k] = stats(row[k] for row in samples if k in row)
    result["cpu_pct"] = stats(100*(1-(b["idle"]-a["idle"])/max(1,b["ticks"]-a["ticks"]))
                              for a,b in zip(samples, samples[1:]))
    result["growth_bytes"] = {k: samples[-1][k]-samples[0][k] for k in ("read","written","logs","free")}
    result["clock_drift_s"] = (samples[-1]["t"]-samples[0]["t"]-
                               (samples[-1]["monotonic"]-samples[0]["monotonic"]))
    result["ok"] = (abs(result["clock_drift_s"]) < 1 and not result["api_errors"] and not any(progress[-1]["lag"].values())
                    and (not task or bool(result["batch"])) and
                    (args.load=="csv" or result["windows"]["G03"]["since_ingest_ms"]["n"]==31))
    target = args.root / (run+"_"+args.load+".json")
    target.write_text(json.dumps(result, indent=2))
    print(target, result["ok"], result["windows"])
    return int(not result["ok"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("load", choices=["sim", "csv", "batch"])
    raise SystemExit(measure(parser.parse_args()))
