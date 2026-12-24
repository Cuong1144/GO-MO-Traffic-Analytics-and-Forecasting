"""Check local LAB receipts without contacting any running pipeline."""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path

BASE = Path("tests/runtime/lab")


def require(ok, why):
    if not ok:
        raise ValueError(why)


def lines(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8-sig").splitlines()
            if line.startswith("{")]


def simulation(path, *, verify_recovery=False):
    def receipt(name):
        doc = json.loads((path / (name + ".json")).read_bytes())
        require(doc["run"] == path.name and doc["status"] == "PASS", name)
        return doc

    report = receipt("01-m13")["report"]
    raw = receipt("03-g01")
    n = report["acknowledged"]
    require(report["stream_id"].startswith("sim_") and n == raw["keys"] == 4439 * 180
            and raw["minutes"] == 180, "minute coverage")
    batch = receipt("08-batch")
    comparison = batch["comparisons"]
    require(len({x["hour"] for x in comparison}) == len(comparison) == 3 and
            all(x["delta"] == 0 and x["state"] == "match" for x in comparison), "M08")
    jobs = receipt("schedule")["jobs"]
    require(len(jobs) == 4 and all(x["state"] == "done" and x["attempts"] == 1
                                   and batch["markers"][x["period"]] == x["sha"] for x in jobs), "M07")
    api = receipt("10-api")
    reader = json.loads((path / "lab-reader.json").read_bytes())
    sinks = receipt("05-sinks")
    require(reader["run"] == path.name and reader["forecast"] == api["fid"] == sinks["fid"]
            and reader["points"] == sinks["grid"] == 53268, "M11")
    audit = receipt("12-verify")
    require(audit["offsets"] == [report["next_offsets"][str(i)] for i in range(3)], "offsets")
    samples = lines(path / "m17.jsonl")
    metrics = receipt("sealed")["metrics"]
    require(len(samples) == metrics["samples"] and len(samples) > 1, "M17 sample count")
    keys = {(f"G{i:02}", p) for i in range(1, 9) for p in range(3)}
    if verify_recovery:
        from lambda2.p8.e2e.acceptance import monitor_check
        cuts = dict(raw=receipt("02-raw")["offsets"], clean=receipt("g02")["offsets"],
                    w2=sinks["w2_offsets"], forecast=sinks["forecast_offsets"])
        proof = monitor_check(samples, report["stream_id"], cuts, receipt("ages")["recovered"])
        require(proof == metrics, "M17 proof differs from sealed metrics")
    for i, row in enumerate(samples):
        parts = row["partitions"]
        require(row["seq"] == i and row["stream"] == report["stream_id"] and not
                ((row["alerts"] and not verify_recovery) or row["unavailable"] or row["faults"]), "M17 gap or alert")
        require(len(parts) == 24 and {(p["branch"], p["partition"]) for p in parts} == keys
                and all(0 <= p["committed"] <= p["end"] and p["lag"] == p["end"] - p["committed"]
                        for p in parts), "M17 positions")
    running = sum(s["m07"]["state"] == "running" for s in samples)
    require(running and all(p["lag"] == 0 for p in samples[-1]["partitions"]), "Batch overlap")
    return dict(records=n, raw_files=audit["raw_files"], m07_jobs=len(jobs), matches=len(comparison),
                points=reader["points"], api_p95_ms=api["p95_ms"], samples_in_batch=running, **metrics)


def historical(path):
    rows = lines(path)
    require(rows[-1]["stage"] == "PASS", "incomplete trial")
    def select(stage):
        return [r for r in rows if r["stage"] == stage]
    src, = select("input")
    require(src["source"] == hashlib.sha256((BASE / "traffic.csv").read_bytes()).hexdigest(),
            "traffic input digest")
    check, = select("hive-match")
    require(check["matched"] == 3 and sum(v[0] for v in check["hours"].values()) ==
            src["rows"] == 53016, "Hive hours")
    keys = {(f"v{v}.G{i:02}", p) for v in (1, 2) for i in range(1, 7+v) for p in range(3)}
    snapshots = [x for x in rows if "positions" in x]
    for x in snapshots:
        positions = x["positions"]
        require(len(positions) == 45 and {(g, p) for g,p,*_ in positions} == keys
                and all(0 <= c <= e and c + lag == e for g,p,c,e,lag in positions)
                and not x["alerts"], "lag mismatch or alert")
    active, = select("during-batch")
    last, = select("final")
    lag = sum(p[-1] for p in active["positions"])
    require(lag and all(p[-1] == 0 for p in last["positions"]), "lag did not drain")
    fid, = select("matched-id")
    require(len(select("grid")) == 2 and len({x["sha"] for x in select("grid")}) == 1
            and len(select("M11")) == 2 and all(x["fid"] == fid["fid"] and x["rows"] == 53268
                                               for x in select("M11")), "forecast mismatch")
    return dict(hours=check["hours"], database=check["database"], matched_id=fid["fid"],
                positions=45, samples=len(snapshots), during_batch_lag=lag, final_lag=0,
                empty_positions=sum(x[3] == 0 for x in last["positions"]), seconds=rows[-1]["s"])


def source(folder):
    data = lines(folder / "measure.jsonl")
    good = [x for x in data if "sha" in x]
    require(good, "no source samples")
    for x in good:
        require(hashlib.sha256((folder / (x["sha"]+".xml")).read_bytes()).hexdigest() == x["sha"],
                "snapshot digest")
    stamps = sorted({datetime.strptime(x["madrid"], "%d/%m/%Y %H:%M:%S") for x in good})
    return dict(samples=len(data), valid=len(good), timestamps=len(stamps),
                gaps_s=[int((b-a).total_seconds()) for a,b in zip(stamps,stamps[1:])],
                match=sorted({x["match"] for x in good}), missing=sorted({x["missing"] for x in good}),
                distinct=sorted({x["distinct"] for x in good}), speed=sorted({x["fields"].get("velocidad",0) for x in good}),
                eligible_for_live_cutover=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run")
    parser.add_argument("historical_log")
    args = parser.parse_args()
    print(json.dumps(dict(simulation=simulation(BASE / args.run), historical=historical(BASE / args.historical_log),
                          madrid=source(BASE / "observations"), production="HOLD"), indent=2))
