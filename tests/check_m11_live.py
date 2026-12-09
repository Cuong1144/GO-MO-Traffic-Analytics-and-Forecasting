"""Reconcile a live 300-sensor demo and a fresh M10 publication with their API/state."""

import argparse
from contextlib import closing
from datetime import datetime
import json
import math
from pathlib import Path
from statistics import fmean
from urllib.parse import urlencode
from urllib.request import urlopen

from M02.simulate_sensors import FIRST_SENSOR_ID, observation
from M11.inputs import read_forecast
from M11.store import connect


def fail(message):
    raise ValueError(message)


def latency(start, end):
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()


def check_minute(db, stream, minutes, sensors):
    batches = [json.loads(row[0]) for row in db.execute(
        "SELECT summary FROM minute_batch WHERE stream=? ORDER BY event", (stream,))]
    if len(batches) != minutes:
        fail("Missing minute revisions")
    data = [(index, batch, [observation(sid, index) for sid in range(FIRST_SENSOR_ID, FIRST_SENSOR_ID + sensors)])
            for index, batch in enumerate(batches)]
    delays = []
    for index, batch, points in data:
        if (batch["quality"]["received_sensors"] != sensors or batch["quality"]["missing_sensors"] != 0
                or batch["metrics"]["flow"]["sum"] != sum(row[0] for row in points)
                or batch["metrics"]["occupancy"]["sum"] != sum(row[1] for row in points)):
            fail(f"Unexpected minute summary at {batch['time_madrid']}")
        delay = latency(batch["received_utc"], batch["published_utc"])
        if not 0 <= delay < 60:
            fail(f"Minute publication outside next-minute bound: {delay}")
        if index < minutes - 1 and latency(batch["published_utc"], batches[index + 1]["received_utc"]) <= 0:
            fail("A later batch landed before the previous statistics were committed")
        delays.append(delay)
    totals = [obs[0] for _, _, points in data for obs in points]
    sensor_values = [points[0][0] for _, _, points in data]
    return {"batches": minutes, "sensors": sensors, "samples": len(totals), "flow_mean": fmean(totals),
            "first_sensor_flow_mean": fmean(sensor_values), "commit_seconds": delays}


def check_forecast(db, marker):
    manifest, table, _ = read_forecast(marker)
    ident = manifest["forecast_id"]
    row = db.execute("SELECT summary FROM forecast_release WHERE id=?", (ident,)).fetchone()
    if row is None:
        fail("The fresh forecast did not reach M11")
    release = json.loads(row[0])
    delay = latency(release["ready_utc"], release["published_utc"])
    summaries = list(db.execute("SELECT * FROM forecast_horizon WHERE id=? ORDER BY horizon", (ident,)))
    source = table.to_pydict()
    horizons = manifest["identity"]["horizon"]
    sensors = manifest["identity"]["sensors"]
    if len(summaries) != horizons or release["rows"] != table.num_rows or not 0 <= delay < 60:
        fail("Forecast row count, horizon count or publication latency is incorrect")
    for index, summary in enumerate(summaries):
        start, end = index * sensors, (index + 1) * sensors
        flows = source["pred_traffic_intensity"][start:end]
        occupancy = source["pred_sensor_occupancy"][start:end]
        expected = (len(flows), fmean(flows), min(flows), max(flows),
                    fmean(occupancy), min(occupancy), max(occupancy))
        if not all(math.isclose(actual, target, rel_tol=1e-12, abs_tol=1e-12) for actual, target in
                   zip(tuple(summary)[3:], expected, strict=True)):
            fail(f"M11 forecast summary mismatch at +{summary['horizon']} minutes")

    sid = source["sensor_id"][0]
    saved = list(db.execute("SELECT horizon,flow,occupancy FROM forecast_point WHERE id=? AND sid=? ORDER BY horizon",
                            (ident, sid)))
    expected = [(source["horizon_min"][i], source["pred_traffic_intensity"][i], source["pred_sensor_occupancy"][i])
                for i in range(0, table.num_rows, sensors)]
    if [tuple(point) for point in saved] != expected:
        fail("M11 sensor forecast points differ from the verified ORC")
    return {"forecast_id": ident, "origin_madrid": release["origin_madrid"], "rows": release["rows"],
            "horizons": horizons, "sensors": sensors, "checked_sensor": sid, "commit_seconds": delay}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--stream", required=True)
    parser.add_argument("--forecast-marker", required=True)
    parser.add_argument("--minutes", type=int, default=10)
    parser.add_argument("--sensors", type=int, default=300)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    with closing(connect(args.db)) as db:
        result = {"minute": check_minute(db, args.stream, args.minutes, args.sensors),
                  "fresh_forecast": check_forecast(db, args.forecast_marker)}
    query = urlencode({"stream": args.stream, "sensor": FIRST_SENSOR_ID, "forecast_sensor": 1001,
                       "forecast_id": result["fresh_forecast"]["forecast_id"]})
    with urlopen(f"http://127.0.0.1:{args.port}/api/status?{query}", timeout=5) as response:
        state = json.load(response)
    if (state["observed"]["day_metrics"]["flow"]["mean"] != result["minute"]["flow_mean"]
            or state["observed"]["sensor"]["day_metrics"]["flow"]["mean"] != result["minute"]["first_sensor_flow_mean"]
            or state["forecast"]["release"]["id"] != result["fresh_forecast"]["forecast_id"]
            or len(state["forecast"]["network"]) != result["fresh_forecast"]["horizons"]
            or len(state["forecast"]["sensor"]["points"]) != result["fresh_forecast"]["horizons"]):
        fail("Dashboard API differs from the committed network or sensor statistics")
    result["api_forecast_id"] = state["forecast"]["release"]["id"]
    result["status"] = "PASS"
    content = json.dumps(result, ensure_ascii=False, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(content + "\n", encoding="utf-8")
    print(content)


if __name__ == "__main__":
    main()

