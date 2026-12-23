"""Watch GO-MO publications and serve the latest committed statistics."""

import argparse
from contextlib import closing
import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
from pathlib import Path
import re
import sqlite3
import subprocess
from threading import Event, Thread
from urllib.parse import parse_qs, urlsplit

from M11.inputs import FORECAST_MARKER, MAX_SENSOR_ID, MINUTE_MARKER, hdfs_list, read_forecast, read_minute
from M11 import comparison
from M17.state import now as store_time
from M11.store import accepts, apply_forecast, apply_minute, configure, connect, forecast, initialize, observed, selected


LOG = logging.getLogger("M11")
WEB = Path(__file__).with_name("dashboard.html")
INPUT_ERRORS = (OSError, ValueError, RuntimeError, KeyError, TypeError, ImportError, csv.Error, sqlite3.Error,
                subprocess.SubprocessError)


def ingest_minute(db, marker):
    metadata, rows = read_minute(marker)
    revision = apply_minute(db, metadata, rows)
    if revision is not None:
        LOG.info("Lô %s %s, phiên bản %d, %d cảm biến", metadata["stream"], metadata["time_madrid"], revision, len(rows))


def ingest_forecast(db, marker):
    release, points, ready = read_forecast(marker)
    if apply_forecast(db, marker, release, points, ready):
        LOG.info("Dự báo %s, %s, %d dòng", release["forecast_id"], release["identity"]["forecast_origin"],
                 points.num_rows)


def watch(database, patterns, kind, stop, poll):
    table, matcher, ingest = {
        "minute": ("minute_batch", MINUTE_MARKER, ingest_minute),
        "forecast": ("forecast_release", FORECAST_MARKER, ingest_forecast),
    }[kind]
    with closing(connect(database)) as db:
        known = {row[0] for row in db.execute(f"SELECT marker FROM {table}")}
        errors = {}

        def failed(key, exc):
            description = str(exc)
            if errors.get(key) != description:
                LOG.warning("%s: %s", key, description)
                errors[key] = description

        while not stop.is_set():
            for pattern in patterns:
                try:
                    markers = hdfs_list(pattern)
                    errors.pop(pattern, None)
                except INPUT_ERRORS as exc:
                    failed(pattern, exc)
                    continue
                for item in markers:
                    if stop.is_set():
                        return
                    marker = urlsplit(item).path
                    match = matcher.search(marker)
                    if marker in known or not match:
                        continue
                    try:
                        if kind == "minute" and not accepts(db, match["stream"], "hdfs"):
                            known.add(marker)
                            continue
                        ingest(db, marker)
                        known.add(marker)
                        errors.pop(marker, None)
                    except INPUT_ERRORS as exc:
                        failed(marker, exc)
            stop.wait(poll)


def watch_results(database, bindings, stop, poll, auto=False):
    pending = list(bindings)
    seen = set()
    with closing(connect(database)) as db:
        while not stop.is_set():
            for stream, folder in pending.copy():
                try:
                    comparison.save(db, comparison.load(stream, folder))
                    pending.remove((stream, folder))
                except INPUT_ERRORS as exc:
                    LOG.warning("M08 %s %s: %s", stream, folder, exc)
            if auto:
                try:
                    comparison.discover(db,seen)
                except INPUT_ERRORS as exc:
                    LOG.warning("M08 discovery: %s",exc)
            try:
                comparison.refresh(db)
            except sqlite3.Error as exc:
                LOG.warning("M08: %s", exc)
            stop.wait(poll)


def status(database, stream=None, sensor=None, forecast_sensor=None, forecast_id=None, forecast_stream=None):
    with closing(connect(database)) as db:
        db.execute("BEGIN")
        pending = db.execute("""SELECT r.id,total,received,manifest,s.stream AS stream_id FROM m16_release r
            LEFT JOIN forecast_stream s ON s.id=r.id LEFT JOIN stream_source c ON c.stream=s.stream
            WHERE branch='G06' AND done=0 AND COALESCE(c.source,'auto')!='hdfs'
            AND (? IS NULL OR s.stream=?) AND NOT EXISTS
            (SELECT 1 FROM forecast_release f WHERE f.id=r.id) ORDER BY r.rowid DESC LIMIT 20""",
            (forecast_stream, forecast_stream))
        data = observed(db, stream, sensor)
        if data.get("stream"):
            data["selected_source"] = selected(db, data["stream"])
        return {"observed": data, "forecast": forecast(db, forecast_sensor, forecast_id, forecast_stream),
                "w3": [json.loads(row[0]) for row in db.execute(
                    "SELECT summary FROM w3_progress WHERE ? IS NULL OR stream=? ORDER BY stream",
                    (forecast_stream, forecast_stream))],
                "comparisons": comparison.comparisons(db, data.get("stream")),
                "forecast_pending": [dict(row) for row in pending]}


def handler(database, demo=None, raw_preview=None, monitor=None):
    class Dashboard(BaseHTTPRequestHandler):
        def send_content(self, content, content_type, code=200):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(content)

        def response_json(self, value, code=200):
            self.send_content(json.dumps(value, ensure_ascii=False).encode(), "application/json; charset=utf-8", code)

        def do_GET(self):
            route = urlsplit(self.path)
            if route.path == "/":
                self.send_content(WEB.read_bytes(), "text/html; charset=utf-8")
                return
            if route.path != "/api/status":
                self.send_error(404)
                return
            query = parse_qs(route.query)

            def read_id(name):
                value = query.get(name, [None])[0]
                if value is None:
                    return None
                if not re.fullmatch(r"[0-9]{1,10}", value) or int(value) > MAX_SENSOR_ID:
                    raise ValueError("ID cảm biến phải là số nguyên không âm trong phạm vi INT")
                return int(value)

            try:
                release = query.get("forecast_id", [None])[0]
                if release and not re.fullmatch(r"[0-9a-f]{64}", release):
                    raise ValueError("Mã lượt dự báo phải là SHA-256")
                value = status(database, query.get("stream", [None])[0], read_id("sensor"),
                               read_id("forecast_sensor"), release, query.get("forecast_stream", [None])[0])
            except ValueError as exc:
                self.response_json({"error": str(exc)}, 400)
                return
            except sqlite3.Error as exc:
                LOG.warning("Đọc SQLite: %s", exc)
                self.response_json({"error": "Chưa đọc được thống kê. Sẽ tự thử lại."}, 503)
                return
            if demo is not None:
                value["demo"] = demo
            if monitor:
                try:
                    sample = json.loads(monitor.read_bytes())
                    sample["stale"] = (store_time() - sample["at_ms"] > max(30000, 3*sample["interval_ms"]))
                    value["monitor"] = sample
                except FileNotFoundError:
                    pass
                except (ValueError, OSError, TypeError, KeyError) as exc:
                    LOG.warning("M17: %s", exc)
            if raw_preview:
                try:
                    preview = json.loads(raw_preview.read_bytes())
                    event = preview["event"]
                    if event["schema_version"] != 1 or event["interval_min"] not in (1, 15):
                        raise ValueError("Invalid M13 preview")
                    value["raw_preview"] = preview
                except FileNotFoundError:
                    value["raw_preview"] = None
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    LOG.warning("M13 preview: %s", exc)
                    value["raw_preview"] = None
            self.response_json(value)

        def log_message(self, *_):
            pass

    return Dashboard


def serve(args):
    args.db.parent.mkdir(parents=True, exist_ok=True)
    initialize(args.db)
    with closing(connect(args.db)) as db:
        configure(db, args.source)
    stop = Event()
    demo = None if args.demo_batches is None else {
        "batches": args.demo_batches, "interval_seconds": args.demo_interval_seconds,
    }
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler(args.db, demo, args.raw_preview, args.monitor)) as server:
        if args.m08 or args.auto_m08 or not args.read_only:
            Thread(target=watch_results, args=(args.db, args.m08, stop, args.poll, args.auto_m08 or not args.read_only),
                   daemon=True).start()
        if not args.read_only:
            workers = [
                ("minute", [f"{args.minute_root.rstrip('/')}/{args.minute_stream}/minute-ready/*.json"]),
                ("forecast", [f"{path.rstrip('/')}/forecast_id=*/_FORECAST_READY" for path in args.forecast_root]),
            ]
            for kind, patterns in workers:
                Thread(target=watch, args=(args.db, patterns, kind, stop, args.poll), daemon=True).start()
        LOG.info("Dashboard http://127.0.0.1:%d/", server.server_port)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()


def binding(value):
    stream, _, target = value.partition("=")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}", stream) or not target:
        raise argparse.ArgumentTypeError("Expected STREAM=VALUE")
    return stream, target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path, help="SQLite state file on the local machine")
    parser.add_argument("--monitor", type=Path, default=Path("/var/lib/gomo/m17/status.json"))
    parser.add_argument("--auto-m08", action="store_true", help="Discover verified G01 hours via M08 on WebHDFS")
    parser.add_argument("--source", action="append", default=[], type=binding, metavar="STREAM=hdfs|kafka|auto",
                        help="Persist the input route for this stream in the shared SQLite database")
    parser.add_argument("--m08", action="append", default=[], type=binding, metavar="STREAM=ARCHIVE",
                        help="Verified M08 v3 directory, local or hdfs:/path. May be repeated.")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--raw-preview", type=Path, help="M13 acknowledged event preview, separate from W1")
    parser.add_argument("--poll", type=float, default=2, help="Seconds between HDFS scans")
    parser.add_argument("--minute-root", default="/gomo/simulation", help="HDFS parent of minute streams")
    parser.add_argument("--minute-stream", default="*", help="Restrict the dashboard to one HDFS minute stream")
    parser.add_argument("--demo-batches", type=int, help="Expected number of simulated batches on an isolated dashboard")
    parser.add_argument("--demo-interval-seconds", type=int, default=25)
    parser.add_argument("--forecast-root", action="append", help="HDFS Forecast root. May be repeated.")
    parser.add_argument("--read-only", action="store_true", help="Serve saved statistics without polling HDFS.")
    args = parser.parse_args()
    if len(dict(args.source)) != len(args.source) or any(v not in ("hdfs", "kafka", "auto") for _, v in args.source):
        parser.error("Use one --source STREAM=hdfs|kafka|auto per stream")
    if args.poll <= 0:
        parser.error("--poll must be positive")
    if args.minute_stream != "*" and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}", args.minute_stream):
        parser.error("--minute-stream must be one HDFS directory name")
    if args.demo_batches is not None and (args.demo_batches <= 0 or args.demo_interval_seconds <= 0
                                         or args.minute_stream == "*"):
        parser.error("Demo needs positive batch and interval values and one --minute-stream")
    args.forecast_root = args.forecast_root or ["/gomo/forecast"]
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    serve(args)


if __name__ == "__main__":
    main()

