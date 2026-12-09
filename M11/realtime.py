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
from M11.store import apply_forecast, apply_minute, connect, forecast, initialize, observed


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
                    if marker in known or matcher.search(marker) is None:
                        continue
                    try:
                        ingest(db, marker)
                        known.add(marker)
                        errors.pop(marker, None)
                    except INPUT_ERRORS as exc:
                        failed(marker, exc)
            stop.wait(poll)


def status(database, stream=None, sensor=None, forecast_sensor=None, forecast_id=None):
    with closing(connect(database)) as db:
        db.execute("BEGIN")
        return {"observed": observed(db, stream, sensor), "forecast": forecast(db, forecast_sensor, forecast_id)}


def handler(database, demo=None):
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
                               read_id("forecast_sensor"), release)
            except ValueError as exc:
                self.response_json({"error": str(exc)}, 400)
                return
            except sqlite3.Error as exc:
                LOG.warning("Đọc SQLite: %s", exc)
                self.response_json({"error": "Chưa đọc được thống kê. Sẽ tự thử lại."}, 503)
                return
            if demo is not None:
                value["demo"] = demo
            self.response_json(value)

        def log_message(self, *_):
            pass

    return Dashboard


def serve(args):
    args.db.parent.mkdir(parents=True, exist_ok=True)
    initialize(args.db)
    stop = Event()
    demo = None if args.demo_batches is None else {
        "batches": args.demo_batches, "interval_seconds": args.demo_interval_seconds,
    }
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler(args.db, demo)) as server:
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path, help="SQLite state file on the local machine")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--poll", type=float, default=2, help="Seconds between HDFS scans")
    parser.add_argument("--minute-root", default="/gomo/simulation", help="HDFS parent of minute streams")
    parser.add_argument("--minute-stream", default="*", help="Restrict the dashboard to one HDFS minute stream")
    parser.add_argument("--demo-batches", type=int, help="Expected number of simulated batches on an isolated dashboard")
    parser.add_argument("--demo-interval-seconds", type=int, default=25)
    parser.add_argument("--forecast-root", action="append", help="HDFS Forecast root. May be repeated.")
    parser.add_argument("--read-only", action="store_true", help="Serve saved statistics without polling HDFS.")
    args = parser.parse_args()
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

