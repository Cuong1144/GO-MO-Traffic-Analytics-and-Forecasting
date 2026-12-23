"""Capture a dashboard sample or inspect/correct late data in the owning SQLite file."""
import argparse
from contextlib import closing, redirect_stdout
import sys
import json
import math
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from confluent_kafka import KafkaException

from M12 import admin
from M17 import monitor, state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    watch = commands.add_parser("watch")
    watch.add_argument("--db", type=Path, action="append", help="Worker state file, repeat per distinct database")
    watch.add_argument("--out", type=Path, help="Atomic snapshot file for M11")
    watch.add_argument("--interval", type=float, default=10)
    watch.add_argument("--warn", type=float, default=.8, help="Fraction of time or byte limit")
    watch.add_argument("--once", action="store_true")
    for name in ("late","correct"):
        cmd = commands.add_parser(name)
        cmd.add_argument("--db", required=True, type=Path)
        if name == "correct":
            cmd.add_argument("--id", required=True)
            cmd.add_argument("--previous", required=True)
            cmd.add_argument("--replacement", required=True, type=Path)
            cmd.add_argument("--reason", required=True)
    args = parser.parse_args()
    if args.command != "watch":
        mode = "ro" if args.command == "late" else "rw"
        with closing(sqlite3.connect(args.db.resolve().as_uri()+"?mode="+mode, uri=True, timeout=10)) as db:
            db.row_factory = sqlite3.Row
            if args.command == "late":
                for row in db.execute("""SELECT l.*,s.version AS original FROM m17_late l
                                         LEFT JOIN m17_span s USING(branch,stream,stamp) ORDER BY received"""):
                    print(json.dumps(dict(row,payload=json.loads(row["payload"]))))
                for row in db.execute("SELECT * FROM m17_revision ORDER BY created"):
                    print(json.dumps(dict(row,payload=json.loads(row["payload"]))))
            else:
                print(state.revise(db,args.id,args.previous,json.loads(args.replacement.read_bytes()),args.reason))
        return
    if not 0 < args.warn <= 1 or not math.isfinite(args.interval) or args.interval <= 0:
        parser.error("Expected 0 < warn <= 1 and a positive interval")
    if args.out and (args.out.suffix != ".json" or args.out.resolve() in
                     {p.resolve() for p in args.db or monitor.DEFAULT_DBS}):
        parser.error("Choose a separate JSON output file")
    client = None
    while True:
        failed = False
        try:
            with redirect_stdout(sys.stderr):
                client = client or admin.connect()
            report = monitor.snapshot(client,args.db or monitor.DEFAULT_DBS,args.warn)
        except (OSError,KafkaException,RuntimeError,ValueError,sqlite3.Error) as exc:
            client = None
            failed = True
            report = dict(at_ms=state.now(),alerts=[str(exc)],partitions=[],unavailable=[])
        report["interval_ms"] = round(1000*args.interval)
        content = json.dumps(report,ensure_ascii=False,allow_nan=False)
        if args.out:
            args.out.parent.mkdir(parents=True,exist_ok=True)
            tmp = args.out.with_name(f".{args.out.name}.{uuid4().hex}.tmp")
            tmp.write_text(content,encoding="utf-8")
            tmp.replace(args.out)
            print("M17",report["at_ms"],"lag",sum(r["lag"] for r in report["partitions"]),
                  "alerts",report["alerts"],"unavailable",report["unavailable"],flush=True)
        else:
            print(content,flush=True)
        if args.once:
            if failed:
                raise SystemExit(1)
            return
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
