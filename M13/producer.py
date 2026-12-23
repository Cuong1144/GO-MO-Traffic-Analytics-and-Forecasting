"""Bounded Kafka delivery with event-time replay and an optional M11 preview."""
import argparse
from datetime import datetime
import json
from math import isfinite
from pathlib import Path
import sys
import time
from uuid import uuid4

from M11.inputs import madrid_minute
from M12.clients import RAW, producer
from M13.events import DEFAULT_MODEL, UTC, checkpoint_ids, encode, history, instant, sensor_events, simulation


def snapshot(path, event, count):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    temp.write_bytes(encode(dict(event=event, acknowledged=count,
                                 time_madrid=madrid_minute(event["event_time"]).isoformat())))
    temp.replace(path)


def publish(events, speed=0, preview=None, *, topic=RAW):
    if not isfinite(speed) or speed < 0:
        raise ValueError("Speed must be finite and nonnegative")
    writer = producer()
    sent = delivered = 0
    first = last = None
    failures = []
    counts = {}
    next_offsets = {}

    def ack(error, message):
        nonlocal delivered
        if error:
            failures.append(str(error))
        else:
            delivered += 1
            p = message.partition()
            counts[p] = counts.get(p, 0) + 1
            next_offsets[p] = message.offset() + 1

    def finish():
        if writer.flush(35) or failures or delivered != sent:
            raise RuntimeError(f"Kafka acknowledged {delivered}/{sent}: {failures[:1]}")
        if preview and last:
            snapshot(preview, last, delivered)

    try:
        for item in events:
            if first is None:
                first = item
                origin = instant(first["event_time"])
                started = time.monotonic()
            if last and item["event_time"] != last["event_time"]:
                if preview and last["source"] != "sensor":
                    finish()
                if speed:
                    offset = (instant(item["event_time"]) - origin).total_seconds() / speed
                    time.sleep(max(0, started + offset - time.monotonic()))
            key = str(item["sensor_id"]).encode()
            while True:
                writer.poll(0)
                if failures:
                    raise RuntimeError(failures[0])
                try:
                    payload = dict(item, ingested_at=datetime.now(UTC).isoformat(timespec="milliseconds"))
                    writer.produce(topic, key=key, value=encode(payload), on_delivery=ack)
                    break
                except BufferError:
                    writer.poll(0.1)
            sent += 1
            last = payload
            if item["source"] == "sensor":
                finish()  # stdin may block indefinitely before the next reading
    finally:
        finish()
    if not sent:
        raise ValueError("No measurements in the selected range")
    return dict(topic=topic, stream_id=first["stream_id"], acknowledged=delivered,
                partitions=counts, next_offsets=next_offsets, first=first["event_time"], last=last["event_time"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    sim = modes.add_parser("simulate")
    sim.add_argument("--start", type=instant, required=True)
    sim.add_argument("--minutes", type=int, default=15)
    sim.add_argument("--sensors", type=int, help="Default: all checkpoint IDs")
    sim.add_argument("--checkpoint", type=Path, default=DEFAULT_MODEL)
    replay = modes.add_parser("replay")
    replay.add_argument("csv", type=Path)
    replay.add_argument("--start", type=instant)
    replay.add_argument("--end", type=instant)
    replay.add_argument("--scratch", type=Path)
    replay.add_argument("--dst-rejects", type=Path, help="Quarantine ambiguous or nonexistent Madrid times in a new CSV")
    live = modes.add_parser("sensor", help="Read one JSON object per line from stdin")
    for mode in (sim, replay, live):
        mode.add_argument("--stream", required=True)
        mode.add_argument("--preview", type=Path, help="Write acknowledged raw preview for M11")
        if mode is not live:
            mode.add_argument("--speed", type=float, default=0, help="0 = fastest, 1 = real time")
    args = parser.parse_args()
    if args.preview and (args.preview.suffix != ".json" or any(
            p and p.resolve() == args.preview.resolve() for p in
            (getattr(args, "csv", None), getattr(args, "checkpoint", None), getattr(args, "dst_rejects", None)))):
        parser.error("--preview must be a separate .json file")
    if args.mode == "simulate":
        ids = checkpoint_ids(args.checkpoint)
        if args.minutes < 1 or (args.sensors is not None and not 1 <= args.sensors <= len(ids)):
            parser.error(f"Use positive minutes and between 1 and {len(ids)} sensors")
        events = simulation(ids[:args.sensors], args.start, args.minutes, args.stream)
    elif args.mode == "replay":
        events = history(args.csv, args.stream, args.start, args.end, args.scratch, args.dst_rejects)
    else:
        events = sensor_events(sys.stdin, args.stream)
    print(json.dumps(publish(events, getattr(args, "speed", 0), args.preview)))


if __name__ == "__main__":
    main()
