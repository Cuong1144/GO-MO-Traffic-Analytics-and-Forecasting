"""Replay twelve synthetic 15-minute frames through the installed GO-MO stack."""
import argparse
from contextlib import closing
import csv
from datetime import timedelta
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from uuid import uuid4

from M00 import stack
from M00.webhdfs import LOCAL_ENDPOINT, request
from M11 import store
from M12.clients import QUARTER
from M13.events import DEFAULT_MODEL, FIRST_SENSOR_ID, HEADER, checkpoint_ids, instant, observation
from M14 import windows
from M14.worker import queue

START = "2022-01-05T00:00"
SLOTS = 12


def fixture(path, ids):
    from M09.common import MADRID
    start = instant(START)
    with path.open("x", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(HEADER)
        for i in range(SLOTS):
            at = (start + timedelta(minutes=i*15)).astimezone(MADRID)
            for j, sid in enumerate(ids):
                writer.writerow((sid, at.strftime("%Y-%m-%d %H:%M:%S"),
                                 *observation(FIRST_SENSOR_ID+j, i*15), "N", "0"))
    return start + timedelta(minutes=SLOTS*15)


def seal(db, stream, end, ids):
    """Wait for normal G04 to close the penultimate frame, then enqueue only the last one."""
    last = int(end.timestamp())//60 - 15
    with db:
        db.execute("BEGIN IMMEDIATE")
        clock = db.execute("SELECT latest,boundary FROM m14_clock WHERE branch='G04' AND stream=?",
                           (stream,)).fetchone()
        if not clock or min(clock) < last:
            return False
        if tuple(clock) == (last, last+15):
            return True
        if tuple(clock) != (last, last):
            raise RuntimeError("Unexpected G04 replay boundary")
        rows = db.execute("""SELECT minute,sid FROM m14_sample WHERE branch='G04' AND stream=?
                             AND step=15""", (stream,))
        frames = {}
        for minute, sid in rows:
            frames.setdefault(minute,set()).add(sid)
        expected = set(ids)
        for minute in range(last-15*(SLOTS-1), last+1, 15):
            if frames.get(minute) != expected:
                if minute == last:
                    return False  # Another partition may still be delivering the final frame.
                raise RuntimeError(f"Incomplete closed frame at {minute}")
        # The same transactional outbox as M14. Only its running worker publishes to Kafka.
        windows.close(db, "G04", lambda item: queue(db, "G04", QUARTER, item),
                      through=(stream,last+15), only_stream=stream)
    return True


def verify(api, stream, count, offsets):
    w3 = next((w for w in api["w3"] if w["stream"] == stream), {})
    release = (api["forecast"] or {}).get("release")
    sample = api["monitor"]
    if w3.get("state") != "published" or not release or sample["stale"] or sample["unavailable"]:
        return
    fid = w3["forecast_id"]
    if (release["id"] != fid or release["stream_id"] != stream or release["source"] != "kafka"
            or release["window_version"] != w3["window_version"] or release["rows"] != count*SLOTS
            or w3["slots"] != SLOTS or w3["coverage"] != 1 or len(api["forecast"]["network"]) != SLOTS):
        raise RuntimeError("G05 and M11 disagree or W3 incomplete")
    sinks = [r for r in sample["sinks"] if r["stream"] == stream and r["finished"]]
    if any(r["id"] != fid for r in sinks):
        raise RuntimeError("Unexpected forecast_id")
    if {r["branch"] for r in sinks} != {"G06","G07"}:
        return
    committed = {(r["branch"],str(r["partition"])): r["committed"] or 0 for r in sample["partitions"]}
    if any(committed.get((g,p),0) < end for g in ("G01","G02") for p,end in offsets.items()):
        return
    root = f"/gomo/forecast/forecast_id={fid}"
    def read(name):
        return request(LOCAL_ENDPOINT, root+"/"+name, "OPEN", user="gomo")
    meta = read("manifest.json")
    archive = json.loads(meta)
    identity = archive["identity"]
    if (read("_FORECAST_READY").decode().strip() != sha256(meta).hexdigest()
            or archive["forecast_id"] != fid or archive["status"] != "published"
            or any(identity[k] != release[k] for k in ("stream_id","window_version","checkpoint_sha256","rows","forecast_origin"))
            or release["checkpoint_sha256"] != sha256(DEFAULT_MODEL.read_bytes()).hexdigest()):
        raise RuntimeError("Invalid G07 archive")
    return dict(w3=w3, release=release, sinks=sinks, marker=root+"/_FORECAST_READY",
                network=api["forecast"]["network"], archive=archive)


def replay(out, name, speed, timeout):
    stream = "history_"+name
    print(stream, "http://localhost:8767/?replay="+stream, out)
    ids = checkpoint_ids()
    path = out/"input.csv"
    end = fixture(path, ids)
    cmd = stack.publisher(["replay",str(path),"--stream",name,"--speed",str(speed)])
    deadline = time.monotonic()+timeout
    sealed = False
    done = False
    with (out/"m13.json").open("w") as log, (out/"progress.jsonl").open("w") as progress:
        proc = subprocess.Popen(cmd, stdout=log, start_new_session=True)
        try:
            while time.monotonic() < deadline:
                if not done and proc.poll() is not None:
                    if proc.returncode:
                        raise subprocess.CalledProcessError(proc.returncode, cmd)
                    ack = json.loads((out/"m13.json").read_bytes())
                    if (ack["stream_id"] != stream or ack["acknowledged"] != SLOTS*len(ids)
                            or instant(ack["last"])+timedelta(minutes=15) != end):
                        raise RuntimeError(ack)
                    done = True
                    print("M13 ACK", ack["acknowledged"])
                if done and not sealed:
                    with closing(store.connect(stack.DB["G04"])) as db:
                        sealed = seal(db, stream, end, ids)
                    if sealed:
                        print("G04 through", end.isoformat())
                api = stack.read(f"8767/api/status?stream={stream}&forecast_stream={stream}")
                sample = api["monitor"]
                w = next(iter(api["w3"]), {})
                raw = api.get("raw_preview") or {}
                n = raw.get("acknowledged",0) if raw.get("event",{}).get("stream_id")==stream else 0
                lag = sum(r["lag"] for r in sample["partitions"])
                print("M13", n, "W3", str(w.get("slots",0))+"/12", w.get("state","waiting"),
                      "M17 lag", lag, "G06/G07", [s["branch"] for s in sample["sinks"]
                                               if s["stream"]==stream and s["finished"]])
                print(json.dumps(dict(at=sample["at_ms"],ack=n,w3=w,lag=lag)),file=progress,flush=True)
                result = verify(api, stream, len(ids), ack["next_offsets"]) if sealed else None
                if result:
                    (out/"result.json").write_text(json.dumps(result,indent=2))
                    (out/"m17.json").write_text(json.dumps(sample,indent=2))
                    print("G05, G06/M11, G07",result["marker"],result["network"][0])
                    return
                time.sleep(3)
            raise TimeoutError(stream)
        finally:
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                    proc.wait(timeout=45)
                except ProcessLookupError:
                    proc.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--speed",type=int,default=120)
    parser.add_argument("--timeout",type=int,default=1200)
    args = parser.parse_args()
    if os.geteuid() or args.speed < 0 or args.timeout <= 0:
        parser.error("Run as root with speed >= 0 and timeout > 0")
    name = "demo_"+uuid4().hex[:12]
    out = Path("tests/runtime")/name
    out.mkdir(parents=True)
    with open("/run/lock/gomo-stack.lock","a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        stack.configure_g01()
        before = stack.services()
        keep = {u for u,s in before.items() if s["state"]=="active"}
        g01 = before[stack.UNITS["G01"]]
        if g01["pid"] and not stack.matches_g01(g01["pid"]):
            raise RuntimeError("Existing G01 uses another profile. Reconcile it before the demo.")
        def interrupt(*_):
            raise KeyboardInterrupt
        signal.signal(signal.SIGTERM,interrupt)
        try:
            report = stack.launch()
            if not report["ready"]:
                raise RuntimeError(report["issues"])
            replay(out, name, args.speed, args.timeout)
        finally:
            if keep != set(before) and stack.stop(keep):
                raise RuntimeError("Demo units still running")
            after = stack.services()
            (out/"services.json").write_text(json.dumps(dict(before=before,after=after),indent=2))
            print("Demo stopped. Preserved",len(keep),"existing services.")


if __name__ == "__main__":
    main()

