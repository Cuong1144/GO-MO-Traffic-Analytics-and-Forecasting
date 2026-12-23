"""Bounded read of the supplied annual CSV. Never feed historical rows into the simulator."""
from hashlib import sha256
import json
from pathlib import Path
import time

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT/"tests/runtime/lambda2_a18"
DAY = "2022-01-09"
HEADER = b"sensor_id,entry_date,traffic_intensity,sensor_occupancy,avg_speed,read_error,is_interpolated"


def extract():
    source = ROOT/"data/traffic_data_2022.csv"
    out = BASE/"p7day"
    out.mkdir(exist_ok=True)
    stat = source.stat()
    target = out/"day.csv"
    needle = b","+DAY.encode()+b" "
    full,selected = sha256(),sha256()
    n = 0
    start = time.monotonic()
    with source.open("rb") as src,target.with_suffix(".partial").open("xb") as dst:
        header = src.readline()
        if header.strip()!=HEADER:
            raise ValueError("CSV header")
        full.update(header)
        dst.write(header)
        selected.update(header)
        while data:=src.read(4*1024**2):
            if not data.endswith(b"\n"):
                data += src.readline()
            full.update(data)
            if needle in data:
                for row in data.splitlines(keepends=True):
                    if needle in row:
                        dst.write(row)
                        selected.update(row)
                        n += 1
            if (out/"stop").exists():
                raise RuntimeError("Stop requested")
            time.sleep(max(0,src.tell()/(72*1024**2)-(time.monotonic()-start)))
    if not n or (stat.st_size,stat.st_mtime_ns)!=(source.stat().st_size,source.stat().st_mtime_ns):
        raise ValueError("Empty or changing source")
    target.with_suffix(".partial").rename(target)
    doc = dict(source=source.name,bytes=stat.st_size,mtime=stat.st_mtime_ns,source_sha=full.hexdigest(),
               day=DAY,timezone="Europe/Madrid",rows=n,sha=selected.hexdigest(),seconds=time.monotonic()-start)
    (out/"source.json").write_text(json.dumps(doc,indent=2))
    print(doc)


if __name__=="__main__":
    extract()
