"""Content-addressed M03 snapshots and persistent W3 window bindings."""
from contextlib import closing
import csv
from datetime import datetime
import io
import json
import re
import sqlite3
import subprocess
from .common import ROOT, STATE, get, guard, passed, previous, require, sha
from M03.import_sensors import FIELDS, rows_from_csv
from M03.sensor_metadata import json_bytes, sensor_rows_digest, operating_metadata
from M16.raw import store


def legacy(name):
    require(re.fullmatch("sqoop_[a-f0-9]{24}",name),"Invalid snapshot")
    folder = "/gomo/raw/sensors/snapshot_id="+name
    from .common import files
    entries = sorted(f["pathSuffix"] for f in files(folder) if f["pathSuffix"].startswith("part-m-"))
    return rows_from_csv(b"".join(get(folder+"/"+entry) for entry in entries).decode(),sqoop=True)


def from_mysql(name):
    require(re.fullmatch("sqoop_[a-f0-9]{24}",name),"Snapshot name")
    fields = ",".join(f"IFNULL(HEX(CAST({col} AS CHAR)),'')" for col in FIELDS)
    query = f"SELECT {fields} FROM gomo_sensors.traffic_sensors WHERE snapshot_id='{name}' ORDER BY id"
    output = subprocess.check_output(["mysql","-BN","--default-character-set=utf8mb4","-e",query],text=True)
    raw = io.StringIO()
    writer = csv.writer(raw)
    for line in output.splitlines():
        writer.writerow([bytes.fromhex(val).decode() for val in line.split("\t")])
    return rows_from_csv(raw.getvalue())


def publish(rows, activity, capabilities=None):
    data = json_bytes(dict(schema_version=1,fields=FIELDS,rows=rows,operating=activity,
                           capability=capabilities,timezone="Europe/Madrid"))
    version = sha(data)
    store(ROOT+"/sensors/"+version+"/snapshot.json",data)
    return version


def read(version):
    require(re.fullmatch("[0-9a-f]{64}",version),"Bad catalog ID")
    data = get(ROOT+"/sensors/"+version+"/snapshot.json")
    require(sha(data)==version,"Corrupt sensor snapshot")
    return json.loads(data)


def pin(db,stream,origin,version):
    require(re.fullmatch("[0-9a-f]{64}",version) and datetime.fromisoformat(origin).utcoffset() is not None,
            "Invalid W3 pin")
    instant = int(datetime.fromisoformat(origin).timestamp())
    require(instant%900==0,"Misaligned window")
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS w3_pin(stream,origin,version,PRIMARY KEY(stream,origin))")
        db.execute("INSERT OR IGNORE INTO w3_pin VALUES(?,?,?)",(stream,instant,version))
        return db.execute("SELECT version FROM w3_pin WHERE stream=? AND origin=?",(stream,instant)).fetchone()[0]


def lookup(snapshot,sid,at):
    require(at.utcoffset() is not None,"Naive join")
    row = snapshot["rows"].get(str(sid))
    if row is None:
        return None
    records = [x for x in snapshot["operating"]["records"] if x["sensor_id"]==sid]
    if not records:
        return row
    for item in records:
        lo, hi = item["effective_from"], item["effective_until"]
        if ((lo and at<datetime.fromisoformat(lo.replace("Z","+00:00"))) or
                (hi and at>=datetime.fromisoformat(hi.replace("Z","+00:00")))):
            continue
        if item["schedule"]:
            from zoneinfo import ZoneInfo
            local = at.astimezone(ZoneInfo("Europe/Madrid"))
            if not any(w["weekday"]==local.weekday() and w["start"]<=local.strftime("%H:%M")<w["end"]
                       for w in item["schedule"]["windows"]):
                continue
        return row
    return None


def main():
    guard()
    previous("01-raw")
    from M11.inputs import madrid_minute
    versions = {}
    for name in subprocess.check_output(["mysql","-BN","-e",
          "SELECT DISTINCT snapshot_id FROM gomo_sensors.traffic_sensors ORDER BY snapshot_id"],text=True).splitlines():
        source = from_mysql(name)
        old = legacy(name)
        require(source==old,"Sensor attributes differ")
        activity = operating_metadata(None,None,source)
        meta = None
        if name==json.loads(open("M00/g01.json").read())["snapshot"]:
            parent = "/gomo/raw/sensor_metadata/snapshot_id="+name
            version = get(parent+"/_DEFAULT").decode().strip()
            payload = get(parent+"/version="+version+"/manifest.json")
            desc = json.loads(payload)
            require(sha(payload)==version and desc["sensor_rows_sha256"]==sensor_rows_digest(source)
                    and desc["snapshot_id"]==name and desc["sensor_rows"]==len(source),"Historical metadata")
            activity = desc["operating_metadata"]
            meta = dict(version=version,files=desc["files_sha256"])
        v = publish(source,activity,meta)
        require(v==publish(source,activity,meta),"Non-idempotent import")
        snap = read(v)
        require(json_bytes(snap["rows"])==json_bytes(old) and snap["operating"]==activity,"Snapshot drift")
        versions[name] = dict(id=v,n=len(source),activity=activity["status"],version=meta and meta["version"])
    require(len(versions)>=2,"Historical snapshot missing")
    current = max(versions.values(),key=lambda x:x["n"])["id"]
    earlier = min(versions.values(),key=lambda x:x["n"])["id"]
    require(current!=earlier,"Unversioned change")
    with closing(sqlite3.connect(STATE/"pins.sqlite")) as db:
        require(pin(db,"probe","2022-01-01T03:00+00:00",earlier)==earlier and
                pin(db,"probe","2022-01-01T03:00+00:00",current)==earlier and
                pin(db,"probe","2022-01-01T03:15+00:00",current)==current,"W3 changed")
    full = read(current)
    old = legacy(max(versions,key=lambda k:versions[k]["n"]))
    joined = missing = 0
    for hour in range(4):
        data = get(f"/gomo/raw/traffic/year=2022/month=01/day=01/hour={hour:02d}/traffic-flume.csv")
        for row in csv.reader(io.StringIO(data.decode())):
            match = lookup(full,int(row[0]),madrid_minute(row[1]))
            require(match==(list(old[row[0]]) if row[0] in old else None),"Left join differs")
            joined += 1
            missing += match is None
    require(joined>0,"Empty join")
    # Explicitly exercise half-open bounds when legacy operating metadata is unknown.
    sid = int(next(iter(full["rows"])))
    full["operating"] = dict(records=[dict(sensor_id=sid,effective_from="2022-01-01T00:00Z",
                                            effective_until="2022-01-01T01:00Z",schedule=None)])
    require([lookup(full,sid,madrid_minute(t)) is not None for t in
             ("2021-12-31T23:45Z","2022-01-01T00:00Z","2022-01-01T01:00Z")]==[False,True,False],
             "Half-open bounds")
    passed("02-catalog",versions=versions,joined=joined,unmatched=missing,changed=0,w3_pinned=True)


if __name__=="__main__":
    main()
