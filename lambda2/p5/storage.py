from datetime import datetime, timezone
from hashlib import sha256
from contextlib import closing
import json
import pyarrow as pa
import pyarrow.orc as orc
from M09.common import MADRID
from M16.raw import store
from .common import STREAM, ROOT, OUT, base, require, digest, encoded

SNAP = "sqoop_daa556f2647ede7977bd2b0c"
CAT = json.loads((OUT.parent/"p2/02-catalog.json").read_bytes())["versions"][SNAP]


def utc(t):
    return datetime.fromtimestamp(t*60,timezone.utc)


def local(t):
    return utc(t).astimezone(MADRID)


def raw_rows(db,h):
    return db.execute("SELECT p,off,raw FROM journal WHERE stream=? AND hour=? AND archived=1 ORDER BY p,off",
                      (STREAM,local(h).strftime("%Y-%m-%dT%H")))


def fingerprint(h):
    hash_ = sha256()
    with closing(base.ro(base.STATE/"raw.sqlite")) as src:
        for p,n,row in raw_rows(src,h):
            hash_.update(f"{p}:{n}:".encode()+row+b"\n")
    return hash_.hexdigest()


def folder(stage,h):
    return f"{ROOT}/{stage}/stream={STREAM}/utc={h}"


def put(path,data):
    require(path.startswith(ROOT+"/") and ".." not in path,"Output scope")
    store(path,data)


def write_orc(path,table):
    buf = pa.BufferOutputStream()
    orc.write_table(table,buf,compression="snappy")
    payload = buf.getvalue().to_pybytes()
    put(path,payload)
    require(read_orc(path,digest(payload)).equals(table),"ORC mismatch")
    return digest(payload)


def read_orc(path,sha):
    data = base.get(path)
    require(digest(data)==sha,"Changed ORC")
    f = orc.ORCFile(pa.BufferReader(data))
    require(f.compression.upper()=="SNAPPY","Unexpected compression")
    return f.read()


def publish(stage,h,doc,marker):
    root = folder(stage,h)
    payload = encoded(doc)
    put(root+"/manifest.json",payload)
    put(root+"/"+marker,digest(payload).encode()+b"\n")
    return digest(payload)


def read(stage,h,marker):
    root = folder(stage,h)
    content = base.get(root+"/manifest.json")
    doc = json.loads(content)
    require(base.get(root+"/"+marker).strip()==digest(content).encode()
            and doc["stream"]==STREAM and doc["utc"]==[h,h+60]
            and doc["file"].startswith(root+"/") and ".." not in doc["file"],"Invalid release")
    return doc,read_orc(doc["file"],doc["sha256"])
