"""Additional P2 checks against temporary databases, without injecting faults into V1."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from M11 import store
from . import history, catalog, sync
from .common import STATE, SOURCE, V1, guard, require, passed, ro
from .serve import Reader


def rejects(f,*args):
    try:
        f(*args)
    except ValueError:
        return
    raise AssertionError("Unexpected acceptance")


def check():
    guard()
    with TemporaryDirectory(dir=STATE) as d:
        local = Path(d)/"test.sqlite"
        history.copy_db(SOURCE,local)
        with closing(store.connect(local)) as db, closing(ro(V1)) as ref:
            initial = sync.cut(db)
            with patch.object(history,"inventory",return_value={}):
                final,_,_ = sync.catch_up(db,initial,{},dict(loaded=[],matched=[]))
                require(final==sync.cut(ref) and final["revision"]>initial["revision"],"V1 catch-up")
                for table in ("minute_batch","observation","observed_total","w3_progress","forecast_release"):
                    sql = sync.select(table)[0]
                    require(all(tuple(a)==tuple(b) for a,b in zip(db.execute(sql),ref.execute(sql),strict=True)),table)
                rejects(sync.catch_up,db,final,{"removed":123},{})
            with patch.object(history,"inventory",return_value={"test":1}):
                with patch.object(history,"load_hdfs",return_value=dict(loaded=["test"],matched=[])) as load:
                    _,_,result = sync.catch_up(db,final,{},dict(loaded=[],matched=[]))
                    load.assert_called_once_with(db,{"test":1})
                    require(result["loaded"]==["test"],"HDFS addition skipped")
            history.claim(db,"test","minute","kafka")
            rejects(history.claim,db,"test","minute","hdfs")
            rejects(catalog.pin,db,"test","2022-01-01T02:14+00:00","b"*64)
            for stamp,v in (("2022-01-01T10:00+01:00","a"),("2022-01-01T09:00+00:00","b")):
                require(catalog.pin(db,"test",stamp,v*64)=="a"*64,"Pin follows local time")
            rejects(Reader(None).execute,"DELETE FROM observation")
    passed("regression",old=initial["revision"],new=final["revision"],tables=5,
           simulated_marker_changes=True,ownership=True,pin=True,read_only=True)


if __name__=="__main__":
    check()
