"""G07 immutable WebHDFS writes and durable registration, independent of G06."""
from contextlib import closing
import json
import socket
import pyarrow as pa
from pyarrow import orc

from M09.common import digest,encoded
from M10 import batch,inputs
from M16.raw import store
from M17 import state
from . import wire,model
from .common import base,previous,require,DATABASE,owner,ROOT
from .clock import grid

reader = inputs.WebReads(base.LOCAL_ENDPOINT)


def paths(fid):
    parent = ROOT+"/forecast_id="+fid
    return parent+"/data",parent+"/manifest.json",parent+"/"+batch.READY


def stage():
    fid = previous("01-resume")["forecast_id"]
    location,manifest,ready = paths(fid)
    with owner("G07"),closing(wire.connect("G07")) as db:
        handle = model.load()
        doc,table = model.assemble(db,"G07",fid,handle)
        if not db.execute("SELECT 1 FROM registration WHERE fid=?",(fid,)).fetchone():
            started = state.now()
            buffer = pa.BufferOutputStream()
            orc.write_table(table,buffer,compression="snappy")
            data = buffer.getvalue().to_pybytes()
            info = batch.checked_orc(data,doc["identity"],handle.sensor_ids)
            meta = encoded(dict(doc,file=info,orc_location=location,hive_table=batch.table_name(DATABASE)))
            store(location+"/"+batch.FILE,data)
            store(manifest,meta)
            require(not reader.exists(ready),"Premature marker")
            with db:
                db.execute("INSERT INTO registration(fid,path,digest) VALUES(?,?,?)",(fid,manifest,digest(meta)))
                db.execute("INSERT INTO p4_status VALUES(?,?,?,?,?)",(fid,"archive",started,state.now(),manifest))
                db.execute("INSERT INTO p4_status VALUES(?,?,?,NULL,?)",(fid,"registration",state.now(),"pending"))
        return ready


def register(probe=False):
    fid = previous("01-resume")["forecast_id"]
    location,manifest,marker = paths(fid)
    with owner("G07"),closing(wire.connect("G07")) as db:
        handle = model.load()
        doc,table = model.assemble(db,"G07",fid,handle)
        saved = db.execute("SELECT path,digest,ready FROM registration WHERE fid=?",(fid,)).fetchone()
        require(saved and saved[0]==manifest,"Missing registration")
        content = reader.read(manifest)
        data = reader.read(location+"/"+batch.FILE)
        info = batch.checked_orc(data,doc["identity"],handle.sensor_ids)
        require(digest(content)==saved[1] and json.loads(content)==dict(doc,file=info,
                orc_location=location,hive_table=batch.table_name(DATABASE))
                and batch.forecast_table(data,doc["identity"],handle.sensor_ids).equals(table),"Archive drift")
        if not saved[2]:
            try:
                # Only the probe uses a closed endpoint. Do not change the live Hive service.
                if probe:
                    with socket.create_connection(("127.0.0.1",1),timeout=2):
                        raise AssertionError("Expected a closed port")
                batch.register(ROOT,DATABASE,location,fid)
                store(marker,(saved[1]+"\n").encode())
                require(reader.read(marker).strip()==saved[1].encode(),"Bad ready marker")
            except Exception as exc:
                with db:
                    db.execute("UPDATE registration SET attempts=attempts+1,error=? WHERE fid=?",(type(exc).__name__,fid))
                    db.execute("UPDATE p4_status SET detail=? WHERE phase='registration' AND fid=?",
                               ("waiting: "+type(exc).__name__,fid))
                if probe and isinstance(exc,ConnectionRefusedError):
                    require(not reader.exists(marker),"Marker during Hive outage")
                    return False
                raise
            now = state.now()
            with db:
                db.execute("UPDATE registration SET attempts=attempts+1,error=NULL,ready=? WHERE fid=?",(now,fid))
                db.execute("UPDATE p4_status SET finished=?,detail=? WHERE fid=? AND phase='registration'",
                           (now,marker,fid))
                db.execute("UPDATE m16_release SET done=1 WHERE branch='G07' AND id=?",(fid,))
                db.execute("UPDATE m17_sink SET stream=?,stamp=?,finished=? WHERE branch='G07' AND id=?",
                           (doc["identity"]["stream_id"],state.millis(grid(doc["identity"])["origin"])//1000,now,fid))
        require(reader.read(marker).strip()==saved[1].encode(),"Marker lost")
        return True
