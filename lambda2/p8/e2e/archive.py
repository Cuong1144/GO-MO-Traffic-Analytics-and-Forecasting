"""G07 creates only the new stream's HDFS and external Hive partition."""
from contextlib import closing
import json
import time
import pyarrow as pa
import pyarrow.orc as orc
from M10 import batch
from M11 import store
from M16 import forecast,raw
from M05.clean import hive
from .common import (ROOT,STREAM,WORK,TAG,p4,prior,check,done,base,require,digest,encoded)

DATABASE = "gomo_"+TAG


def put(path,data):
    require(path.startswith(ROOT+"/") and ".." not in path,"Archive scope")
    raw.store(path,data)


def run():
    check()
    started = time.monotonic()
    fid = prior("05-sinks")["fid"]
    model = p4.predictor()
    parent = ROOT+"/forecast/forecast_id="+fid
    loc = parent+"/data"
    with closing(store.connect(WORK/"sinks.sqlite")) as db:
        doc,table = forecast.assemble(db,"G07",fid,model)
        require(doc["identity"]["stream_id"]==STREAM and digest(encoded(doc["identity"]))==fid,"Identity")
        buf = pa.BufferOutputStream()
        orc.write_table(table,buf,compression="snappy")
        data = buf.getvalue().to_pybytes()
        meta = encoded(dict(doc,file=batch.checked_orc(data,doc["identity"],model.sensor_ids),
                            orc_location=loc,hive_table=batch.table_name(DATABASE)))
        put(loc+"/"+batch.FILE,data)
        put(parent+"/manifest.json",meta)
        require(batch.forecast_table(base.get(loc+"/"+batch.FILE),doc["identity"],model.sensor_ids).equals(table),
                "ORC readback")
        print("G07 ORC",table.num_rows)
        batch.register(ROOT+"/forecast",DATABASE,loc,fid)
        query = f"SELECT * FROM {batch.table_name(DATABASE)} WHERE forecast_id='{fid}';"
        grid = hive(query).splitlines()
        require(len(grid)==table.num_rows and all(row.split("\t")[-1]==fid for row in grid),"Hive grid")
        marker = parent+"/"+batch.READY
        put(marker,(digest(meta)+"\n").encode())
        require(base.get(marker).strip().decode()==digest(base.get(parent+"/manifest.json")),"Marker")
        with db:
            db.execute("UPDATE m16_release SET done=1 WHERE branch='G07' AND id=?",(fid,))
            db.execute("""UPDATE m17_sink SET stream=?,stamp=(SELECT stamp FROM m17_sink WHERE
                       branch='G06' AND id=?),finished=?,work_ms=? WHERE branch='G07' AND id=?""",
                       (STREAM,fid,int(time.time()*1000),(time.monotonic()-started)*1000,fid))
        done("06-g07",fid=fid,hive=batch.table_name(DATABASE),rows=len(grid),marker=marker,sha=digest(meta))


if __name__=="__main__":
    run()
