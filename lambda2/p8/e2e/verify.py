"""Read-only cross-check of durable outputs after private servers have exited."""
from contextlib import closing
import json
import socket
import errno
from .common import (OUT,ROOT,WORK,STREAM,START,N,guard,check,prior,done,base,digest,
                     require,services,read)


def verify():
    check()
    if (OUT/"publication.json").exists():
        require(prior("publication")["fid"]==prior("10-api")["fid"]==prior("06-g07")["fid"],"HTTP evidence")
    else:
        ui = prior("11-ui")
        web = OUT/ui["web"]
        require(read(web/"browser.json")==ui["receipt"] and digest((web/"dashboard.png").read_bytes())
                ==ui["receipt"]["sha256"],"Browser evidence")
    ports = [28879,39092,39093]
    for port in ports:
        with socket.socket() as s:
            require(s.connect_ex(("127.0.0.1",port))==errno.ECONNREFUSED,"Temporary listener")
    offsets = [0]*3
    files = {}
    with closing(base.ro(WORK/"raw.sqlite")) as db:
        for path,count in db.execute("SELECT path,records FROM m17_archive WHERE stream=? ORDER BY rowid",(STREAM,)):
            guard()
            parent,name = path.rsplit("/",1)
            require(path.startswith(ROOT+"/raw/stream="+STREAM+"/") and ".." not in path,"Unexpected archive")
            proof = json.loads(base.get(parent+"/_"+name+".json"))
            part = proof["partition"]
            require(proof["offsets"]==list(range(offsets[part],offsets[part]+count)),"Gap in archive")
            blob = base.get(path+".jsonl")
            expect = b"".join(r[0]+b"\n" for r in db.execute(
                "SELECT raw FROM journal WHERE p=? AND off>=? AND off<? AND stream=? ORDER BY off",
                (part,offsets[part],offsets[part]+count,STREAM)))
            require(digest(blob)==proof["sha256"] and blob==expect and blob.count(b"\n")==count,"Raw mismatch")
            files[name] = proof["sha256"]
            offsets[part]+=count
    require(offsets==prior("02-raw")["offsets"] and sum(offsets)==180*N,"Archive size")
    clean = prior("07-clean")
    batch = prior("08-batch")
    for n in range(3):
        h = str(START+n*60)
        from datetime import datetime
        from zoneinfo import ZoneInfo
        label=datetime.fromtimestamp(int(h)*60,ZoneInfo("Europe/Madrid")).strftime("%H")
        folder = ROOT+"/clean/"+h
        meta = base.get(folder+"/manifest.json")
        doc = json.loads(meta)
        require(doc["file"]==folder+"/data/part.orc" and doc["stream"]==STREAM and
                digest(meta)==base.get(folder+"/_CLEAN_READY").decode()==clean["parts"][label] and
                digest(base.get(doc["file"]))==doc["sha"],"Clean")
        folder = ROOT+"/g08/"+h
        raw = base.get(folder+"/manifest.json")
        item = json.loads(raw)
        require(digest(raw)==doc["receipt"]==base.get(folder+"/_G08_RECEIPT").decode() and
                item["source"]==clean["links"][label] and item["keys"]==doc["rows"]==N*4 and
                digest(base.get(folder+"/data/w2.orc"))==item["raw"],"G08")
    doc = base.get(ROOT+"/m08/manifest.json")
    meta = json.loads(doc)
    require(meta["links"]==clean["links"] and meta["analytics_input_version"]==batch["version"] and
            set(meta["artifacts"])==set(batch["tables"]),"M08")
    for name,sha in meta["artifacts"].items():
        body = base.get(ROOT+"/m06/"+name+".json")
        require(digest(body)==sha and len(json.loads(body))==batch["tables"][name],"M06")
    for name,sha in meta["report_sha256"].items():
        require(digest(base.get(ROOT+"/m08/report/"+name))==sha,"Report")
    for period,sha in batch["markers"].items():
        folder = ROOT+"/m07/"+period
        marker = base.get(folder+"/manifest.json")
        require(digest(marker)==sha==base.get(folder+"/_M06_READY").decode()
                and json.loads(marker)["m08"]==digest(doc),"M07")
    done("12-verify",raw_files=len(files),offsets=offsets,files=files,tables=batch["tables"],
         markers=batch["markers"],closed_ports=ports,services=services())


if __name__=="__main__":
    verify()
