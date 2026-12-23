"""Independent checks after p7a. Uses a private ledger copy and a separate HDFS subtree."""
from contextlib import closing
import json
from M10 import batch
from lambda2.p4.model import load
from .common import (RUN,STATE,BASE,STREAM,base,read,require,owner,passed,services,
                     digest,encoded,CLOCK,ROOT,safety)
from .forecast import outputs
from .archive import independent_archive
from .batch import sources
from .intake import schedule
from .ledger import Ledger
from .history_check import read_control,compare_hour


def verify():
    require(RUN=="p7proof" and CLOCK=="replay","Private rehearsal only")
    status = services()
    old = BASE/"p7a"
    saved = read(old/"03-forecast.json")
    prior = read(old/"04-archive.json")
    ids = []
    for t,doc,legacy,table in outputs():
        ids.append(doc["forecast_id"])
    require(ids==saved["ids"] and ids[-1]==prior["forecast_id"],"Release drift")
    parts = (STATE/"g07-parts.jsonl").read_bytes().splitlines()
    reader = load()
    denied = []
    for name,bad in (("missing",parts[:-1]),("duplicate_instead_of_last",parts[:-1]+parts[1:2])):
        try:
            independent_archive(doc,bad,reader)
        except ValueError:
            denied.append(name)
    require(len(denied)==2,"Incomplete G07 accepted")
    content = independent_archive(doc,parts,reader)
    archived = prior["marker"].rsplit("/",1)[0]+"/data/"+batch.FILE
    require(digest(content)==prior["sha"] and base.get(archived)==content,"Archive readback")
    batch.checked_orc(content,doc["identity"],reader.sensor_ids)
    passed("01-archive",ids=ids,parts=27,duplicate_ignored=True,reordered=True,denied=denied,
           rows=table.num_rows,sha=digest(content),hdfs=archived)
    safety()
    book = Ledger(STATE/"proof.sqlite",STREAM,CLOCK)
    with closing(base.ro(STATE.parent/"p7a/publication.sqlite")) as src,closing(book.connect()) as dst:
        src.backup(dst)
    gen,owners,_ = book.read()
    require(gen==7 and set(owners.values())=={"v2"},"Sealed cut")
    t = read(old/"07-raw.json")["end"]
    data = sources()
    marks = schedule(book,gen,t,data)
    again = schedule(Ledger(STATE/"proof.sqlite",STREAM,CLOCK),gen,t,data)
    require(again==marks and len(marks)==3,"M07 restart replay")
    passed("02-scanner",markers=marks,root=ROOT,reopened=True,missing=0)
    day = BASE/"p7day"
    report,_ = read_control(day)
    control = [compare_hour(day,report,h) for h in range(report["start"],report["end"],60)]
    require(len({x["sha"] for x in control})==24 and sum(x["rows"] for x in control)==report["rows"],
            "Incomplete historical control")
    require(services()==status,"Service drift")
    passed("03-check",control=control,rows=report["rows"],services=len(status["v1"]),
           promote=False,elapsed_24h=False)


if __name__=="__main__":
    with owner():
        verify()
