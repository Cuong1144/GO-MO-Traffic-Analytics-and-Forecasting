"""Windows admission for a new abbreviated rehearsal. No service changes."""
from hashlib import sha256
import json
from pathlib import Path
import re
import sys
from lambda2.p6.review import BASE,read
from .inventory import inventory
from .laptop import assemble
from .limits import require


def scope(run):
    folder = BASE/run
    require(re.fullmatch("p8s[1-9][0-9]{0,3}",run) and folder.resolve()==folder,"Wrong P8 run")
    return folder


def code():
    here = Path(__file__).resolve().parent
    files = ("worker.sh","run.sh","trial.py","transport.py","drill.py","workload.py","limits.py","preflight.py")
    return {k:sha256((here/k).read_bytes()).hexdigest() for k in files}


def inputs():
    d = assemble("p6sa2","p6sb2","p6sc1","p7s2")
    require(d["laptop"]=="PASS" and not d["pending"] and not d["promote"],"Laptop prerequisites")
    return dict(d,inventory=inventory(BASE,read(BASE/"cold.json")["files"]),code=code())


if __name__=="__main__":
    run, = sys.argv[1:]
    folder = scope(run)
    doc = inputs()
    folder.mkdir()
    with (folder/"host.json").open("x",encoding="utf8") as f:
        json.dump(dict(doc,run=run),f,indent=2,allow_nan=False)
    print(run,"8 gates PASS",doc["inventory"]["v1_verified"],"V1 files")
