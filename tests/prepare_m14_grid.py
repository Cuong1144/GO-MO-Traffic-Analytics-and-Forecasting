"""Register a bounded simulation before M13 publishes, in both M14 stores."""
import argparse
from contextlib import closing
import json
from pathlib import Path

from M00.stack import DB
from M11 import store
from M13.events import instant, checkpoint_ids


def prepare(stream, start, minutes, ids):
    first = int(start.timestamp())//60
    if (not stream.startswith("sim_") or first%15 or minutes<=0 or minutes%15
            or len(ids)!=len(set(ids)) or not ids):
        raise ValueError("Expected aligned simulation with distinct checkpoint IDs")
    for branch in ("G03","G04"):
        with closing(store.connect(DB[branch])) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM m14_clock WHERE stream=?", (stream,)).fetchone():
                raise ValueError("Stream already started")
            db.execute("INSERT INTO m14_grid VALUES(?,?,?,?)",
                       (stream,first,first+minutes,json.dumps(sorted(ids))))
            print(branch,stream,first,minutes,len(ids))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stream")
    parser.add_argument("start",type=instant)
    parser.add_argument("minutes",type=int)
    parser.add_argument("ids",type=Path)
    args=parser.parse_args()
    ids=json.loads(args.ids.read_bytes())
    if ids!=checkpoint_ids():
        raise ValueError("G01 profile differs from M13 checkpoint")
    prepare(args.stream,args.start,args.minutes,ids)

