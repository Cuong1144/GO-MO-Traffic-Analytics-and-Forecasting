"""Full W2 parity against V1 persisted M14 samples and the original M17 per-slot digest."""
from collections import defaultdict
from contextlib import closing
from itertools import groupby
import json
from pathlib import Path
from M13.events import encode
from M14.windows import quarter
from . import contract as w
from .archive import CLEAN
from .common import base, owner, previous, require, passed


def main():
    previous("03-contract")
    stream = base.OLD
    source = Path(base.stack.DB["G04"])
    with closing(base.ro(source)) as old,closing(base.ro(CLEAN)) as src:
        frames = old.execute("""SELECT stamp,version FROM m17_span WHERE branch='G04'
             AND stream=? AND finished IS NOT NULL ORDER BY stamp""",(stream,)).fetchall()
        require(len(frames)==12,"Missing V1 spans")
        checks = []
        for stamp,version in frames:
            start = stamp//60
            inputs = defaultdict(list)
            for sid,body in src.execute("SELECT sid,body FROM clean WHERE t>=? AND t<? ORDER BY t,sid",
                                        (start,start+15)):
                inputs[sid].append(json.loads(body))
            truth = old.execute("""SELECT * FROM m14_sample WHERE branch='G04' AND stream=? AND start=?
                                   ORDER BY sid,step,minute""",(stream,start))
            hashes,extended = [],[]
            for sid,rows in groupby(truth,lambda r:r["sid"]):
                expected = quarter(stream,start,list(rows),0)
                doc = w.build(stream,sid,start,1,inputs.pop(sid))
                body,key = encode(doc),str(sid).encode()
                legacy = w.g05(body,key)
                require(encode(legacy)==encode(expected) and w.g08(body,key)==doc,("W2 difference",sid,start))
                hashes.append(legacy["event_id"])
                extended.append(doc["event_id"])
            require(len(hashes)==4439 and not inputs and w.digest(hashes)==version,("V1 digest",start))
            checks.append(dict(t=start,keys=len(hashes),v1=version,v2=w.digest(extended)))
            print("Matched W2",start)
        passed("04-history",frames=checks,keys=sum(r["keys"] for r in checks),different=0)


if __name__=="__main__":
    with owner("check"):
        main()
