"""Close the final 60 W1 minutes at the same watermark as the sealed G04 replay."""
from contextlib import closing
from M11 import store
from . import gates,serving
from .dashboard import Dashboard
from .common import base,V1,V2,SOURCE,ROWS,require,previous,owner,passed,safety,CLOCK,OUT
from . import timing
from .budget import yield_to_measurements

with owner():
    done = previous("02-w1")
    if CLOCK=="wall":
        passed("02-timing",**timing.w1(OUT,ROWS))
    with closing(base.ro(SOURCE)) as src,closing(store.connect(V1)) as a,closing(store.connect(V2)) as b, \
         closing(serving.connect("write")) as sql,Dashboard(gates.ledger()).opened() as api:
        head = api.probe(done["old"],True)[1]
        require(done["head"]<=head<=180 and gates.ledger().read()[0]==1,"Invalid resume")
        for db in (a,b):
            require([r[0] for r in db.execute("SELECT checksum FROM minute_batch ORDER BY revision")]==
                    [r["sha"] for r in ROWS[:head]],"Invalid history")
        with sql.cursor() as c:
            c.execute("SELECT checksum FROM minute_batch ORDER BY revision")
            require([r[0] for r in c.fetchall()]==[r["sha"] for r in ROWS[:head]],"SQL history")
        history = serving.restore_window(src,head)
        for i in range(head,180):
            safety()
            yield_to_measurements()
            serving.advance(src,a,b,sql,i,history)
            require(api.probe(done["old"],True)[1]==i+1 and not api.errors,"Head")
    passed("02-aligned",positions=ROWS[-1]["positions"],head=180,old=done["old"])
