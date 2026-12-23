"""Read M17 sink checkpoints and the separate P4 serving, archive and registration phases."""
from contextlib import closing
import json

from M17 import monitor
from .common import STATE,G05,base,previous,save


def snapshot():
    fid = previous("01-resume")["forecast_id"]
    paths = {branch:STATE/(branch+".sqlite") for branch in ("G06","G07")}
    counters,report = monitor.local([G05,*paths.values()])
    report["forecast_id"]=fid
    report["partitions"]=[dict(branch=b,partition=p,**row) for (b,p),row in sorted(counters.items())]
    phases = {name:dict(status="waiting") for name in ("serving","archive","registration")}
    for branch,path in paths.items():
        if not path.is_file():
            continue
        with closing(base.ro(path)) as db:
            for row in db.execute("SELECT phase,started,finished,detail FROM p4_status WHERE fid=?",(fid,)):
                name,start,end,detail = row
                phases[name]=dict(status="done" if end else "waiting",started=start,finished=end,
                                  duration_ms=end-start if end else None,detail=detail)
            if branch=="G07":
                queue = db.execute("SELECT attempts,error,ready FROM registration WHERE fid=?",(fid,)).fetchone()
                if queue:
                    phases["registration"].update(dict(queue))
    report["phases"]=phases
    return report


if __name__=="__main__":
    result=snapshot()
    save("m17",result)
    print(json.dumps(result["phases"]))
