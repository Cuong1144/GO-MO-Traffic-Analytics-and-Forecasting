import socket
import re
import time
from .common import BASE,OUT,STATE,LOG,CLOCK,PORT,STREAM,read,services,require,passed,owner,RUN

with owner():
    require(not LOG.exists() and not (OUT/"00-preflight.json").exists(),"New trial required")
    checks = read(BASE/"p6d/non-t06.json")
    require(checks["status"]=="PASS" and len(checks["stages"])==7 and not checks["promote"],"Missing rehearsal")
    status = services()
    if re.fullmatch("p7s[0-9]+",RUN):
        from lambda2.p6.short import baseline
        require(CLOCK=="wall" and status["trial"]=="p6f","Expected a fresh laptop W1 run")
        stopped = read(BASE/"p6f/07-audit.json")
        require(stopped.get("finished") and stopped.get("t06_status")=="HOLD","Missing stopped T06")
        status["short_baseline"] = baseline()
    elif status["trial"]=="p6c":
        require(status["units"]=={k:{x:v[x] for x in ("ActiveState","MainPID","NRestarts")}
                for k,v in read(BASE/"p6d/isolation.json")["units"].items()},"Existing units changed")
    else:
        trial = status["trial"]
        require(all(u["ActiveState"]=="active" and int(u["MainPID"])>0 and u["NRestarts"]=="0"
                    for u in status["units"].values()),"Recovery incomplete")
        prior = "p6e" if trial=="p6f" else "p6c"
        before,after = [read(BASE/x/"before.json") for x in (prior,trial)]
        require(all(before[k]==after[k] for k in ("offsets","forecast","network","minute")),
                "Checkpoint changed on reboot")
        sample = read(BASE/trial/"progress.json")
        require(all("gomo-v2-"+k in sample["processes"] for k in ("p2-api","p6-m17",trial+"-live"))
                and time.time()-(BASE/trial/"progress.json").stat().st_mtime<100
                and sample.get("pending")==0 and len(sample["monitors"])==2,"Missing T06 telemetry")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",PORT))
    passed("00-preflight",**status,stream=STREAM,port=PORT,scope="private cohort",production=False,
           t06_accepted=False)
