"""One private M07 scanner invocation. The parent owns the trial lock until the receipt is saved."""
import fcntl
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from uuid import uuid4
from .common import STATE,OUT,CLOCK,RUN,base,require,previous,safety,passed


def receipt_name(gen,t,index):
    return f"tick-{gen}-{t}-{index}"


def cycle(gen,t,api):
    invocations = []
    marks = {}
    for i in range(4):
        safety()
        api.checked()
        token = uuid4().hex
        receipt = receipt_name(gen,t,i)
        unit = f"gomo-v2-{RUN}-m07-{token}"
        if not (OUT/(receipt+".json")).exists():
            subprocess.run(["systemd-run","--collect","--quiet","--unit="+unit,"--on-active=2s",
            "--timer-property=AccuracySec=1s","--working-directory="+str(Path(__file__).resolve().parents[2]),
            "--setenv=WSL_DISTRO_NAME=GO-MO-P0","--setenv=P7_RUN="+RUN,"--setenv=P7_CLOCK="+CLOCK,
            "--property=CPUQuota=40%","--property=IOWeight=10","--property=MemoryMax=550M",
            "--property=RuntimeMaxSec=80","/bin/bash","lambda2/p7/run.sh","tick",str(i),token],
            check=True,timeout=15)
        deadline = time.monotonic()+95
        while not (OUT/(receipt+".json")).exists():
            safety()
            require(time.monotonic()<deadline,"Missing scheduled receipt "+unit)
            time.sleep(1)
        result = previous(receipt)
        require((result["gen"],result["start"],result["index"])==(gen,t,i) and
                result["invocation"] not in invocations,"Stale timer receipt")
        invocations.append(result["invocation"])
        for hour,mtime in result["markers"].items():
            require(marks.setdefault(int(hour),mtime)==mtime,"Replayed marker was replaced")
        api.checked()
    require(set(marks)=={t,t+60,t+120},"Incomplete scheduled cycle")
    return marks,invocations


def worker(index,token):
    from . import gates,intake
    from .batch import sources
    require(index in range(4) and re.fullmatch("[a-f0-9]{32}",token),"Timer arguments")
    invocation = os.getenv("INVOCATION_ID","")
    require(re.fullmatch("[a-f0-9]{32}",invocation),"Missing timer invocation")
    base.guard()
    safety()
    with (STATE/"run.lock").open("r") as parent,(STATE/"tick.lock").open("a") as lock:
        try:
            fcntl.flock(parent,fcntl.LOCK_SH|fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise ValueError("Parent trial already ended")
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        book = gates.ledger()
        gen,owners,frozen = book.read()
        t = previous("07-raw")["end"]
        require(gen==7 and owners["M07"]=="v2" and not frozen and not (OUT/"08-jobs.json").exists(),
                "Wrong M07 generation")
        receipt = receipt_name(gen,t,index)
        require(not (OUT/(receipt+".json")).exists(),"Duplicate receipt")
        if index:
            previous(receipt_name(gen,t,index-1))
        marks = intake.schedule(book,gen,t,sources(),tick=index)
        passed(receipt,index=index,invocation=invocation,gen=gen,start=t,markers=marks,token=token)


if __name__=="__main__":
    worker(int(sys.argv[1]),sys.argv[2])
