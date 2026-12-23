"""Lifecycle of the run-specific M07 transient systemd timer, including cleanup."""
import os
import subprocess
import time
from .common import OUT,RUN,prior,check,guard,done,require
from .timer import UNIT

TIMER = UNIT+".timer"


def properties():
    out = subprocess.check_output(["systemctl","show",TIMER,
        "-p","ActiveState,Unit,LastTriggerUSec,Transient,TimersMonotonic"],text=True)
    return dict(s.split("=",1) for s in out.splitlines() if "=" in s)


def run():
    check()
    prior("cluster")
    require(not (OUT/"schedule.json").exists(),"Already verified")
    fault = os.environ.get("E2E_TRIAL_FAULT","none")
    require(fault in ("none","after-marker"),"Invalid test mode")
    command = ["systemd-run","--quiet","--collect","--unit="+UNIT,
               "--on-active=2s","--on-unit-inactive=8s","--timer-property=AccuracySec=1s",
               "--working-directory="+os.environ["P2_PROJECT"],"--setenv=WSL_DISTRO_NAME=GO-MO-P0",
               "--setenv=E2E_TRIAL_FAULT="+fault,"-p","CPUQuota=125%","-p","MemoryMax=2400M",
               "-p","MemorySwapMax=0","-p","IOWeight=10","-p","Nice=12","-p","RuntimeMaxSec=600",
               "/bin/bash","lambda2/p8/e2e/run.sh",RUN,"timer"]
    subprocess.run(command,check=True)
    try:
        start = properties()
        require(start["Transient"]=="yes" and start["ActiveState"]=="active" and
                start["Unit"]==UNIT+".service","Unexpected timer")
        print("Timer armed",start)
        deadline = time.monotonic()+750
        while not (OUT/"schedule.json").exists():
            guard()
            require(time.monotonic()<deadline,"Timeout")
            time.sleep(2)
        final = properties()
        require(prior("schedule")["unit"]==UNIT and final["LastTriggerUSec"],"No timer release")
    finally:
        subprocess.run(["systemctl","stop",TIMER],check=True)
    require(subprocess.run(["systemctl","is-active","--quiet",TIMER]).returncode in (3,4),"Timer still running")
    done("clock",before=start,after=final,removed=True)


if __name__=="__main__":
    run()
