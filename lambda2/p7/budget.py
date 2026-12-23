"""Pace the extra replay outside write transactions. No signalling or changes to active trials."""
from pathlib import Path
import time


def available(now,pressure,progress,w1_done):
    if pressure>=5:
        return False
    if w1_done:
        return True
    # Leave the minute boundary and the publication of P7d entirely free of replay writes.
    tick = (now-progress["started"])%60
    return (10<=tick<=47 and 0<=now-progress["at"]<50 and progress["seconds"]<5
            and progress["minutes"]==1+int((now-progress["started"])//60) and not progress["errors"])


def yield_to_measurements():
    from .common import RUN,CLOCK,BASE,safety,read,require
    if RUN!="p7x" or CLOCK!="replay":
        return
    live = BASE/"p7d"
    deadline = time.monotonic()+180
    while True:
        safety()
        progress = read(live/"progress.json")
        done = (live/"02-w1.json").exists()
        pressure = float(Path("/proc/pressure/io").read_text().split("full avg10=")[1].split()[0])
        if available(time.time(),pressure,progress,done):
            return
        require(time.monotonic()<deadline,"Suspend replay until disk and active trial recover")
        time.sleep(2)
