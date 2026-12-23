"""Recompute laptop metrics from raw samples. Never authorizes a production cut."""
from math import isfinite
from .review import percentile


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def verify(mode, rows, ref, probes, start, end, keys):
    require(mode in ("hour","day"),"Unknown profile")
    hour = mode=="hour"
    size = 225 if hour else 1440
    require(len(ref)==180 and len(rows)==size and keys==size*4439,"Incomplete axis")
    offsets = {k:0 for k in "012"}
    for i,r in enumerate(rows):
        src = ref[i%180]
        for k in offsets:
            offsets[k] = (i//180)*ref[-1]["positions"][k]+src["positions"][k]
        require(r["i"]==i and r["t"]==ref[0]["t"]+i and r["sha"]==src["sha"] and
                r["unique"]==4439 and r["raw"]==src["raw"] and r["positions"]==offsets,"Minute or offset drift")
        require(("w2" in r)==(i%15==14) and ("fid" in r)==(i>=179 and i%15==14),"Broken cadence")
        require(all(isfinite(r[k]) and r[k]>=0 for k in ("w1_s","from_boundary_s")),"Invalid latency")
        if i:
            require(rows[i-1]["at"]<r["at"],"Non-monotone samples")
    total = sum(r["raw"] for r in rows)
    require(total==sum(offsets.values()),"Raw count")
    if not hour:
        require(len({r["day"] for r in rows})==2 and total==6427672,"Day boundary or raw count")
    measured = rows[165:] if hour else rows
    forecasts = [r for r in measured if "fid" in r]
    require(len(forecasts)==len({r["fid"] for r in forecasts})==(4 if hour else 85),"Forecast coverage")
    times = [r["g06_s"] for r in forecasts]
    require(all(0<x<3600 for x in times),"Invalid forecast time")
    require(probes and all(r["positions"]==45 and r["peak_lag"]==0 for r in probes),"Incomplete monitors")
    gaps = [b["at"]-a["at"] for a,b in zip(probes,probes[1:])]
    duration = end-start
    w1 = percentile([r["w1_s"] for r in measured])
    if hour:
        require(3600<=duration<3640 and probes[0]["at"]<=start and probes[-1]["at"]>=end
                and all(0<x<=60 for x in gaps),"Wall clock gap")
        require(all(0<=r["at"]-start-i*60<40 for i,r in enumerate(measured)),"Missed minute")
        require(w1<5 and max(times)<15,"W1 or forecast latency")
    return dict(profile=mode,minutes=size,measured=len(measured),wall_s=duration,raw=total,keys=keys,
                w2=len(measured)//15,forecasts=len(times),w1_p95_s=w1,g06_p95_s=percentile(times),
                g06_max_s=max(times),boundary_p95_s=percentile([r["from_boundary_s"] for r in measured]),
                g06_samples_s=times if hour else [],peak_rss_kib=max(r["peak_kib"] for r in rows),
                monitor_samples=len(probes),max_monitor_gap_s=max(gaps,default=0),positions=45,
                elapsed_24h=False,promote=False,authority="V1")
