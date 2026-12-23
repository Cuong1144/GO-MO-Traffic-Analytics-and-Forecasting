"""Recover missing age measurements using the original broker log, without editing the live log."""
from .common import OUT,done,lines,check,require
from .live import running,oldest,ROUTES


def run():
    check()
    samples = lines(OUT/"m17.jsonl")
    require(samples and not any(r["lag"] for r in samples[-1]["partitions"]),"Wait for drain")
    wanted = [(d,r) for d in samples for r in d["partitions"] if "unknown_age" in r["alerts"]]
    # Also replay two distinct committed offsets on a single partition as a regression test.
    probe = [dict(topic=ROUTES["G01"].topic,partition=0,cursor=n,lag=1) for n in (0,1)]
    with running():
        times = oldest([r for d,r in wanted]+probe)
    require(all((p["topic"],0,p["cursor"]) in times for p in probe),"Missing cursor")
    recovered = []
    for d,r in wanted:
        stamp = times[r["topic"],r["partition"],r["cursor"]]
        age = d["at_ms"]-stamp
        require(stamp>0 and 0<=age<.8*r["retention_ms"],"Age or retention violation")
        recovered.append(dict(seq=d["seq"],branch=r["branch"],partition=r["partition"],
                              offset=r["cursor"],timestamp=stamp,age_ms=age))
    done("ages",observed_through=samples[-1]["seq"],distinct_cursors=2,recovered=recovered)


if __name__=="__main__":
    run()
