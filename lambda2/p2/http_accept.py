"""Verify the two HTTP trials offline without promoting a reader or replacing a P6 audit."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import time

from lambda2.p6.accept import route
from lambda2.p6.review import BASE, read, lines
from .http_review import check, review

FIXED = "1797698443689728201"


def validate_recovery(outage, ids):
    check(outage["status"]=="PASS" and outage["http"]==503 and outage["empty_cache"] is True
          and outage["connections"]==2 and outage["ids"]==ids, "Recovery or forecast history")


def validate_reader(reader):
    check(reader["generation"]==5 and reader["connections"]==1 and reader["fast_reads"]>0 and
          reader["retries"]>=4 and reader["entries"]<=512 and reader["estimated_bytes"]<=8*1024**2
          and reader["packed_bytes"]<=32*1024**2, "Reader, publications or memory limits")


def verify(run):
    check(re.fullmatch("p6dh[a-z0-9]{1,5}",run), "Wrong trial")
    path = BASE/run
    check(path.resolve()==path, "Redirected trial")
    fixed = review(FIXED)
    before = read(path/"before.json")
    check(before==read(path/"after.json") and "interruptions.jsonl" in before["p7"],"Isolation")
    originals = read(BASE/"p6http"/(FIXED+"-isolation.json"))
    services = dict(originals["after"])
    services.pop("gomo-v2-p7e-wall.service")
    check(services==before["services"] and before["config"]==originals["config_sha"]
          and before["reader"]==originals["source"]["fast.py"], "Different baseline")
    check(before["driver"]==sha256(Path(__file__).with_name("http_drill.py").read_bytes()).hexdigest(),
          "Driver changed")
    advanced = route(run)
    disconnect = read(path/"disconnect.json")
    validate_recovery(disconnect,read(path/"init.json")["ids"])
    stats = read(path/"latency.json")["reader"]
    validate_reader(stats)
    replies = lines(path/"rehearsal-http.jsonl")
    check(replies and {r["generation"] for r in replies}=={0,1,2} and
          all(r["source"]==("v2" if r["generation"]==1 else "v1") for r in replies),"Wrong route")
    warm = all(row["met"] for row in advanced["warm"].values())
    evidence = read(path/"review.json")
    check(evidence["status"]==("PASS" if warm else "HOLD") and evidence["promote"] is False and
          evidence["details"]==advanced,"Inconsistent report")
    return dict(run=run, fixed_trial=FIXED, candidate_pass=fixed["candidate_pass"] and warm,
                fixed_requests=fixed["measured_requests"], replay_requests=180,
                continuous_requests=advanced["requests"], services=len(services), p7_unchanged=True,
                warm=advanced["warm"], cold_ms=advanced["cold_ms"], rollback_s=advanced["rollback_s"],
                gateway_p95_ms=advanced["gateway_p95_ms"], disconnect=disconnect, reader=before["reader"],
                current_endpoint_validated=False, replaces_p6_audit=False, promote=False, authority="V1")


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run")
    parser.add_argument("--save",action="store_true")
    args = parser.parse_args()
    report = verify(args.run)
    if args.save:
        path = BASE/"p6http"/f"{args.run}-{time.time_ns()}-accept.json"
        with path.open("x",encoding="utf8") as fp:
            json.dump(report,fp,indent=2,allow_nan=False)
        print(path)
    print(json.dumps(report,indent=2))
    if not report["candidate_pass"]:
        raise SystemExit(1)
