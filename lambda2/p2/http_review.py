"""Recompute isolated HTTP results on Windows. Never updates the P6 acceptance record."""
import argparse
from hashlib import sha256
import json
import math
from pathlib import Path
import time

from lambda2.p6.review import BASE, percentile, read

OUT = BASE / "p6http"
CASES = {"repeat/1":60, "repeat/2":120, "new_sensor/1":32, "rotate/2":64}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def compare(raw):
    summary = {}
    for case, n in CASES.items():
        mode, level = case.split("/")
        def sample(port, q):
            key = f"{mode}/{port}/{level}"
            values = raw[key]
            check(len(values)==n and all(math.isfinite(v) and v>0 for v in values), key)
            return percentile(values,q)
        v1, candidate = sample(8767,.99), sample(28771,.95)
        row = dict(n=n, v1_p99_ms=v1, candidate_p95_ms=candidate, passed=candidate<=v1)
        if level=="1":
            control = sample(18767,.95)
            row.update(control_p95_ms=control, reduction_pct=100*(1-candidate/control))
        summary[case] = row
    return summary


def review(stamp):
    check(stamp.isdecimal(), "Expected a numeric trial id")
    digests = {}
    def load(label):
        path = OUT/f"{stamp}-{label}.json"
        data = path.read_bytes()
        digests[path.name] = sha256(data).hexdigest()
        return json.loads(data)

    isolation = load("isolation")
    services = read(BASE/"p6f/start.json")["services"]
    expected = {name+".service":str(s["pid"]) for name,s in services.items()}
    current = isolation["before"]
    check(current==isolation["after"] and expected.items()<=current.items(), "Service change")
    for suffix in ("p6f-live","p6f-monitor","p6f-watch","p7e-wall","p2-api","p6-m17"):
        check(int(current[f"gomo-v2-{suffix}.service"])>0, "Missing process")
    for name in ("fast.py","fast_check.py","serve.py"):
        check(sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()==isolation["source"][name],name)
    parity = load("parity")
    check((parity["responses"],parity["streams"],parity["ids"],parity["other"])==(64,17,9,5),"Parity")
    pilot = read(BASE/"p6perf3/t07.json")["after"]["pilot"]
    runs = []
    requests = 1 + parity["responses"]
    for label in ("run1","run2"):
        run = load(label)
        check(run["candidate"]==28771 and run["authority"]=="V1" and
              run["control_changed"] is False and run["promote"] is False, "Unexpected route")
        stats = run["stats"]
        requests += sum(CASES.values())+1
        check(stats["connections"]==1 and stats["generation"]==2 and stats["pilot"]==pilot and
              stats["requests"]==requests, "Session or publication mismatch")
        rows = compare(run["raw"])
        failed = [case.replace("/", "/28771/") for case,row in rows.items() if not row["passed"]]
        check(run["status"]==("HOLD" if failed else "PASS") and
              run["above_v1_p99"]==failed, "Inconsistent results")
        runs.append(rows)
    return dict(trial=stamp, candidate=28771, authority="V1", promote=False, replaces_p6_audit=False,
                candidate_pass=all(row["passed"] for run in runs for row in run.values()),
                measured_requests=2*sum(CASES.values()), parity=parity, runs=runs, services=len(current),
                reads=requests, fast_reads=stats["fast_reads"], peak_kib=stats["peak_kib"], sha256=digests)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trial")
    parser.add_argument("--save", action="store_true")
    args = parser.parse_args()
    report = review(args.trial)
    if args.save:
        path = OUT/f"{args.trial}-{time.time_ns()}-review.json"
        with path.open("x", encoding="utf8") as f:
            json.dump(report, f, indent=2, allow_nan=False)
        print(path)
    else:
        print(json.dumps(report, indent=2, allow_nan=False))
    if not report["candidate_pass"]:
        raise SystemExit(1)
