"""Regenerate the five-run V2 benchmark offline. No WSL, HTTP, or live jobs."""
import argparse
import csv
import io
import json
import sys
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from tests.cleanlab import audit

RUNS = ("e2e8905", "e2e7325", "e2e8379", "e2e1080", "e2e4355")
CUTS = ("baseline", "03-g01", "04-speed", "06-g07", "schedule", "sealed")
PHASES = ("raw_s", "speed_s", "forecast_archive_s", "batch_phase_s", "publish_verify_s")
LABELS = ("Đến G01", "Đến W1/W2", "Đến G07", "Đến lịch M07", "Đến xác minh cuối")
COLORS = ("#163752", "#296692", "#428b82", "#cd642d", "#9bacc1")


def measure(folder):
    m = audit.simulation(folder, verify_recovery=True)
    def read(name):
        return json.loads((folder / (name + ".json")).read_bytes())

    stream = read("sealed")["stream"]
    def receipt(name):
        doc = read(name)
        audit.require(doc["run"] == folder.name and doc["stream"] == stream
                      and doc["status"] == "PASS", name)
        return doc

    report = receipt("01-m13")["report"]
    audit.require(report["stream_id"] == stream and report["first"] == "2022-01-10T09:00:00+00:00"
                  and report["last"] == "2022-01-10T11:59:00+00:00", "simulation window")
    axis, speed, sinks, api = map(receipt, ("axis", "04-speed", "05-sinks", "10-api"))
    audit.require(len(axis["ids"]) == len(set(axis["ids"])) == 4439
                  and axis["checkpoint"] == sinks["checkpoint"]
                  and speed["frames"] == sinks["frames"] and len(set(speed["frames"])) == 12
                  and speed["keys"] == m["records"] and speed["minutes"] == 180
                  and speed["w2"] == receipt("07-clean")["keys"] == receipt("06-g07")["rows"] == 53268
                  and sinks["coverage"] == 1 and sum(sinks["forecast_offsets"]) == 28
                  and m["windows"] == {"G03":180,"G04":12,"G05":12}
                  and api["reads"] == 30 and m["raw_files"] == 88, "incompatible workload")
    stamps = [receipt(name)["at"] for name in CUTS]
    durations = [b-a for a, b in zip(stamps, stamps[1:])]
    audit.require(min(durations) > 0, "invalid timeline")
    elapsed = stamps[-1] - stamps[0]
    ticks = [json.loads(line) for line in (folder/"ticks.jsonl").read_bytes().splitlines()]
    audit.require([t["state"] for t in ticks] == ["running", "published", "verified"]
                  and all(t["unit"] == receipt("schedule")["unit"] for t in ticks)
                  and stamps[3] <= ticks[0]["at"] < ticks[1]["at"] <= ticks[2]["at"] <= stamps[-1],
                  "invalid batch clock")
    raw = receipt("02-raw")["offsets"]
    audit.require(raw == receipt("12-verify")["offsets"] == [272700,272700,253620]
                  and sum(raw) == m["records"], "raw")
    row = dict(run=folder.name, stream=stream, sensors=len(axis["ids"]), records=m["records"],
               elapsed_s=elapsed, records_s=m["records"]/elapsed, replay_x=10800/elapsed,
               **dict(zip(PHASES,durations)), batch_running_s=ticks[1]["at"]-ticks[0]["at"],
               w1_p95_ms=1000*speed["w1_p95_s"], inference_ms=sinks["inference_ms"],
               forecasts=m["points"], api_reads=api["reads"], api_p95_ms=m["api_p95_ms"],
               m17_s=m["duration_s"], samples=m["samples"], during_batch=m["samples_in_batch"],
               max_gap_ms=m["max_gap_ms"], peak_lag=m["peak_group_lag"], end_lag=m["final_lag"],
               recovered_ages=m["ages_recovered"], jobs=m["m07_jobs"], matched_hours=m["matches"],
               raw_p0=raw[0], raw_p1=raw[1], raw_p2=raw[2],
               api_process_peak_mib=api["stats"]["peak_kib"]/1024, checkpoint=axis["checkpoint"])
    return row, axis["ids"]


def chart(rows):
    out = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1120 540" role="img" aria-labelledby="title desc">',
           '<title id="title">GO-MO V2 · Thời gian theo mốc xử lý</title>',
           '<desc id="desc">Năm lượt mô phỏng, mỗi lượt 799.020 bản ghi. Các đoạn đo khoảng cách giữa hai biên nhận liên tiếp được chọn.</desc>',
           '<rect width="1120" height="540" rx="16" fill="#f4f7fa"/>',
           '<g font-family="Segoe UI,Arial,sans-serif" fill="#163752">']
    def label(x,y,text,size=18,weight=400,anchor="start"):
        out.append(f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" text-anchor="{anchor}">{text}</text>')
    label(36,45,"GO-MO   /   LAMBDA V2                                     799.020 BẢN GHI MỖI LƯỢT",16,700)
    label(36,93,"Thời gian từ mốc đầu đến khi xác minh xong",32,700)
    for x,c,title in zip((36,206,406,580,805),COLORS,LABELS):
        out.append(f'<rect x="{x}" y="127" width="16" height="16" rx="3" fill="{c}"/>')
        label(x+25,142,title)
    scale = 870/1200
    for i in range(0,1201,200):
        x=160+i*scale
        out.append(f'<path d="M{x} 169V456" stroke="#ced9e2"/>')
        label(x,480,str(i),16,400,"middle")
    for i,r in enumerate(rows):
        y = 181+58*i
        label(36,y+23,r["run"],19,600)
        x = 160
        for key,c in zip(PHASES,COLORS):
            w = r[key]*scale
            out.append(f'<rect x="{x:.2f}" y="{y}" width="{w:.2f}" height="32" fill="{c}"><title>{r[key]:.1f} s</title></rect>')
            x+=w
        label(round(x)+10,y+23,f'{r["elapsed_s"]:.1f} s'.replace('.',','),18,700)
    med = str(round(median(r["elapsed_s"] for r in rows),1)).replace(".",",")
    label(36,519,f"Trung vị {med} giây   ·   Các đoạn tính theo thời điểm ghi biên nhận, gồm cả thời gian chờ.",17)
    return "\n".join(out+["</g></svg>",""])


def build():
    missing = [r for r in RUNS if not (ROOT/"tests/runtime/lab"/r/"sealed.json").is_file()]
    if missing:
        raise SystemExit("Missing local receipts under tests/runtime/lab: " + ", ".join(missing))
    results = [measure(ROOT/"tests/runtime/lab"/run) for run in RUNS]
    rows = [r for r,_ in results]
    audit.require(all(ids == results[0][1] for _,ids in results)
                  and len({r["checkpoint"] for r in rows}) == 1, "axis drift")
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({k:round(v,6) if isinstance(v,float) else v for k,v in row.items()})
    return rows, {"runs.csv":buf.getvalue(), "timings.svg":chart(rows)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Refresh only the CSV and SVG")
    args = parser.parse_args()
    rows, outputs = build()
    dest = ROOT/"benchmarks"
    if args.write:
        dest.mkdir(exist_ok=True)
    for name, data in outputs.items():
        f = dest/name
        if args.write:
            f.write_bytes(data.encode("utf8"))
        else:
            audit.require(f.read_text(encoding="utf8") == data, f"outdated {name}")
    print("PASS",len(rows),"runs")
    for k in ("elapsed_s","records_s","replay_x","api_p95_ms","batch_running_s","w1_p95_ms","inference_ms",*PHASES):
        values=[r[k] for r in rows]
        print(k,*(round(v,3) for v in (min(values),median(values),max(values))))
