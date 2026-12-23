"""Cross-check the three history rehearsal receipts without starting WSL."""
import json
from pathlib import Path
from lambda2.p7.history_check import read_control
from ..limits import require

ROOT=Path("tests/runtime/lambda2_a18")

def read(name):
    return json.loads((ROOT/name).read_text(encoding="utf-8-sig"))

def record(name,prefix):
    lines=(ROOT/name).read_text(encoding="utf-8-sig").splitlines()
    require(not any("Traceback" in line for line in lines),"Trial failed")
    item,=[json.loads(line[len(prefix):]) for line in lines if line.startswith(prefix)]
    return item

def review():
    source,_=read_control(ROOT/"p7day")
    replay=record("p8-history-replay.log","PASS ")
    switch=record("p8-history-switch.log","SWITCH ")
    archive=record("p8-history-archive.log","ARCHIVE ")
    require(archive["fid"]==replay["fid"] and archive["rows"]==53268 and archive["different"]==0
            and archive["marker"]==f'/gomo/v2/p8history_{replay["fid"][:16]}/forecast/forecast_id={replay["fid"]}/_FORECAST_READY',
            "G07 archive mismatch")
    ui=read("p8-history-ui.json")
    after=read("p8-history-after.json")
    before=read("p8-reboot.json")
    require(all(before[k]==after[k] for k in ("forecast","queue","run","runtime")) and
            all(u["ActiveState"]=="active" for u in after["units"].values()),"Resident changed")
    require(source["source"]==replay["source"] and source["sensors"]*12==sum(replay["raw"])
            and sum(replay["raw"])-replay["outside"]+replay["missing"]==sum(replay["w2_offsets"])==53268
            and sum(replay["forecast_offsets"])==28 and replay["coverage"]>=.8,"Data mismatch")
    require(ui["fid"]==replay["fid"]!=after["forecast"] and ui["stream"]==replay["stream"]
            and len(ui["rows"])==12 and replay["grid"]==53268,"Display drift")
    ports=[28884,28885,28880,28885,28884]
    require([s["port"] for s in switch["stages"]]==ports and switch["rollback"]=="V1 clone"
            and all(s["reads"]>=5 and s["fid"]==(after["forecast"] if s["port"]==28880 else ui["fid"])
                    for s in switch["stages"])
            and switch["reads"]>=sum(s["reads"] for s in switch["stages"]),"Routing")
    return dict(status="PASS",scope="historical forecast and isolated HTTP readers",production="HOLD",
                history=replay,traffic=switch,archive=archive,retained=after["forecast"])

if __name__=="__main__":
    result=review()
    (ROOT/"p8-history-audit.json").write_text(json.dumps(result,indent=2),encoding="utf8")
    print(result["status"],result["scope"],result["production"])
