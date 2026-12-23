"""Read-only calculators for evidence collected separately on the clone."""
import argparse
import json
from .limits import require,number,recovery,observation,expiry
from .performance import trial,compare
from .prepare import BASE


def budget(doc):
    require(doc["mode"]=="offline" and number(doc["measured_at"]) and number(doc["checkpoint"])
            and abs(doc["measured_at"]-doc["checkpoint"])<=30,"measurement timestamp")
    expected = [(f"{port}/G{i:02}",p) for port,n in ((8767,7),(18767,8))
                for i in range(1,n+1) for p in range(3)]
    return recovery(doc["rows"],expected,pause_s=doc["pause_s"],restart_s=doc["restart_s"],
                    reserve_s=doc["reserve_s"])


def evaluate(action,folder):
    root = BASE/"p8prep"
    require(folder.isascii() and all(c.isalnum() or c in "_-" for c in folder)
            and 0<len(folder)<90,"invalid case name")
    case = root/folder
    require(case.resolve()==case and case.is_dir(),"expected a local case")
    def read(file):
        path = case/file
        require(path.resolve()==path and path.is_relative_to(case) and path.is_file(),"missing input")
        return json.loads(path.read_bytes())
    if action=="compare":
        settings = read("settings.json")
        return compare(trial("before",read),trial("after",read),(settings["before"],settings["after"]))
    if action=="budget":
        return budget(read("recovery.json"))
    if action=="expiry":
        doc = read("expiry.json")
        return expiry(doc["rows"],doc["stream"],doc["at"])
    if action=="week":
        doc = read("week.json")
        return observation(doc["cut"],doc["samples"],doc["max_gap_s"])
    raise ValueError("unknown action")


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("week","budget","compare","expiry"))
    parser.add_argument("case")
    args = parser.parse_args()
    try:
        result = evaluate(args.action,args.case)
        print(json.dumps(dict(result=result,retire=False,promote=False),indent=2,allow_nan=False))
    except (ValueError,OSError,TypeError,KeyError,IndexError,OverflowError) as exc:
        parser.exit(2,"HOLD "+str(exc)+"\n")
