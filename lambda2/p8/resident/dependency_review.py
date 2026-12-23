"""Index lexical references separately from observed runtime imports."""
import ast, json, hashlib
from pathlib import Path
from ..inventory import inventory
from ..limits import require
from .history_review import ROOT,read

def review():
    legacy=inventory(ROOT,read("cold.json")["files"])
    sources={}
    for file in Path("lambda2/p8").rglob("*"):
        if file.suffix not in {".py",".sh",".hql",".ps1"}:
            continue
        text=file.read_text(encoding="utf-8-sig")
        modules=set()
        if file.suffix==".py":
            for node in ast.walk(ast.parse(text)):
                if isinstance(node,ast.ImportFrom) and node.module:
                    modules.add(node.module)
                elif isinstance(node,ast.Import):
                    modules.update(alias.name for alias in node.names)
        deps=sorted(m for m in modules if m[0]=="M" and m[1:3].isdigit())
        refs={k:[n for n,s in enumerate(text.splitlines(),1) if k.lower() in s.lower()]
              for k in (*legacy["components"],"8767","p2-api","/opt/gomo","/mnt/d")}
        if deps or any(refs.values()):
            sources[file.as_posix()]=dict(imports=deps,references={k:v for k,v in refs.items() if v})
    trial,=[json.loads(s) for s in (ROOT/"p8-isolated.log").read_text(encoding="utf-8-sig").splitlines() if s.startswith("{")]
    package=read("p8-offline.json")
    require(trial["status"]=="PASS" and trial["network"]=="loopback" and not trial["workspace"]
            and trial["bundle"]==package["sha256"]==hashlib.sha256((ROOT/package["bundle"]).read_bytes()).hexdigest()
            and trial["kafka"]["delivery"]["acknowledged"]==8878,"Unverified offline package")
    for name,doc in read("p0/restore.json")["db"].items():
        digest=hashlib.sha256()
        with (ROOT/"p0"/name).open("rb") as f:
            for block in iter(lambda:f.read(1048576),b""):
                digest.update(block)
        require(digest.hexdigest()==doc["sha256"],"P0 drift "+name)
    return dict(legacy=legacy["components"],frozen_files=legacy["v1_verified"],p8=sources,isolated=trial,
                windows=read("p8-client-inventory.json"),clone=(ROOT/"p8-clone-inventory.log").read_text(encoding="utf-8-sig").splitlines(),
                production="HOLD",external_clients="UNKNOWN",retire=False)

if __name__=="__main__":
    result=review()
    (ROOT/"p8-dependency-review.json").write_text(json.dumps(result,indent=2),encoding="utf8")
    print(result["frozen_files"],len(result["p8"]),len(result["isolated"]["imports"]),result["production"])
