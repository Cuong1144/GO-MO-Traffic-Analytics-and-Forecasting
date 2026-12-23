"""Separate data-equivalence receipt. Never grants a cutover or replaces P0."""
from pathlib import Path
from collections import Counter
import json,hashlib
base=Path("tests/runtime/lambda2_a18")
def read(key):
    return json.loads((base/(key+".json")).read_text(encoding="utf-8-sig"))
def require(ok,label):
    if not ok: raise ValueError(label)

def review():
    disk=Path("M00/runtime/wsl/ext4.vhdx")
    source=read("cold")
    scan=read("p8-sector-map")
    require(scan["p0_sha256"]==source["sha256"] and len(source["files"])==248,"Cold image")
    require(all(hashlib.sha256(Path(p).read_bytes()).hexdigest()==v for p,v in source["files"].items()),"Original files")
    require((disk.stat().st_size,disk.stat().st_mtime_ns)==(scan["current_size"],scan["mtime_ns"]),"New image version")
    with disk.open("rb") as f:
        require(hashlib.file_digest(f,"sha256").hexdigest()==scan["current_sha256"],"Image digest")
    m=read("p8-ext4-map")
    recovered=read("p8-post-map")
    journal=read("p8-journal-check")
    require(journal["rc"]==journal["orphans"]==journal["journal_start"]==0,"Recovery")
    require(recovered["p0"]["counts"]==recovered["current"]["counts"],"Service directories")
    rows=[]
    for index in scan["changed_bat"]:
        logical=index-index//4097
        members=[n for n in scan["blocks"] if n//256==logical]
        counts=Counter()
        for n in members:
            for phase in ("current","p0"):
                (role,ino,path),=m[phase]["roles"][str(n)]
                require(role in {"superblock","groups","inode-table","journal","block-bitmap",
                                 "directory","inode-bitmap","extent-index"},"Unexpected payload")
                if phase=="current":counts[role]+=1
        require(members,"Empty block")
        rows.append(dict(bat=index,logical_MiB=logical,ext4_blocks=len(members),roles=counts,
                         matching_after_replay=sum(n not in journal["remaining"] for n in members)))
    require(len(rows)==42 and sum(r["ext4_blocks"] for r in rows)==len(scan["blocks"])==805,"Missing blocks")
    current=recovered["current"]
    paths=[]
    for phase in recovered.values():
        for entry in phase["changed"].values():
            path=entry["path"]
            require(not path.startswith(("/var/lib/gomo","/var/lib/mysql","/opt/gomo","[")),"Service inode")
            if set(entry["fields"])-{8,124,128,140}:
                require(path in ("/","/init","/etc","/var/cache/ldconfig") or path.startswith(("/etc/","/var/cache/ldconfig/")),"System files")
                if phase is current:paths.append(path)
    db=read("p8-business-compare")
    pages=read("p8-sqlite-pages")
    require(set(pages)==set(db["databases"])==set(read("p0/restore")["db"]),"DB scope")
    for name,entry in db["databases"].items():
        require(not entry["changed_tables"] and entry["sha256"]==pages[name]["digest"] and
                pages[name]["different"]==1 and pages[name]["first_page_bytes"]==[27,43,95],name)
    commits=read("p8-kafka-committed")
    saved={(g,p):n for g,p,n,end in read("p0/shutdown")["positions"] if n==end}
    require(len(commits)==len(saved)==db["aligned"]==21 and
            {(r["group"],r["partition"]):r["next"] for r in commits}==saved,"Offsets")
    checked=[item for d in db["databases"].values() for item in d["checked"]]
    require(len(checked)==124 and sum(n for _,n in checked)==5438760,"Rows")
    return dict(data_equivalence="PASS",scope="5 SQLite stores, 21 Kafka offsets and changed ext4 metadata",
                physical_baseline="HOLD",production="HOLD",promote=False,retire=False,
                source=scan["current_sha256"],baseline=scan["p0_sha256"],tables=len(checked),
                rows=sum(n for _,n in checked),commits=len(commits),system_paths=paths,
                access_time_and_checksums=len(current["changed"])-len(paths),blocks=rows)

if __name__=="__main__":
    result=review()
    (base/"p8-v1-reconciliation.json").write_text(json.dumps(result,indent=2))
    print(result["data_equivalence"],result["tables"],result["rows"],result["commits"],result["production"])
