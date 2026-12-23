"""Seal the successful R1 rehearsal. Run after handover from the project root."""
from r1_image import B, R, digest, read, require, save
from zipfile import ZipFile, ZIP_DEFLATED
from pathlib import Path

def seal():
    manifest, restore, clone, db, verdict = [
        read(R/(name+".json")) for name in
        ("manifest","restore","clone-check","clone-stores","handover")]
    require(restore["parent"]==manifest["parent"]==read(B/"cold.json")["sha256"]
            and digest(B/"cold.json")==manifest["cold_manifest"]
            and digest(R/"delta.zip")==manifest["delta"],"Broken chain")
    require(clone["blocks"]==len(manifest["blocks"])==48 and
            all(x["distro"]=="GO-MO-P0" and x["status"]=="PASS" for x in (db,clone,restore))
            and restore["readback"] and db["image"]==manifest["sha256"]==restore["sha256"],"Recovery")
    stores=db["stores"]
    expected=read(R/"p8-business-compare.json")["databases"]
    require(stores.keys()==expected.keys() and len(stores)==5,"Store list")
    for k,v in stores.items():
        rows=expected[k]["checked"]
        require(v==dict(sha256=expected[k]["sha256"],tables=len(rows),rows=sum(n for _,n in rows))
                and not expected[k]["changed_tables"],k)
    gates=verdict["assessments"]
    p6=gates["P6_other"]["evidence"]
    require(verdict["baseline"]=="P0-R1" and verdict["short"]=="PASS"
            and len(gates)==8 and all(v["status"]=="PASS" for v in gates.values())
            and len(p6["stages"])==7 and set(p6["stages"].values())=={"PASS"}
            and verdict["production"]=="HOLD" and not verdict["promote"] and not verdict["retire"],"Handover")
    original=p6["original"]
    require(original["sha256"]==db["image"] and original["positions"]==21
            and original["tables"]==sum(v["tables"] for v in stores.values())==124
            and original["rows"]==sum(v["rows"] for v in stores.values())==5438760,"Counts")
    files=sorted(R.glob("*.json"))+[R/"delta.zip",R/"regression.log",R/"negative.log"]
    save(R/"acceptance.json",dict(baseline="P0-R1",requires="P0 cold.vhdx.gz",restore=restore,
         P6_other=p6,P8_short=verdict["gates"],status="PASS",production="HOLD",authority="V1",
         live_capacity=verdict["live_capacity"],checksums={f.name:digest(f) for f in files}))
    archive=R/"P0-R1.zip"
    with ZipFile(archive,"x",ZIP_DEFLATED) as z:
        for f in files+[R/"acceptance.json",Path(__file__).with_name("P0_R1.md"),Path(__file__).with_name("r1_image.py")]:
            z.write(f,f.name)
    with ZipFile(archive) as z:
        require(z.testzip() is None,"ZIP CRC")
    print("PASS",digest(archive))

if __name__=="__main__":
    seal()
