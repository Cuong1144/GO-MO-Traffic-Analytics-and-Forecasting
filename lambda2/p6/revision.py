"""Explicit P0-R1 verification. P0 remains the default comparison point."""
from hashlib import sha256
from .review import BASE, ROOT, read


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def digest(path):
    h = sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(4194304), b""):
            h.update(chunk)
    return h.hexdigest()


def validate_restore(doc, restored, cold, reconciliation):
    require(doc["name"] == "P0-R1" and doc["production"] == "HOLD", "Wrong baseline")
    require(doc["parent"] == restored["parent"] == cold["sha256"] == reconciliation["baseline"],
            "Wrong P0 parent")
    require(doc["files"] == cold["files"] and len(doc["files"]) == 248, "Code baseline")
    require(restored["distro"] == "GO-MO-P0" and restored["readback"] is True and
            restored["status"] == "PASS" and restored["size"] == doc["size"] and
            doc["sha256"] == restored["sha256"] == reconciliation["source"] and
            reconciliation["data_equivalence"] == "PASS", "Restore or comparison failed")


def verify():
    root = BASE/"p0-r1"
    doc = read(root/"manifest.json")
    validate_restore(doc, read(root/"restore.json"), read(BASE/"cold.json"),
                     read(BASE/"p8-v1-reconciliation.json"))
    for key, path in (("cold_manifest", BASE/"cold.json"), ("delta", root/"delta.zip"),
                      ("evidence", BASE/"p8-v1-reconciliation.json")):
        require(digest(path) == doc[key], "Changed " + key)
    require((BASE/"cold.vhdx.gz").is_file(), "Missing P0")
    for name in ("p8-business-compare.json", "p8-kafka-committed.json", "p8-sqlite-pages.json"):
        require(read(root/name) == read(BASE/name), "Restored evidence differs " + name)
    fs = read(root/"p8-ext4-map.json")["restored"]
    require(fs["clean"] == 1 and fs["needs_recovery"] is False, "Dirty ext4")
    data = read(root/"p8-business-compare.json")
    stores = data["databases"]
    require(set(stores) == set(read(BASE/"p0/restore.json")["db"]) and len(stores) == 5
            and not any(s["changed_tables"] for s in stores.values()), "SQLite drift")
    tables = [row for s in stores.values() for row in s["checked"]]
    require(len(tables) == 124 and sum(n for _, n in tables) == 5438760, "Rows missing")
    offsets = read(root/"p8-kafka-committed.json")
    expected = {(g,p):n for g,p,n,end in read(BASE/"p0/shutdown.json")["positions"] if n==end}
    require(len(offsets) == len(expected) == data["aligned"] == 21 and
            {(r["group"],r["partition"]):r["next"] for r in offsets} == expected, "Offset drift")
    disk = ROOT/"M00/runtime/wsl/ext4.vhdx"
    def unchanged():
        stat = disk.stat()
        return stat.st_size == doc["size"] and stat.st_mtime_ns == doc["source_mtime_ns"]
    require(unchanged() and digest(disk) == doc["sha256"] and unchanged(), "V1 changed since P0-R1")
    return dict(sha256=doc["sha256"], parent=doc["parent"], files=248, changed=[],
                vhdx_size_unchanged=True, vhdx_timestamp_unchanged=True, readback=True,
                tables=len(tables), rows=5438760, positions=len(offsets))
