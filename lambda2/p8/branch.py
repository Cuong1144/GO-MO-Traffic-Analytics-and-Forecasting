"""Small V2-only helpers. All cached values live inside one pinned snapshot or scan."""
from hashlib import sha256
import json
from .limits import require


class Metadata:
    def __init__(self,snapshot,lookup,normalize):
        self.snapshot = snapshot
        self.lookup = lookup
        self.normalize = normalize
        self.values = {}

    def get(self,sid,at):
        # Always evaluate validity intervals and operating hours, even on a hit.
        row = self.lookup(self.snapshot,sid,at)
        require(row and int(row[0])==sid,"Missing or inactive sensor")
        if sid not in self.values:
            self.values[sid] = self.normalize(row)
        return self.values[sid]


def verified_json(fetch,artifact):
    data = fetch(artifact["path"])
    require(sha256(data).hexdigest()==artifact["sha"],"Modified report")
    return json.loads(data)


def record(db,stream,version,generation,proofs):
    """Only record releases already verified. Never infer a successful job from a timer."""
    require(proofs and all(v and len(v)==64 for v in proofs.values()),"Unverified output")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS verified(
            stream TEXT,version TEXT,generation INTEGER,period TEXT,sha TEXT,
            PRIMARY KEY(stream,version,generation,period))""")
        added = 0
        for period,sha in proofs.items():
            key = (stream,version,generation,period)
            added += db.execute("INSERT OR IGNORE INTO verified VALUES(?,?,?,?,?)",(*key,sha)).rowcount
            old = db.execute("""SELECT sha FROM verified WHERE stream=? AND version=?
                             AND generation=? AND period=?""",key).fetchone()
            require(old==(sha,),"Changed release")
        return added
