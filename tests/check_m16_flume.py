"""Replay the G01 acceptance journal through real M02 Flume and M04 in a test namespace."""
from contextlib import closing
from pathlib import Path
import re
import sys
from unittest.mock import patch

from M07.control import SNAPSHOT
from M11.store import connect
from M16 import raw
from M02 import ingest_traffic as m02
import raw_storage as m04


def check(folder):
    tag = folder.name
    if not re.fullmatch(r"m16_[0-9a-f]{12}", tag) or not (folder/"hour.csv").exists():
        raise ValueError("Expected an M16 acceptance directory")
    base = f"/gomo/m16_checks/{tag}"
    dbname = tag + "_raw"
    lab = base + "/m04"
    def hive(sql):
        return execute(sql.replace("gomo_raw.", dbname + "."))
    execute = m04.hive
    execute((m04.HERE / "schema.hql").read_text().replace("gomo_raw", dbname).replace("/gomo/raw", lab))

    def forward(source, hour, end, receipt):
        assert source.read_bytes() == (folder/"hour.csv").read_bytes()
        argv = ["M02", "--csv", str(source), "--extract", "--start", hour, "--end", end,
                "--g01-receipt", receipt]
        with patch.object(sys, "argv", argv), patch.object(m02, "BASE", lab), \
                patch.object(m02, "ROOT", lab+"/traffic"), patch.object(m04, "BASE", lab), \
                patch.object(m04, "hive", hive), patch.object(m02, "hive", hive), \
                patch.object(m02, "mark_ready") as notify:
            m02.main()
            notify.assert_called_once()

    with closing(connect(folder/"G01.sqlite")) as db, patch.object(raw, "forward", forward):
        raw.handoff(db, base+"/raw", "sim_test", {1001, 1002}, SNAPSHOT)
        assert db.execute("SELECT count(*) FROM handed").fetchone()[0] == 1
    print("PASS G01 Flume and M04", dbname, lab)


if __name__ == "__main__":
    check(Path(sys.argv[1]))
