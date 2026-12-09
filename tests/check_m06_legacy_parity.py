"""Compare the ten core outputs to the original branches on exactly the same Clean ORC."""
from collections import Counter
from datetime import date
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess
from uuid import uuid4

from M03.sensor_metadata import dfs
from M05.clean import hive, partition
from M06.hive import analytics as legacy_hive, shared as shared_hive
from M06.pig import analytics as legacy_pig
from M06.shared import TEZ_SMALL
from M07.control import ROOT
from M09.common import encoded


def normalize(rows):
    def value(cell):
        try:
            return Decimal(cell)
        except InvalidOperation:
            return cell
    return Counter(tuple(value(cell) for cell in row) for row in rows)


def generate(evidence, day, clean_marker):
    marker = json.loads(dfs("-cat", clean_marker))
    tag = "m06_parity_" + uuid4().hex[:10]
    root = f"/gomo/m06_checks/{tag}"
    database = marker["database"]
    hours = sorted(marker["partitions"])
    spec = partition(day, "00", ",").rsplit(", ", 1)[0]
    params = dict(clean_db=database, result_db=tag, result_root=f"{root}/hive", day_spec=spec,
                  day_filter=spec.replace(", ", " AND "), hour_count=len(hours))
    hive(TEZ_SMALL + legacy_hive.query("schema.hql", **params) + legacy_hive.query("analytics.hql", **params))
    output = f"{root}/pig"
    first = marker["partitions"][hours[0]]["tables"]["traffic_enriched"]["location"]
    hdfs_input = first.rsplit("=", 1)[0] + "={" + ",".join(hours) + "}"
    with TemporaryDirectory(prefix="m06-parity-") as temp:
        subprocess.run(["pig", "-x", "tez", "-logfile", f"{temp}/pig.log",
                        "-param", f"udf_jar={legacy_pig.build_udf(temp)}", "-param", f"input={hdfs_input}",
                        "-param", f"output={output}", str(legacy_pig.HERE / "analytics.pig")], check=True)
    (evidence / "legacy-locations.json").write_bytes(encoded({"hive": tag, "pig": output, "day_filter": params["day_filter"]}))


def compare(evidence):
    job = (evidence / "clean-submit.log").read_text().split()[-1]
    work = f"{ROOT}/runs/{job}"
    current = json.loads(dfs("-cat", f"{work}/analytics_input/meta/manifest.json"))
    legacy = json.loads((evidence / "legacy-locations.json").read_bytes())
    new_db = shared_hive.parameters(work, current)["result_db"]
    for name in legacy_hive.TABLES:
        sql = f"SELECT * FROM {{database}}.{name} WHERE {legacy['day_filter']};"
        before, after = (normalize(line.split("\t") for line in hive(sql.format(database=db)).splitlines())
                         for db in (legacy["hive"], new_db))
        assert before == after, name
        if name in ("hourly_traffic", "daily_traffic", "location_comparison"):
            assert before, f"Empty legacy or shared readback for {name}"
        print(f"PASS legacy Hive parity {name}: {sum(before.values())} rows", flush=True)
    for name in legacy_pig.TABLES:
        before = legacy_pig.read_tsv(f"{legacy['pig']}/{name}")
        after = legacy_pig.read_tsv(f"{work}/pig/{name}")
        columns = len(before[0]) if before else 0
        assert normalize(before) == normalize(row[:columns] for row in after), name
        print(f"PASS legacy Pig parity {name}: {len(before)} rows", flush=True)


if __name__ == "__main__":
    import sys

    mode, directory = sys.argv[1:]
    evidence = Path(directory)
    if mode == "generate":
        request = json.loads(Path("M09/runtime/acceptance/request.json").read_bytes())
        generate(evidence, date.fromisoformat(request["target_start"][:10]), request["sources"][0]["marker"])
    else:
        compare(evidence)
