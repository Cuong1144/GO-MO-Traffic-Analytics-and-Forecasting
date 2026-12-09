"""Run Pig on a Hive ORC fixture with positive and negative congestion cases."""
from collections import defaultdict
from datetime import date
from uuid import uuid4

from M05.clean import hive, render
from analytics import run

DAY = date(2022, 2, 2)


def literal(value):
    if value is None:
        return "NULL"
    return f"'{value}'" if isinstance(value, str) else str(value).upper()


def main():
    tag = uuid4().hex[:10]
    clean_db = f"m06_pig_clean_{tag}"
    root = f"/gomo/m06_pig_checks/{tag}"
    hive(render("schema.hql", clean_db=clean_db, clean_root=f"{root}/clean"))
    data = [
        (1, "00:00", 0, 9, 0, 50, "N", "0", True),
        (1, "00:15", 1200, 10, 30, 50, "N", "0", True),
        (1, "00:30", 1600, 25, 25, 50, "N", "100", True),
        (1, "00:45", 1700, 35, 20, 50, "N", "000", True),
        (1, "01:00", 1800, 30, 23, 50, "N", "0", True),
        (1, "01:15", 5000, 60, 10, 50, "N", "010", True),
        (1, "01:30", 1800, 30, 20, 50, "S", "0", True),
        (1, "01:45", None, None, 15, 50, "N", "0", True),
        (1, "02:15", 2000, 35, 20, 50, "N", "0", True),
        (1, "02:45", 2300, 30, 20, 50, "N", "0", True),
        (2, "00:00", 100, 24, 10, 50, "N", "0", True),
        (2, "00:15", 150, 25, 10, 50, "E", "0", True),
        (2, "00:30", 150, 30, 20, 50, None, "0", True),
        (2, "00:45", 200, 30, 20, 50, "N", "001", True),
        (2, "01:00", 1000, 30, 20, 50, "N", "0", False),
        (2, "02:00", 100, 30, 10, None, "N", "0", True),
    ]
    partitions = defaultdict(list)
    for sensor, stamp, rate, occupancy, speed, limit, error, interp, matched in data:
        values = [rate, occupancy, speed, error, interp, matched, "fixture",
                  None, None, None, None, None, None, None, None, None, limit, None]
        row = f"{sensor}, TIMESTAMP '{DAY} {stamp}:00', " + ", ".join(map(literal, values))
        partitions[stamp[:2]].append(f"({row})")
    statements = ["SET hive.execution.engine=tez;", "SET hive.stats.autogather=false;"]
    for hour, rows in partitions.items():
        spec = f"`year`='2022', `month`='02', `day`='02', `hour`='{hour}'"
        statements.append(f"INSERT INTO {clean_db}.traffic_enriched PARTITION ({spec}) VALUES "
                          + ",\n".join(rows) + ";")
        matched = sum(record[-1] for record in data if record[1].startswith(hour + ":"))
        statements.append(f"INSERT INTO {clean_db}.traffic_quality PARTITION ({spec}) VALUES "
                          f"('fixture','MAPJOIN',{len(rows)},0,0,{len(rows)},{matched},"
                          f"{len(rows) - matched},{len(rows) - matched},0,0,0);")
    hive("\n".join(statements))
    results = run(DAY, "fixture", clean_db=clean_db, clean_root=f"{root}/clean", result_root=f"{root}/results")
    assert sorted(results["sensor_groups"]) == [
        ["1", "10", "8", "8", "6", "5"], ["2", "6", "6", "6", "1", "0"],
    ]
    assert results["congestion"] == [
        ["1", f"{DAY} 00:30:00", f"{DAY} 01:15:00", "3", "45", "30.0", str(68 / 3)],
    ]
    variations = {(row[0], row[1][11:16]): row[2:] for row in results["traffic_variation"]}
    assert variations["1", "00:15"] == ["1200", "0", "1200", ""]
    assert variations["1", "01:00"] == ["1800", "1700", "100", str(10000 / 1700)]
    assert variations["1", "01:30"] == ["", "", "", ""]
    assert variations["1", "02:45"] == ["2300", "", "", ""]
    assert {(row[0], row[1][11:16]): row[-1] for row in results["anomalies"]} == {
        ("1", "00:15"): "SHARP_CHANGE",
        ("1", "01:15"): "SHARP_CHANGE",
        ("1", "01:30"): "SOURCE_ERROR",
        ("1", "01:45"): "MISSING_INTENSITY,MISSING_OCCUPANCY",
        ("2", "00:15"): "LOW_QUALITY_SOURCE",
    }
    levels = {(row[0], row[1][11:16]): (row[3], row[-1]) for row in results["traffic_levels"]}
    assert levels["1", "00:00"] == ("LOW", "INSUFFICIENT_DATA")
    assert levels["1", "00:15"] == ("MODERATE", "NO_SIGNAL")
    assert levels["1", "00:30"] == ("HIGH", "SIGNAL")
    assert levels["1", "01:15"] == ("HIGH", "INSUFFICIENT_DATA")
    assert levels["1", "01:30"] == ("UNKNOWN", "INSUFFICIENT_DATA")
    assert levels["2", "01:00"] == levels["2", "02:00"] == ("HIGH", "INSUFFICIENT_DATA")
    print("PASS M06.B fixture: baselines, anomaly codes, occupancy boundaries and congestion")


if __name__ == "__main__":
    main()
