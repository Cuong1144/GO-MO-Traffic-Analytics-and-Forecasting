"""Check M06.A against a small, independently calculated Hive fixture."""
from datetime import date
from uuid import uuid4

from M05.clean import hive, render
from analytics import run


def fixture(values, sensor, hour, prefix, matched=True, flags=()):
    rows = []
    for quarter, value in enumerate(values):
        error, interpolation = flags[quarter] if quarter < len(flags) else ("'N'", "'0'")
        stamp = f"2022-02-01 {hour}:{15 * quarter:02d}:00"
        fields = [
            str(sensor), f"TIMESTAMP '{stamp}'", "NULL" if value is None else str(value),
            "NULL", "NULL", error, interpolation, str(matched).upper(), f"'{prefix}'",
            "'URB'", "7", "NULL", f"'{prefix}-{sensor}'",
            "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL",
        ]
        rows.append("(" + ", ".join(fields) + ")")
    return rows


def main():
    token = uuid4().hex[:10]
    day = date(2022, 2, 1)
    clean_db, result_db = f"m06_clean_{token}", f"m06_hive_{token}"
    root = f"/gomo/m06_checks/{token}"
    hive(render("schema.hql", clean_db=clean_db, clean_root=f"{root}/clean"))
    data = {
        "00": fixture([400, 0, 400, 400], 1, "00", "earlier", flags=[
            ("'N'", "'111'"), ("'N'", "'010'"), ("'E'", "'0'"), ("NULL", "'0'"),
        ]) + fixture([800] * 4, 2, "00", "earlier")
        + fixture([40000, 999999, None], 3, "00", "earlier", flags=[
            ("'N'", "'0'"), ("'S'", "'0'"), ("'N'", "'0'"),
        ]) + fixture([0] * 4, 4, "00", "earlier", matched=False),
        "01": fixture([800] * 4, 1, "01", "latest")
        + fixture([300] * 4, 2, "01", "latest")
        + fixture([0] * 4, 4, "01", "latest", matched=False)
        + fixture([None, 3999], 5, "01", "latest", flags=[("'N'", "'0'"), ("'S'", "'0'")]),
    }
    statements = ["SET hive.execution.engine=tez;", "SET hive.stats.autogather=false;"]
    for hour, rows in data.items():
        spec = f"`year`='2022', `month`='02', `day`='01', `hour`='{hour}'"
        statements.append(f"INSERT INTO {clean_db}.traffic_enriched PARTITION ({spec}) VALUES "
                          + ",\n".join(rows) + ";")
        statements.append(f"INSERT INTO {clean_db}.traffic_quality PARTITION ({spec}) VALUES "
                          f"('fixture','MAPJOIN',{len(rows)},0,0,{len(rows)},0,0,0,0,0,0);")
    hive("\n".join(statements))
    result = run(day, clean_db=clean_db, result_db=result_db, result_root=f"{root}/results")

    assert result["HOURLY"] == [
        ["00", "5", "3", "15", "13", "1", "1", "1", "11100.00", "1100.00"],
        ["01", "5", "3", "14", "12", "0", "0", "0", "1100.00", "1100.00"],
    ], result["HOURLY"]
    assert result["DAILY"] == [
        ["00,01", "2", "5", "3", "29", "25", "1", "1", "1", "12200.00", "2200.00"],
    ], result["DAILY"]
    assert result["PEAK"] == [
        ["00", "1", "3", "1100.00"], ["01", "1", "3", "1100.00"],
    ], result["PEAK"]
    assert result["TOP"] == [
        ["1", "1", "8", "1100.00", "550.0000"], ["1", "2", "8", "1100.00", "550.0000"],
    ], result["TOP"]
    locations = hive(f"""
SELECT sensor_id, name, expected_slots, usable_slots, coverage_pct, mean_rate_veh_per_hour
FROM {result_db}.location_comparison WHERE `year`='2022' AND `month`='02' AND `day`='01'
ORDER BY sensor_id;
""").splitlines()
    assert locations == [
        "1\tlatest-1\t8\t8\t100.00\t550.0000",
        "2\tlatest-2\t8\t8\t100.00\t550.0000",
        "3\tearlier-3\t8\t1\t12.50\t40000.0000",
        "4\tNULL\t8\t8\t100.00\t0.0000",
        "5\tlatest-5\t8\t0\t0.00\tNULL",
    ], locations
    print(f"PASS M06.A interval conversion, exclusions, coverage, ties and metadata ({result_db})")


if __name__ == "__main__":
    main()
