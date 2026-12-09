"""Run GO-MO Hive analytics for one Madrid date and verify the HDFS results."""
import argparse
from collections import defaultdict
from datetime import date
from decimal import Decimal
import fcntl
from pathlib import Path
import re

from M05.clean import hive, verify_files

HERE = Path(__file__).resolve().parent
TABLES = ("hourly_traffic", "daily_traffic", "peak_hours", "location_comparison", "top_locations")


def query(filename, **params):
    if filename == "analytics.hql":
        params.setdefault("observation_table", f"{params['clean_db']}.traffic_enriched")
        params.setdefault("observation_filter", params["day_filter"])
        params.setdefault("rate_expression", "CASE WHEN traffic_intensity >= 0 AND (read_error IS NULL OR read_error IN ('N','E')) THEN CAST(traffic_intensity AS BIGINT) END")
        params.setdefault("rate_origin", "IF(SUBSTR(is_interpolated,1,1)='1','source_interpolated','original')")
        params.setdefault("hours_query", f"SELECT `hour` FROM {params['clean_db']}.traffic_quality WHERE {params['day_filter']}")
    template = (HERE / filename).read_text(encoding="utf-8")
    return re.sub(r"\$\{hivevar:(\w+)\}", lambda match: str(params[match[1]]), template)


def amount(value):
    return None if value == "NULL" else Decimal(value)


def total(values):
    present = [amount(value) for value in values if value != "NULL"]
    return sum(present) if present else None


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def verify(report, hours, result_root, partition):
    results = defaultdict(list)
    # Hive writes the two source queries in order. Prefix their rows before grouping.
    for line in report.splitlines():
        key, *fields = line.split("\t")
        if key.isdigit():
            key, fields = ("CLEAN" if len(fields) == 2 else "SOURCE"), [key, *fields]
        results[key].append(fields)

    clean_counts = {hour: int(rows) for hour, count, rows in results["CLEAN"] if count == "1"}
    source = {hour: (int(usable), amount(passages)) for hour, _, usable, passages in results["SOURCE"]}
    hourly = results["HOURLY"]
    [daily] = results["DAILY"]
    require([row[0] for row in hourly] == hours and set(clean_counts) == set(hours),
            "Source or result hour is missing or duplicated")
    for hour, sensors, panel, clean, usable, _, _, _, passages, _ in hourly:
        require((sensors, panel) == tuple(daily[2:4]), f"Inconsistent sensor counts at {hour}")
        require(int(clean) == clean_counts[hour] and
                (int(usable), amount(passages)) == source.get(hour, (0, None)),
                f"Hourly result differs from M05 input for {hour}")
    sums = [sum(int(row[col]) for row in hourly) for col in range(3, 8)]
    network_total, panel_total = (total(row[col] for row in hourly) for col in (8, 9))
    require(daily[0].split(",") == hours and int(daily[1]) == sum(row[8] != "NULL" for row in hourly)
            and list(map(int, daily[4:9])) == sums
            and (amount(daily[9]), amount(daily[10])) == (network_total, panel_total),
            "Daily result differs from hourly totals")

    ranks = {value: rank for rank, value in enumerate(
        sorted({amount(row[9]) for row in hourly if row[9] != "NULL"}, reverse=True), 1)}
    expected_peak = sorted(
        (ranks[amount(row[9])], row[0], row[2], amount(row[9]))
        for row in hourly if row[9] != "NULL"
    )
    require([(int(rank), hour, panel, amount(vehicles)) for hour, rank, panel, vehicles in results["PEAK"]]
            == expected_peak, "Peak ranking differs from the common sensor panel totals")

    [locations] = results["LOCATIONS"]
    require(list(map(int, locations[:4])) == [int(daily[2]), int(daily[2]), *sums[:2]]
            and amount(locations[4]) == network_total and locations[5] == "0",
            "Location results differ from network totals or contain duplicate IDs")
    top = results["TOP"]
    top_values = sorted({amount(row[3]) for row in top}, reverse=True)
    top_ranks = {value: rank for rank, value in enumerate(top_values, 1)}
    require(len({row[1] for row in top}) == len(top) and len(top_ranks) <= 10 and
            all(top_ranks[amount(row[3])] == int(row[0]) and int(row[2]) == 4 * len(hours) for row in top),
            "Invalid rank, duplicated sensor or incomplete coverage in top locations")

    for table, count in zip(TABLES, (len(hourly), 1, len(expected_peak), int(locations[0]), len(top))):
        verify_files(f"{result_root}/{table}/{partition}", count)
    for group in ("HOURLY", "DAILY", "PEAK", "LOCATIONS", "TOP"):
        for row in results[group]:
            print(group, *row, sep="\t", flush=True)
    print("PASS M06.A Hive readback, totals, ranks, ORC and Snappy", flush=True)
    return results


def run(day, *, clean_db="gomo_clean", result_db="gomo_hive", result_root="/gomo/results/hive"):
    keys = ("year", "month", "day")
    values = day.isoformat().split("-")
    spec = ", ".join(f"`{key}`='{value}'" for key, value in zip(keys, values))
    partition = "/".join(f"{key}={value}" for key, value in zip(keys, values))

    with open(f"/var/lib/gomo/.m06-{result_db}-{day}.lock", "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        published = []
        for table in ("traffic_enriched", "traffic_quality"):
            rows = hive(f"SHOW PARTITIONS {clean_db}.{table} PARTITION ({spec});").splitlines()
            published.append(sorted(row.removeprefix(partition + "/hour=") for row in rows))
        hours, audited_hours = published
        if not hours or hours != audited_hours or any(not re.fullmatch(r"(0[0-9]|1[0-9]|2[0-3])", h) for h in hours):
            raise ValueError(f"M05 has no paired Clean and quality partitions for {day}: {published}")

        params = dict(clean_db=clean_db, result_db=result_db, result_root=result_root, day_spec=spec,
                      day_filter=spec.replace(", ", " AND "), hour_count=len(hours))
        print("INPUT", day, ",".join(hours), "Tez", sep="\t", flush=True)
        hive(query("schema.hql", **params) + query("analytics.hql", **params))
        return verify(hive(query("verify.hql", **params)), hours, result_root, partition)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    run(parser.parse_args().date)
