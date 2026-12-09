"""Render and read Hive analytics for an immutable run input."""
from datetime import date

from M05.clean import command, hive, partition, verify_files
from M06.hive.analytics import TABLES as CORE_TABLES, query
from M06.shared import HERE, SHARED_COLUMNS, TEZ_SMALL, external
from M09.common import digest

TABLES = (*CORE_TABLES, "measurement_coverage")


def parameters(work, manifest):
    day = date.fromisoformat(manifest["date_madrid"])
    hours = manifest["included_hours"].split(",")
    database = "gomo_m06_" + digest(work.encode())[:20]
    keys = partition(day, "00", ",").rsplit(", ", 1)[0]
    return dict(clean_db=database, result_db=database, result_root=work + "/hive", day_spec=keys,
                day_filter=keys.replace(", ", " AND "), hour_count=len(hours), days_path=partition(day, "00", "/").rsplit("/", 1)[0])


def script(work, manifest, version):
    params = parameters(work, manifest)
    database = params["result_db"]
    source = f"{database}.analytics_input"
    meta = f"{database}.analytics_manifest"
    root = params["result_root"]
    day, hours = manifest["date_madrid"], manifest["included_hours"]
    setup = TEZ_SMALL + f"CREATE DATABASE IF NOT EXISTS {database};\n" + external(source, SHARED_COLUMNS, manifest["orc_location"]) + f"""
CREATE EXTERNAL TABLE IF NOT EXISTS {meta} (line STRING) STORED AS TEXTFILE LOCATION '{work}/analytics_input/meta';
SELECT ASSERT_TRUE(COUNT(*)=1 AND COUNT(IF(SHA2(CONCAT(line,CHR(10)),256)='{version}'
    AND GET_JSON_OBJECT(line,'$.date_madrid')='{day}' AND GET_JSON_OBJECT(line,'$.included_hours')='{hours}',1,NULL))=1)
FROM {meta};
CREATE TEMPORARY TABLE m06_manifest_hours STORED AS ORC AS
SELECT EXPLODE(SPLIT(GET_JSON_OBJECT(line,'$.included_hours'), ',')) AS `hour` FROM {meta};
"""
    settings = dict(params, observation_table=f"(SELECT *, clock_hour AS `hour` FROM {source}) input",
                    observation_filter="TRUE", rate_expression="selected_rate", rate_origin="rate_source",
                    hours_query="SELECT `hour` FROM m06_manifest_hours")
    coverage = (HERE / "hive/coverage.hql").read_text(encoding="utf-8").format(
        table=f"{database}.measurement_coverage", location=f"{root}/measurement_coverage",
        input_view=source, version=version, day=day, hours=hours)
    return setup + query("schema.hql", **settings) + query("analytics.hql", **settings) + coverage


def locations(work, manifest):
    params = parameters(work, manifest)
    root = params["result_root"]
    return {table: f"{root}/{table}/{params['days_path']}" for table in CORE_TABLES} | {
        "measurement_coverage": f"{root}/measurement_coverage"}


def verify(work, manifest):
    params = parameters(work, manifest)
    database = params["result_db"]
    where = params["day_filter"]
    rows = hive(TEZ_SMALL + "\n".join(f"SELECT '{table}', COUNT(*) FROM {database}.{table}"
                                     + (f" WHERE {where}" if table in CORE_TABLES else "") + ";" for table in TABLES)
                + f"\nSELECT 'REPORT', manifest_version,date_madrid,included_hours,clock_hour,metric,row_keys,original_slots,"
                "source_interpolated_slots,model_slots,missing_slots,coverage_pct,rate_sum,model_rate_sum,"
                f"estimated_passages,model_passages,model_passage_share_pct FROM {database}.measurement_coverage;")
    coverage, counts = [], {}
    for line in rows.splitlines():
        group, *fields = line.split("\t")
        if group == "REPORT":
            coverage.append(fields)
        else:
            counts[group] = int(fields[0])
    if set(counts) != set(TABLES) or counts["hourly_traffic"] != params["hour_count"] or counts["daily_traffic"] != 1:
        raise ValueError("Hive outputs differ from the selected hours")
    for name, location in locations(work, manifest).items():
        # Hive can write a UNION ALL into separate subdirectories of one ORC table.
        files = [line.split(maxsplit=7)[-1] for line in command("hdfs", "dfs", "-ls", "-R", location).splitlines()
                 if line.startswith("-")]
        visible = [filename for filename in files if not any(part.startswith((".", "_"))
                                                               for part in filename.removeprefix(location + "/").split("/"))]
        verify_files(location, counts[name], visible)
    return counts, coverage
