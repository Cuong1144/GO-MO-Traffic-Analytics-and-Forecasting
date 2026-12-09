"""Exercise invalid input, duplicate resolution and both joins on GO-MO."""
from datetime import date
import subprocess
from uuid import uuid4

from clean import HERE, QUALITY_WRITE_TABLE, command, hive, partition, run, verify_clean


def put(path, rows):
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", path], check=True)
    subprocess.run(["hdfs", "dfs", "-put", "-", f"{path}/fixture.csv"],
                   input=rows, encoding="utf-8", check=True)


def main():
    tag = uuid4().hex[:10]
    raw_db, clean_db = f"m05_raw_{tag}", f"m05_clean_{tag}"
    raw_root, clean_root = f"/gomo/m05_checks/{tag}/raw", f"/gomo/m05_checks/{tag}/clean"
    day = date(2022, 2, 1)
    snapshot = "fixture"
    raw_schema = (HERE.parent / "M04" / "schema.hql").read_text(encoding="utf-8")
    hive(raw_schema.replace("gomo_raw", raw_db).replace("/gomo/raw", raw_root))

    put(f"{raw_root}/sensors/snapshot_id={snapshot}", """001.0, urb ,07.0,001A,"Road, north",430000,4470000,-3.7,40.4,2.0,50.0,A
1,URB,,,,,,,,,,
0,other,1,Z,Zero,430000,4470000,-3.7,40.4,1,10,Z
bad,M30,1,X,X,430000,4470000,-3.7,40.4,1,10,X
""")
    put(f"{raw_root}/traffic/{partition(day, '00', '/')}", """001,2022-02-01 00:00:00,0,0,0,n,010
1.0,2022-02-01 00:00:00,4,5,6,E,0
001,2022-02-01 00:00:00,0,0,0,n,010
0,2022-02-01 00:15:00,,101,-1,,001
999,2022-02-01 00:30:00,abc,2.0,3.5,X,123
bad,2022-02-01 00:30:00,1,2,3,N,0
2147483648,2022-02-01 00:45:00,1,2,3,N,0
1,2022-02-30 00:00:00,1,2,3,N,0
1,2022-02-01 00:14:00,1,2,3,N,0
1,2022-02-01 01:00:00,1,2,3,N,0
""")
    put(f"{raw_root}/traffic/{partition(day, '01', '/')}", """1,bad,1,2,3,N,0
""")
    hive(f"""
ALTER TABLE {raw_db}.sensors ADD PARTITION (snapshot_id='{snapshot}');
MSCK REPAIR TABLE {raw_db}.traffic;
""")
    settings = dict(raw_db=raw_db, raw_root=raw_root, clean_db=clean_db, clean_root=clean_root)
    expected = (10, 5, 2, 3, 2, 1, 1, 1, 4, 1)
    assert run(day, ["00", "01"], snapshot, **settings) == {
        "00": expected, "01": (1, 1, 0, 0, 0, 0, 0, 0, 0, 0),
    }
    assert run(day, ["00"], snapshot, mapjoin_limit=0, **settings) == {"00": expected}
    result = hive(f"""
SELECT CONCAT_WS('|', CAST(sensor_id AS STRING),
  COALESCE(CAST(traffic_intensity AS STRING), '-'),
  COALESCE(CAST(sensor_occupancy AS STRING), '-'),
  COALESCE(CAST(avg_speed AS STRING), '-'), COALESCE(read_error, '-'),
  COALESCE(is_interpolated, '-'), CAST(sensor_matched AS STRING),
  COALESCE(internal_code, '-'), COALESCE(name, '-'),
  COALESCE(CAST(district AS STRING), '-'), COALESCE(CAST(lanes AS STRING), '-'))
FROM {clean_db}.traffic_enriched
WHERE year='2022' AND month='02' AND day='01' AND hour='00' ORDER BY sensor_id;
SELECT `hour`, join_strategy, clean_rows FROM {clean_db}.traffic_quality ORDER BY `hour`;
""")
    assert result.splitlines() == [
        "0|-|-|-|-|001|TRUE|Z|Zero|1|1",
        "1|0|0|0|N|010|TRUE|001A|Road, north|7|2",
        "999|-|2|-|-|-|FALSE|-|-|-|-",
        "00\tSHUFFLE\t3",
        "01\tMAPJOIN\t0",
    ], result
    print(f"PASS M05 dirty data, empty partition, shuffle rerun and hour isolation ({clean_db})")
    public_columns = hive(f"DESCRIBE {clean_db}.traffic_quality;").splitlines()
    assert not any(line.split("\t")[0].strip() == "clean_run_id" for line in public_columns), public_columns
    current = hive(f"SELECT clean_run_id FROM {clean_db}.{QUALITY_WRITE_TABLE} WHERE `hour`='00';")
    options = dict(clean_db=clean_db, clean_root=clean_root)

    def rejects(hours, run_id, expected_error):
        try:
            verify_clean(day, hours, snapshot, "SHUFFLE", run_id=run_id, **options)
        except expected_error:
            return
        raise AssertionError(f"Verify Clean accepted {hours=} {run_id=}")

    rejects(["00"], "stale-run", RuntimeError)
    rejects(["02"], current, subprocess.CalledProcessError)
    location = f"{clean_root}/traffic_enriched/{partition(day, '00', '/')}"
    put(location, "invalid ORC bytes\n")
    try:
        rejects(["00"], current, (RuntimeError, subprocess.CalledProcessError))
    finally:
        command("hdfs", "dfs", "-rm", "-skipTrash", f"{location}/fixture.csv")
    print("PASS Verify Clean rejects incorrect run version, missing partition and damaged ORC")


if __name__ == "__main__":
    main()
