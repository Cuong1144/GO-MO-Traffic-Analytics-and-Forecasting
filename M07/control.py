"""Deploy and submit GO-MO Oozie workflows and coordinators."""
import argparse
from datetime import date
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from urllib.parse import urlencode
from urllib.request import urlopen

from M03.sensor_metadata import dfs
from M05.clean import command
from M06.pig.analytics import build_udf, exists, hdfs
from M07.ready import sync
from M07.recovery import policy
from M09.common import digest
from M09.release import path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
ROOT = "/gomo/oozie/m07"
NAMENODE = "hdfs://127.0.0.1:19000"
RM = "127.0.0.1:8032"
OOZIE = "http://127.0.0.1:11000/oozie"
SERVER_LIB = Path("/opt/gomo/oozie-rpm/usr/share/oozie/embedded-oozie-server/webapp/WEB-INF/lib")
SHARE = "/user/gomo/share/lib/lib_20261207000000"
SNAPSHOT = "sqoop_daa556f2647ede7977bd2b0c"


def jars(base, *patterns):
    return sorted({file for pattern in patterns for file in Path(base).glob(pattern)})


def deploy(version, *, reuse_sharelib=False):
    app = f"{ROOT}/app/{version}"
    if exists(app):
        raise ValueError(f"Version already deployed: {version}")
    hive_home = Path(os.environ["HIVE_HOME"])
    pig_home = Path(os.environ["PIG_HOME"])
    sqoop_home = Path(os.environ["SQOOP_HOME"])
    sharelibs = {
        "hive2": jars(hive_home / "lib", "hive-*.jar", "jline-*.jar", "libthrift-*.jar", "http*.jar",
                      "super-csv*.jar", "opencsv-2*.jar", "log4j-*.jar", "commons-*.jar", "datanucleus-*.jar",
                      "antlr*.jar", "jackson-*.jar"),
        "pig": [*jars(pig_home, "pig-*-core-h3.jar"),
                *jars(pig_home / "lib", "*.jar", "h3/*.jar"),
                *jars(pig_home / "lib/hadoop3-runtime", "commons-lang-2*.jar", "commons-collections-3*.jar"),
                *jars("/opt/gomo/tez", "tez-*.jar", "hadoop-shim-*.jar"),
                *jars("/opt/gomo/tez/lib", "protobuf-java-*.jar")],
        "sqoop": [*jars(sqoop_home, "sqoop-1*.jar"), *jars(sqoop_home / "lib", "*.jar")],
    }
    for name, files in sharelibs.items() if not reuse_sharelib else ():
        # Hadoop supplies its own shared API jars. Keep the clients' action-specific dependencies.
        selected = {file.name: file for file in files
                    if not file.name.startswith(("guava-", "slf4j-", "hadoop-", "commons-logging-"))
                    or file.name.startswith("hadoop-shim-")}
        launcher = SERVER_LIB / f"oozie-sharelib-{name}-5.2.1.jar"
        destination = f"{SHARE}/{name}"
        hdfs("-mkdir", "-p", destination)
        hdfs("-put", "-f", str(launcher), *map(str, selected.values()), destination)
    print(command("oozie", "admin", "-shareliblist" if reuse_sharelib else "-sharelibupdate"), flush=True)
    print(command("oozie", "validate", str(HERE / "workflow.xml")), flush=True)
    print(command("oozie", "validate", str(HERE / "recovery.xml")), flush=True)

    sources = [
        "M00/env.sh", "M03/import_sensors.py", "M03/sensor_metadata.py", "M04/raw_storage.py", "M05/clean.py",
        "M05/clean.hql", "M05/schema.hql", "M05/graph_wavenet.py", "M06/hive/analytics.py", "M06/hive/analytics.hql",
        "M06/hive/schema.hql", "M06/hive/verify.hql", "M06/pig/analytics.py",
        "M06/shared.py", "M06/shared.hql", "M06/hive/shared.py", "M06/hive/coverage.hql",
        "M08/results.py", "M08/reconcile.py", "M08/reconcile.hql", "M08/analytics.py", "M08/shared_checks.py",
        "M07/steps.py", "M07/analytics.py", "M07/recovery.py", "M09/common.py", "M09/release.py",
        "M09/batch.py", "M09/prepare.py", "M09/model.py", "M09/orchestration.py",
        "M00/webhdfs.py", "M07/forecast.py", "M10/batch.py", "M10/inputs.py", "M10/inference.py", "M10/model.py",
        "M16/protocol.py",
    ]
    with TemporaryDirectory(prefix="gomo-m07-") as directory:
        tar = Path(directory) / "pipeline.tar.gz"
        subprocess.run(["tar", "-czf", str(tar), "-C", str(REPO), *sources], check=True)
        udf = build_udf(directory)
        staging = f"{ROOT}/app/.staging-{version}"
        hdfs("-mkdir", "-p", staging)
        hdfs("-put", str(tar), udf, str(HERE / "workflow.xml"), str(HERE / "coordinator.xml"),
             str(HERE / "step.sh"), str(HERE / "recovery.xml"), str(REPO / "M06/pig/analytics.pig"),
             str(REPO / "M06/pig/shared.pig"),
             "/etc/gomo/hadoop/tez-site.xml", staging)
        hdfs("-mv", staging, app)
    print(f"DEPLOYED	{NAMENODE}{app}", flush=True)


def stage_checkpoint(checkpoint):
    content = checkpoint.read_bytes()
    version = digest(content)
    folder = f"{ROOT}/checkpoints"
    target = f"{folder}/{version}.pt"
    if not exists(target):
        hdfs("-mkdir", "-p", folder)
        try:
            dfs("-put", "-", target, data=content)
        except subprocess.CalledProcessError:
            if not exists(target):
                raise
    if digest(dfs("-cat", target)) != version:
        raise ValueError(f"Forecast checkpoint checksum mismatch: {target}")
    return version


def submit(args):
    app = f"{NAMENODE}{ROOT}/app/{args.version}"
    enabled = str(args.enable_recovery).lower()
    cutoff = getattr(args, "recovery_cutoff", "none")
    config = policy(enabled, args.model_version, args.recovery_timeout, cutoff, app)
    forecast = "none" if getattr(args, "analytics_request", None) else stage_checkpoint(args.forecast_checkpoint)
    properties = {"nameNode": NAMENODE, "resourceManager": RM, "app": app,
                  "snapshot": args.snapshot, "sensorMetadata": args.metadata_version,
                  "forecastCheckpointSha256": forecast,
                  "recoveryEnabled": enabled, "recoveryModel": config["model_version"],
                  "recoveryTimeout": config["timeout_seconds"], "recoveryCutoff": config["cutoff"] or "none",
                  "user.name": "gomo", "oozie.use.system.libpath": "true"}
    if args.command == "workflow":
        properties.update(window=args.window or "none", refresh=str(args.refresh_sensors).lower(),
                          force=str(args.force).lower(), failure=args.failure, analyticsRequest=args.analytics_request or "none")
        properties["oozie.wf.application.path"] = app
    else:
        properties.update(start=args.start, end=args.end)
        properties["oozie.coord.application.path"] = app + "/coordinator.xml"
        if getattr(args, "hourly_replay", False):
            # Preserve the deployed workflow and the live 15-minute schedule.
            source = dfs("-cat", f"{ROOT}/app/{args.version}/coordinator.xml")
            if source.count(b"${coord:minutes(15)}") != 1:
                raise ValueError("Unexpected coordinator frequency")
            hourly = source.replace(b"${coord:minutes(15)}", b"${coord:hours(1)}").replace(
                b'gomo-quarter-hour', b'gomo-hourly-replay')
            folder = f"{ROOT}/replay/{digest(hourly)}"
            target = folder + "/coordinator.xml"
            if not exists(target):
                dfs("-mkdir","-p",folder)
                dfs("-put","-",target,data=hourly)
            if dfs("-cat",target) != hourly:
                raise ValueError("Replay Coordinator checksum mismatch")
            properties["oozie.coord.application.path"] = NAMENODE + target
    with TemporaryDirectory(prefix="gomo-m07-job-") as tmp:
        config = Path(tmp) / "job.properties"
        config.write_text("".join(f"{key}={value}\n" for key, value in properties.items()), encoding="utf-8")
        print(command("oozie", "job", "-config", str(config), "-run").strip(), flush=True)


def status(job):
    api = f"{OOZIE}/v2/job/{job}?{urlencode({'show': 'info', 'user.name': 'gomo'})}"
    with urlopen(api, timeout=20) as response:
        return json.load(response)


def identifier(value):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", value):
        raise argparse.ArgumentTypeError("expected an identifier with letters, numbers, hyphens or underscores")
    return value


def metadata_version(value):
    if value != "default" and not re.fullmatch(r"[0-9a-f]{64}", value):
        raise argparse.ArgumentTypeError("expected the sensor metadata SHA-256 or 'default'")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__, fromfile_prefix_chars="@")
    commands = parser.add_subparsers(dest="command", required=True)
    install = commands.add_parser("deploy")
    install.add_argument("--version", required=True, type=identifier)
    install.add_argument("--reuse-sharelib", action="store_true")
    workflow = commands.add_parser("workflow")
    scope = workflow.add_mutually_exclusive_group(required=True)
    scope.add_argument("--window", help="Raw path ending in year=YYYY/month=MM/day=DD/hour=HH")
    scope.add_argument("--analytics-request", type=path, help="HDFS JSON selecting verified Clean and optional Recovered for replay")
    workflow.add_argument("--refresh-sensors", action="store_true")
    workflow.add_argument("--force", action="store_true")
    workflow.add_argument("--recovery-cutoff", default="none", help="Madrid wall-clock cutoff, defaults to target end")
    workflow.add_argument("--failure", choices=("none", "clean-version", "pig", "after-pig", "after-archive",
                                               "recovery-error", "recovery-version"), default="none")
    coordinator = commands.add_parser("coordinator")
    coordinator.add_argument("--start", required=True)
    coordinator.add_argument("--end", required=True)
    coordinator.add_argument("--hourly-replay", action="store_true", help="One tick per closed hour for bounded historical replay")
    for sub in (workflow, coordinator):
        sub.add_argument("--version", required=True, type=identifier)
        sub.add_argument("--snapshot", type=identifier, default=SNAPSHOT)
        sub.add_argument("--metadata-version", type=metadata_version, default="default")
        sub.add_argument("--forecast-checkpoint", type=Path, default=REPO / "model_du_bao/best_model.pt",
                         help="Local M10 checkpoint to pin on HDFS for the workflow or Coordinator")
        sub.add_argument("--enable-recovery", action="store_true")
        sub.add_argument("--model-version", default="none")
        sub.add_argument("--recovery-timeout", type=int, default=600, help="Recovery budget in seconds")
    info = commands.add_parser("info")
    info.add_argument("id", type=identifier)
    outcome = commands.add_parser("outcome", help="Compare M06 and its verified M08 archive")
    outcome.add_argument("id", type=identifier)
    ready = commands.add_parser("ready")
    ready.add_argument("--date", required=True, type=date.fromisoformat)

    args = parser.parse_args()
    if args.command == "deploy":
        deploy(args.version, reuse_sharelib=args.reuse_sharelib)
    elif args.command == "info":
        print(json.dumps(status(args.id), indent=2))
    elif args.command == "outcome":
        from M07.outcome import report
        print(json.dumps(report(args.id), indent=2))
    elif args.command == "ready":
        sync(args.date)
    else:
        submit(args)


if __name__ == "__main__":
    main()
