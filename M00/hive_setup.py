#!/usr/bin/env python3
"""Configure GO-MO Hive, the MySQL catalog, and the Tez runtime."""
import grp
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys

from hadoop_setup import CONFIG, ENV, HADOOP, STATE, run, service, write_xml

BASE = Path("/opt/gomo")
HIVE = BASE / "hive"
TEZ = BASE / "tez"
JDBC_VERSION = "8.4.0"
JDBC_NAME = f"mysql-connector-j-{JDBC_VERSION}.jar"
JDBC = BASE / "dist" / JDBC_NAME
JDBC_URL = f"https://repo.maven.apache.org/maven2/com/mysql/mysql-connector-j/{JDBC_VERSION}/{JDBC_NAME}"
TEZ_CP = f"{TEZ}/*:{TEZ}/lib/*"


def private_path(path, contents):
    path.touch(mode=0o640, exist_ok=True)
    os.chown(path, 0, grp.getgrnam("gomo").gr_gid)
    path.chmod(0o640)
    path.write_text(contents)


def password(path):
    if not path.exists():
        private_path(path, secrets.token_hex(24))
    value = path.read_text()
    if not re.fullmatch(r"[0-9a-f]{48}", value):
        raise RuntimeError(f"Unexpected content in {path}")
    return value


def mysql_setup():
    hive_password = password(STATE / "mysql-hive.password")
    sqoop_password = password(STATE / "mysql-sqoop.password")
    statements = f"""
CREATE DATABASE IF NOT EXISTS gomo_metastore CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS gomo_sensors CHARACTER SET utf8mb4;
CREATE USER IF NOT EXISTS 'gomo_hive'@'localhost' IDENTIFIED BY '{hive_password}';
CREATE USER IF NOT EXISTS 'gomo_sqoop'@'localhost' IDENTIFIED BY '{sqoop_password}';
GRANT ALL ON gomo_metastore.* TO 'gomo_hive'@'localhost';
GRANT SELECT ON gomo_sensors.* TO 'gomo_sqoop'@'localhost';
"""
    run("mysql", input=statements, text=True)
    return hive_password


def install_connector():
    if not JDBC.exists():
        part = JDBC.with_suffix(".part")
        run("curl", "-fsSL", "--retry", "2", JDBC_URL, "-o", part)
        expected = subprocess.check_output(["curl", "-fsSL", JDBC_URL + ".sha1"], text=True).strip()
        result = subprocess.check_output(["sha1sum", part], text=True).split()[0]
        if result != expected:
            raise RuntimeError("MySQL Connector/J checksum mismatch")
        part.rename(JDBC)
    for app in (HIVE, BASE / "sqoop"):
        if app.is_dir():
            target = app / "lib" / JDBC_NAME
            if not target.exists():
                target.symlink_to(JDBC)
    lang = HIVE / "lib/commons-lang-2.6.jar"
    target = BASE / "sqoop/lib" / lang.name
    if lang.exists() and target.parent.is_dir() and not target.exists():
        target.symlink_to(lang)


def gomo(*args):
    return run("runuser", "-u", "gomo", "--", "env",
               *(f"{key}={value}" for key, value in ENV.items()), *args)


def main():
    if os.geteuid() != 0:
        raise SystemExit("Run this step as root.")
    install_connector()
    hive_password = mysql_setup()
    if sys.argv[1:] == ["--mysql-only"]:
        return
    if not (HIVE / "bin/hive").is_file() or not (TEZ / "lib").is_dir():
        raise SystemExit("Install the Hive and Tez archives first.")
    guava = next((HADOOP / "share/hadoop/common/lib").glob("guava-*.jar"))
    for bundled in (HIVE / "lib").glob("guava-*.jar"):
        if bundled.name != guava.name:
            bundled.unlink()
    target = HIVE / "lib" / guava.name
    if not target.exists():
        target.symlink_to(guava)

    conf = CONFIG / "hive"
    conf.mkdir(exist_ok=True)
    write_xml(CONFIG / "hadoop/tez-site.xml", {
        "tez.lib.uris": "hdfs:///gomo/lib/tez-runtime.tar.gz",
        "tez.use.cluster.hadoop-libs": "true",
        "tez.am.resource.memory.mb": "768",
        "tez.task.resource.memory.mb": "768",
    })
    tarball = BASE / "dist" / "tez-runtime.tar.gz"
    retired = BASE / "dist/tez-original-jars"
    retired.mkdir(exist_ok=True)
    for old in (TEZ / "lib").glob("hadoop-*-3.3.1.disabled"):
        old.rename(retired / old.with_suffix(".jar").name)
    for bundled in (TEZ / "lib").glob("hadoop-*-3.3.1.jar"):
        replacement = next((HADOOP / "share/hadoop").rglob(bundled.name.replace("3.3.1", "3.3.6")))
        bundled.rename(retired / bundled.name)
        if not (bundled.parent / replacement.name).exists():
            (bundled.parent / replacement.name).symlink_to(replacement)
    jars = [p.name for p in TEZ.glob("*.jar") if "example" not in p.name]
    # Pig 0.18 ships Tez 0.10.3 and Protobuf 3. Use the same pair as the YARN runtime.
    pig_lib = BASE / "pig/lib"
    if pig_lib.is_dir():
        originals = BASE / "dist/pig-original-jars"
        originals.mkdir(exist_ok=True)
        for old in [*pig_lib.glob("h3/tez-*-0.10.3.jar"), *pig_lib.glob("protobuf-java-3.*.jar")]:
            old.rename(originals / old.name)
    run("tar", "--dereference", "--exclude=*.disabled", "-czf", tarball, "-C", TEZ, "lib", *jars)
    hdfs = HADOOP / "bin/hdfs"
    gomo("timeout", "120", hdfs, "dfsadmin", "-safemode", "wait")
    gomo(hdfs, "dfs", "-mkdir", "-p", "/gomo/lib", "/gomo/warehouse", "/tmp", "/user/gomo")
    gomo(hdfs, "dfs", "-put", "-f", tarball, "/gomo/lib/tez-runtime.tar.gz")

    site = conf / "hive-site.xml"
    private_path(site, "")
    write_xml(site, {
        "javax.jdo.option.ConnectionURL": "jdbc:mysql://127.0.0.1:13306/gomo_metastore"
                                           "?sslMode=DISABLED&allowPublicKeyRetrieval=true",
        "javax.jdo.option.ConnectionDriverName": "com.mysql.cj.jdbc.Driver",
        "javax.jdo.option.ConnectionUserName": "gomo_hive",
        "javax.jdo.option.ConnectionPassword": hive_password,
        "hive.metastore.schema.verification": "true",
        "hive.metastore.warehouse.dir": "/gomo/warehouse",
        "hive.metastore.uris": "thrift://127.0.0.1:19083",
        "hive.server2.thrift.bind.host": "127.0.0.1",
        "hive.server2.thrift.port": "10000",
        "hive.server2.enable.doAs": "false",
        "hive.server2.tez.initialize.default.sessions": "false",
        "hive.tez.container.size": "1024",
        "hive.tez.java.opts": "-Xmx640m",
        "hive.execution.engine": "tez",
    })
    version = subprocess.check_output([
        "mysql", "-Nse", "SELECT COUNT(*) FROM information_schema.tables "
                         "WHERE table_schema='gomo_metastore' AND table_name='VERSION'"
    ], text=True).strip()
    install_env = ["env", f"HIVE_CONF_DIR={conf}", f"HADOOP_CLASSPATH={TEZ_CP}"]
    if version == "0":
        gomo(*install_env, HIVE / "bin/schematool", "-dbType", "mysql", "-initSchema")
    gomo(*install_env, HIVE / "bin/schematool", "-dbType", "mysql", "-validate")

    hive_env = {"HIVE_CONF_DIR": str(conf), "HADOOP_CLASSPATH": TEZ_CP}
    service("gomo-metastore", f"{HIVE}/bin/hive --service metastore -p 19083",
            ["mysql.service", "gomo-namenode.service"], hive_env, wait_for="hdfs")
    service("gomo-hiveserver2", f"{HIVE}/bin/hiveserver2", ["gomo-metastore.service"], hive_env,
            wait_for="metastore")
    run("systemctl", "daemon-reload")
    run("systemctl", "enable", "--now", "gomo-metastore", "gomo-hiveserver2")


if __name__ == "__main__":
    main()

