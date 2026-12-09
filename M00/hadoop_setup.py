#!/usr/bin/env python3
"""Configure a single GO-MO node with its own data directory."""
import os
from pathlib import Path
import subprocess
import xml.etree.ElementTree as ET

CONFIG = Path("/etc/gomo")
STATE = Path("/var/lib/gomo")
HADOOP = Path("/opt/gomo/hadoop")
ENV = {
    "JAVA_HOME": "/usr/lib/jvm/java-8-openjdk-amd64",
    "HADOOP_HOME": str(HADOOP),
    "HADOOP_CONF_DIR": str(CONFIG / "hadoop"),
    "HADOOP_LOG_DIR": "/var/log/gomo",
    "HADOOP_PID_DIR": str(STATE / "pids"),
    "YARN_LOG_DIR": "/var/log/gomo",
    "YARN_PID_DIR": str(STATE / "pids"),
    "HADOOP_HEAPSIZE_MAX": "512m",
}
FILES = {
    "core-site.xml": {
        "fs.defaultFS": "hdfs://127.0.0.1:19000",
        "hadoop.proxyuser.gomo.hosts": "127.0.0.1,localhost",
        "hadoop.proxyuser.gomo.users": "gomo",
        "hadoop.tmp.dir": str(STATE / "tmp"),
    },
    "hdfs-site.xml": {
        "dfs.replication": "1",
        "dfs.namenode.name.dir": "file:///var/lib/gomo/hdfs/name",
        "dfs.datanode.data.dir": "file:///var/lib/gomo/hdfs/data",
        "dfs.namenode.http-address": "127.0.0.1:19870",
        "dfs.datanode.address": "127.0.0.1:19866",
        "dfs.datanode.ipc.address": "127.0.0.1:19867",
        "dfs.datanode.http.address": "127.0.0.1:19864",
        "dfs.datanode.hostname": "127.0.0.1",
        "dfs.client.use.datanode.hostname": "true",
    },
    "yarn-site.xml": {
        "yarn.resourcemanager.hostname": "127.0.0.1",
        "yarn.resourcemanager.webapp.address": "127.0.0.1:18088",
        "yarn.nodemanager.webapp.address": "127.0.0.1:18042",
        "yarn.nodemanager.aux-services": "mapreduce_shuffle",
        "yarn.nodemanager.env-whitelist": "JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,"
                                          "HADOOP_CONF_DIR,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME,"
                                          "PATH,LANG,TZ,CLASSPATH_PREPEND_DISTCACHE",
        "yarn.nodemanager.resource.memory-mb": "4096",
        "yarn.nodemanager.resource.cpu-vcores": "2",
        "yarn.scheduler.minimum-allocation-mb": "512",
        "yarn.scheduler.maximum-allocation-mb": "4096",
        "yarn.nodemanager.vmem-check-enabled": "false",
        "yarn.nodemanager.local-dirs": str(STATE / "yarn/local"),
        "yarn.nodemanager.log-dirs": "/var/log/gomo/containers",
        "yarn.log-aggregation-enable": "true",
    },
    "mapred-site.xml": {
        "mapreduce.framework.name": "yarn",
        "mapreduce.application.classpath": "$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*,"
                                            "$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*",
        "mapreduce.map.memory.mb": "768",
        "mapreduce.reduce.memory.mb": "768",
        "mapreduce.map.java.opts": "-Xmx512m",
        "mapreduce.reduce.java.opts": "-Xmx512m",
        "yarn.app.mapreduce.am.resource.mb": "768",
        "yarn.app.mapreduce.am.command-opts": "-Xmx512m",
        "mapreduce.jobhistory.address": "127.0.0.1:11020",
        "mapreduce.jobhistory.webapp.address": "127.0.0.1:19888",
    },
}
for component in ("COMMON", "HDFS", "YARN", "MAPRED"):
    ENV[f"HADOOP_{component}_HOME"] = str(HADOOP)


def write_xml(path, settings):
    parent = ET.Element("configuration")
    for key, val in settings.items():
        prop = ET.SubElement(parent, "property")
        ET.SubElement(prop, "name").text = key
        ET.SubElement(prop, "value").text = val
    ET.indent(parent)
    ET.ElementTree(parent).write(path, encoding="utf-8", xml_declaration=True)


def service(name, command, after=(), extra_env=None, wait_for=None):
    dependencies = "".join(f"After={dependency}\nRequires={dependency}\n" for dependency in after)
    environment = "".join(f'Environment="{key}={value}"\n' for key, value in (extra_env or {}).items())
    if wait_for:
        environment += f"TimeoutStartSec=390\nExecStartPre=/bin/bash /etc/gomo/wait-ready.sh {wait_for}\n"
    path = Path(f"/etc/systemd/system/{name}.service")
    path.write_text(f"""[Unit]
Description=GO-MO {name}
After=network.target
{dependencies}
[Service]
Type=simple
User=gomo
Group=gomo
WorkingDirectory=/var/lib/gomo
EnvironmentFile=/etc/gomo/hadoop.env
{environment}ExecStart={command}
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
""")


def run(*args, **kw):
    return subprocess.run(args, check=True, **kw)


def main():
    if os.geteuid() != 0 or not (HADOOP / "bin/hdfs").is_file():
        raise SystemExit("Install the Hadoop archive and run this step as root.")
    conf = CONFIG / "hadoop"
    conf.mkdir(exist_ok=True)
    (CONFIG / "wait-ready.sh").write_bytes(Path(__file__).with_name("wait-ready.sh").read_bytes())
    for name in ("hadoop-env.sh", "yarn-env.sh", "mapred-env.sh", "log4j.properties",
                 "capacity-scheduler.xml"):
        source = HADOOP / "etc/hadoop" / name
        if source.is_file() and not (conf / name).exists():
            (conf / name).write_bytes(source.read_bytes())
    scheduler = conf / "capacity-scheduler.xml"
    tree = ET.parse(scheduler)
    limit = tree.find("./property[name='yarn.scheduler.capacity.maximum-am-resource-percent']/value")
    if limit is None:
        raise RuntimeError("Missing YARN AM resource limit")
    # Two 1 GiB application masters can coexist on this 4 GiB node.
    limit.text = "0.5"
    tree.write(scheduler, encoding="utf-8", xml_declaration=True)
    for name, settings in FILES.items():
        write_xml(conf / name, settings)
    (CONFIG / "hadoop.env").write_text("".join(f"{key}={value}\n" for key, value in ENV.items()))
    name_dir = STATE / "hdfs/name"
    run("install", "-d", "-o", "gomo", "-g", "gomo", "-m", "750", name_dir, STATE / "hdfs/data")
    if not (name_dir / "current/VERSION").exists():
        if any(name_dir.iterdir()) or any((STATE / "hdfs/data").iterdir()):
            raise SystemExit("Existing HDFS files found without NameNode VERSION. Refusing to format.")
        run("runuser", "-u", "gomo", "--", "env", *(f"{key}={value}" for key, value in ENV.items()),
            HADOOP / "bin/hdfs", "namenode", "-format", "-nonInteractive")
    service("gomo-namenode", f"{HADOOP}/bin/hdfs namenode")
    service("gomo-datanode", f"{HADOOP}/bin/hdfs datanode", ["gomo-namenode.service"])
    service("gomo-resourcemanager", f"{HADOOP}/bin/yarn resourcemanager")
    service("gomo-nodemanager", f"{HADOOP}/bin/yarn nodemanager", ["gomo-resourcemanager.service"])
    service("gomo-historyserver", f"{HADOOP}/bin/mapred historyserver", ["gomo-namenode.service"])
    run("systemctl", "daemon-reload")
    run("systemctl", "enable", "--now", "gomo-namenode", "gomo-datanode",
        "gomo-resourcemanager", "gomo-nodemanager", "gomo-historyserver")


if __name__ == "__main__":
    main()

