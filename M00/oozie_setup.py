#!/usr/bin/env python3
"""Set up the signed openEuler build of Oozie 5.2.1 on a single-node GO-MO server."""
from pathlib import Path
import shutil
from hadoop_setup import CONFIG, ENV, HADOOP, STATE, run, service, write_xml

root = Path("/opt/gomo/oozie-rpm")
home = root / "usr/share/oozie"
dist = Path("/opt/gomo/dist")
if not home.exists():
    run("apt-get", "install", "-y", "rpm", "rpm2cpio", "cpio")
    url = "https://repo.huaweicloud.com/openeuler/openEuler-24.03-LTS-SP4/EPOL/main/x86_64/Packages/oozie-5.2.1-4.oe2403sp4.noarch.rpm"
    run("curl", "-fL", "--retry", "2", url, "-o", dist/"oozie.rpm")
    run("curl", "-fL", "https://repo.openeuler.org/openEuler-24.03-LTS-SP4/OS/x86_64/RPM-GPG-KEY-openEuler", "-o", dist/"euler.key")
    root.mkdir(exist_ok=True)
    run("rpm", "--dbpath", STATE/"rpmkeys", "--import", dist/"euler.key")
    run("rpmkeys", "--dbpath", STATE/"rpmkeys", "--checksig", dist/"oozie.rpm")
    run("bash", "-o", "pipefail", "-c", "rpm2cpio /opt/gomo/dist/oozie.rpm | cpio -idm --quiet", cwd=root)

conf = CONFIG/"oozie"
shutil.copytree(root/"etc/oozie", conf, dirs_exist_ok=True)
data = STATE/"oozie"
log = Path("/var/log/gomo/oozie")
jetty = home/"embedded-oozie-server"
for path in (data, log, data/"temp", data/"work"):
    run("install", "-d", "-o", "gomo", "-g", "gomo", path)

def link(path, to):
    if path.is_symlink():
        path.unlink()
    if not path.exists():
        path.symlink_to(to)

for path, to in [(home/"conf", conf), (home/"data", data), (home/"logs", log),
                 (jetty/"temp", data/"temp"), (jetty/"work", data/"work"), (jetty/"logs", log)]:
    link(path, to)
lib = jetty/"webapp/WEB-INF/lib"
# Embedded Jetty registers its servlets and authentication filters programmatically.
descriptor = lib.parent/"web.xml"
if descriptor.exists():
    descriptor.rename(descriptor.with_suffix(".tomcat"))
link(home/"lib", lib)
for old in lib.glob("hadoop-*-2.6.0.jar"):
    old.rename(old.with_suffix(".disabled"))
link(jetty/"dependency/hadoop-auth-3.3.6.jar", HADOOP/"share/hadoop/common/lib/hadoop-auth-3.3.6.jar")
for jar in (HADOOP/"share/hadoop/client").glob("hadoop-client-*.jar"):
    if "minicluster" in jar.name:
        if (lib/jar.name).is_symlink():
            (lib/jar.name).unlink()
        continue
    link(lib/jar.name, jar)
write_xml(conf/"oozie-site.xml", {
    "oozie.base.url": "http://127.0.0.1:11000/oozie",
    "oozie.http.hostname": "127.0.0.1",
    "oozie.service.HadoopAccessorService.hadoop.configurations": "*=/etc/gomo/hadoop",
    "oozie.service.JPAService.jdbc.url": f"jdbc:derby:{data}/oozie-db;create=true",
    "oozie.service.JPAService.jdbc.driver": "org.apache.derby.jdbc.EmbeddedDriver",
})
environment = {"OOZIE_CONFIG": str(conf), "OOZIE_DATA": str(data), "OOZIE_LOG": str(log),
               "OOZIE_HTTP_HOSTNAME": "127.0.0.1", "JETTY_OPTS": "-Xmx512m -XX:ActiveProcessorCount=2"}
if not (data/"schema-created").exists():
    run("runuser", "-u", "gomo", "--", "env", *(f"{k}={v}" for k,v in {**ENV, **environment}.items()),
        home/"bin/ooziedb.sh", "create", "-sqlfile", data/"schema.sql", "-run", cwd=data)
    (data/"schema-created").touch()
hdfs = ["runuser", "-u", "gomo", "--", "env", *(f"{k}={v}" for k, v in ENV.items()),
        HADOOP/"bin/hdfs"]
run(*hdfs, "dfsadmin", "-safemode", "wait")
share = "/user/gomo/share/lib/lib_20261207000000/oozie"
run(*hdfs, "dfs", "-mkdir", "-p", share)
run(*hdfs, "dfs", "-put", "-f", lib/"oozie-sharelib-oozie-5.2.1.jar", share + "/")
service("gomo-oozie", f"{home}/bin/oozied.sh run", ["gomo-namenode.service"], environment,
        wait_for="hdfs")
run("systemctl", "daemon-reload")
run("systemctl", "enable", "--now", "gomo-oozie")
