"""Local LAB only. Match G08 Hive totals to the cleaned input before G04."""
from collections import defaultdict
import json
import os
from pathlib import Path
import socket
import subprocess
from uuid import uuid4

import pyarrow as pa
from pyarrow import orc
from M16.raw import store
from M08.shared_checks import total


def start(cleanrows, qrows):
    if (os.environ.get("WSL_DISTRO_NAME") != "GO-MO-R1-LAB"
            or [name for _, name in socket.if_nameindex()] != ["lo"]
            or not os.path.samefile("/proc/self/ns/net", "/run/netns/r1isolated")):
        raise RuntimeError("Requires the private LAB network")
    tag = "lab_history_" + uuid4().hex[:12]
    folder = "/gomo/v2/" + tag
    expected = defaultdict(list)
    for _, payload in cleanrows:
        d = json.loads(payload)
        expected[d["event_time"][:13]].append(d["traffic_intensity"])
    reference = {h: (len(v), sum(x is not None for x in v), int(total(v)))
                 for h, v in expected.items()}
    if len(reference) != 3:
        raise RuntimeError("Expected three hours")
    values = [json.loads(x) for x in qrows]
    table = pa.table({"event_hour": [x["event_time"][:13] for x in values],
                      "sid": [x["sensor_id"] for x in values],
                      "rate": [x["traffic_intensity"] for x in values],
                      "event_id": [x["event_id"] for x in values]})
    sink = pa.BufferOutputStream()
    orc.write_table(table, sink)
    store(folder + "/input/part-00000.orc", sink.getvalue().to_pybytes())
    sql = Path("/tmp/history.hql")
    sql.write_text(f"""
SET hive.execution.engine=tez;
SET hive.server2.in.place.progress=false;
CREATE DATABASE {tag};
CREATE EXTERNAL TABLE {tag}.w2(event_hour string,sid bigint,rate bigint,event_id string)
STORED AS ORC LOCATION '{folder}/input';
SELECT event_hour,count(*),count(rate),sum(rate),count(distinct event_id)
FROM {tag}.w2 GROUP BY event_hour;
""")
    with open("/tmp/batch.log", "w") as f:
        proc = subprocess.Popen(["beeline", "-u", "jdbc:hive2://127.0.0.1:10000/default",
                                 "-n", "gomo", "--silent=true", "--showHeader=false",
                                 "--outputformat=tsv2", "-f", str(sql)],
                                stdout=f, stderr=subprocess.STDOUT,
                                env=dict(os.environ, JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=2",
                                         HADOOP_HEAPSIZE="256"))
    return proc, tag, reference


def verify(job):
    proc, tag, expected = job
    result = {}
    lines = Path("/tmp/batch.log").read_text(errors="replace").splitlines()
    if proc.returncode != 0:
        raise RuntimeError("Hive failed " + str(proc.returncode) + str(lines[-8:])[:950])
    for line in lines:
        fields = line.split("\t")
        if fields[0] not in expected:
            continue
        h, count, valid, amount, ids = fields
        if count != ids or h in result:
            raise ValueError("Duplicate rows or hours")
        result[h] = (int(count), int(valid), int(amount))
    if expected != result:
        raise ValueError((expected, result))
    return dict(database=tag, hours=result, matched=len(result))
