"""Read one isolated V2 run. Invoked inside its network namespace by gomo.py."""
from contextlib import closing
import json
import os
from pathlib import Path
import re
import sqlite3
import sys


def read(path):
    return json.loads(path.read_bytes())


def snapshot(run):
    if (os.environ.get('WSL_DISTRO_NAME') != 'GO-MO-R1-LAB'
            or not os.path.samefile('/proc/self/ns/net', '/run/netns/r1isolated')
            or not re.fullmatch(r'e2e[1-9][0-9]{0,3}', run)):
        raise RuntimeError('Invalid deployment or run')
    base = Path('tests/runtime/lambda2_a18') / run
    work = Path('/var/lib/gomo/v2') / run
    axis = read(base / 'axis.json')
    d = read(work / 'status.json')
    if d['stream'] != axis['stream']:
        raise ValueError('Mixed streams')
    groups = {}
    for part in d['partitions']:
        branch = part['branch']
        if not re.fullmatch('G0[1-8]', branch):
            raise ValueError('Invalid branch')
        totals = groups.setdefault(branch, [0,0,0])
        for i,key in enumerate(('committed','end','lag')):
            totals[i] += part[key]
    history = []
    with (base / 'm17.jsonl').open('rb') as log:
        for line in log:
            if not line.endswith(b'\n'):
                break
            item = json.loads(line)
            if item['seq'] > d['seq']:
                break
            history.append([item['seq'],sum(p['lag'] for p in item['partitions']),
                            item['m07']['state']])
    if not history:
        raise ValueError('Waiting for first sample')
    minutes = []
    if (work / 'speed.sqlite.ready').exists():
        with closing(sqlite3.connect((work/'speed.sqlite').as_uri()+'?mode=ro',
                                    uri=True,timeout=.3)) as db:
            db.execute('PRAGMA query_only=1')
            minutes = db.execute("""SELECT b.revision,b.event,o.flow,o.occupancy,o.speed
                FROM minute_batch b JOIN observation o ON b.stream=o.stream
                AND b.event=o.event AND o.sid=1001 WHERE b.stream=? ORDER BY b.revision""",
                (d['stream'],)).fetchall()

    def receipt(name):
        path = base / (name+'.json')
        return read(path) if path.exists() else {}

    return dict(at=d['at_ms'],seq=d['seq'],stream=d['stream'],batch=d['m07']['state'],
                alerts=d['alerts'],positions=len(d['partitions']),groups=dict(sorted(groups.items())),
                lag=sum(row[2] for row in groups.values()),count=len(set(axis['ids'])),
                minutes=minutes,history=history,points=receipt('05-sinks').get('grid',0),
                hours=[h['delta'] for h in receipt('08-batch').get('comparisons',[])],
                jobs=[j['state'] for j in receipt('schedule').get('jobs',[])],
                sealed=receipt('sealed').get('status'))


if __name__=='__main__':
    print(json.dumps(snapshot(sys.argv[1])))
