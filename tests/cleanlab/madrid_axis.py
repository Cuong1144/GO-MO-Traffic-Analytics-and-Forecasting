"""Reconcile the Madrid model axis with cached open data. Never publish events."""
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET

BASE = Path('tests/runtime/lab')


def compare(ids, rows, snapshots):
    counts = Counter()
    good = Counter()
    seen = set()
    expected = {f'2022-05-10 {h:02}:{m:02}:00' for h in range(8,11) for m in range(0,60,15)}
    for row in rows:
        sid, stamp = int(row[0]), row[1]
        if sid not in ids:
            continue
        if stamp not in expected or (sid,stamp) in seen:
            raise ValueError('Duplicate or unexpected quarter')
        seen.add((sid,stamp))
        counts[sid] += 1
        if row[5:] == ['N','0']:
            good[sid] += 1
    if not ids or any(counts[i]!=12 for i in ids) or not snapshots:
        raise ValueError('Incomplete evidence')
    return [(i,counts[i],good[i],sum(i in s for s in snapshots)) for i in sorted(ids)]


if __name__ == '__main__':
    axis = json.loads(Path('tests/runtime/lambda2_a18/e2e2/axis.json').read_bytes())
    ids = set(axis['ids'])
    if len(ids)!=4439 or len(axis['ids'])!=4439 or hashlib.sha256(
            Path('model_du_bao/best_model.pt').read_bytes()).hexdigest()!=axis['checkpoint']:
        raise ValueError('Model mismatch')
    xml = BASE/'observations'
    snapshots = {}
    for line in (xml/'measure.jsonl').read_text().splitlines():
        meta = json.loads(line)
        if 'sha' not in meta:
            continue
        data = (xml/(meta['sha']+'.xml')).read_bytes()
        if hashlib.sha256(data).hexdigest()!=meta['sha']:
            raise ValueError('Snapshot mismatch')
        tree = ET.fromstring(data)
        snapshots[tree.findtext('fecha_hora')] = {int(x.findtext('idelem')) for x in tree.findall('pm')}
    with (BASE/'may3.csv').open() as f:
        report = compare(ids,csv.reader(f),list(snapshots.values()))
    with (BASE/'madrid-axis.csv').open('w',newline='') as f:
        w = csv.writer(f)
        w.writerow(['idelem','quarters','normal_not_interpolated','xml_timestamps_present'])
        w.writerows(report)
    (BASE/'idelem.txt').write_text(''.join(f'{i}\n' for i in sorted(ids)))
    print(dict(ids=len(ids),xml_times=len(snapshots),missing_all=sum(not r[3] for r in report),
               normal_all=sum(r[2]==12 for r in report),normal=sum(r[2] for r in report),decision='HOLD'))
