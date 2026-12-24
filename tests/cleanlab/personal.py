"""Personal V2 checks run exclusively on the local receipts, never on P0 services."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from audit import BASE, lines, require, simulation


def read(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def check(run):
    require(re.fullmatch(r'e2e[1-9][0-9]{0,3}',run),'invalid LAB run')
    path = BASE/run
    metrics = simulation(path, verify_recovery=True)
    axis = read(path/'axis.json')
    stream = axis['stream']
    require(stream.startswith('sim_'+run+'_'), 'wrong simulation')
    require(len(set(axis['ids'])) == len(axis['ids']) == 4439, 'sensor IDs')
    receipts = {}
    for f in sorted(path.glob('[0-9][0-9]-*.json')):
        obj = read(f)
        require(obj['run']==run and obj['status']=='PASS' and obj['stream']==stream,f.name)
        receipts[f.stem]=obj
    speed = receipts['04-speed']
    sink = receipts['05-sinks']
    offsets = receipts['02-raw']['offsets']
    require(sum(offsets)==799020 and len(offsets)==3 and
            offsets == [speed['positions'][str(i)] for i in range(3)] ==
            receipts['12-verify']['offsets'], 'Kafka partition totals')
    require(speed['minutes']==180 and speed['keys']==799020 and
            speed['frames']==sink['frames'] and len(set(speed['frames']))==12,'windows')
    require(speed['w2']==receipts['07-clean']['keys']==receipts['06-g07']['rows']==53268,
            'quarter-hour and forecast row counts')
    require(sink['checkpoint']==axis['checkpoint']==hashlib.sha256(
        Path('model_du_bao/best_model.pt').read_bytes()).hexdigest(), 'checkpoint')
    samples = lines(path/'m17.jsonl')
    require(all(not x['faults'] and not x['unavailable'] for x in samples),
            'M17 fault or unavailable source')
    ui = read(BASE/('ui-'+stream+'.json'))
    require(ui['stream']==stream and ui['fid']==sink['fid'] and len(ui['rows'])==12,'Chrome forecast')
    reader = read(path/'lab-reader.json')
    require(reader['runtime']['failed']==0 and reader['runtime']['running'] is None
            and reader['runtime']['published']==stream,'reader not ready')
    return dict(run=run,stream=stream,forecast=sink['fid'],offsets=offsets,
                w1_p95_seconds=speed['w1_p95_s'],browser_horizons=len(ui['rows']),**metrics)


def unchanged(before, after):
    a,b = [read(BASE/(prefix+'-offsets.json')) for prefix in (before,after)]
    require(a['stable'] and b['stable'] and a['positions']==b['positions']
            and a['aligned']==b['aligned']==45,'P0 Kafka changed')
    a,b = [read(BASE/(prefix+'-p0.json')) for prefix in (before,after)]
    for key in ('queue','forecast','run','runtime','points','matched_hours'):
        require(a[key]==b[key],'P0 changed '+key)
    for name,unit in a['units'].items():
        require(b['units'][name]['ActiveState']=='active','P0 inactive')
        if name.endswith('.service'):
            require(unit==b['units'][name],'P0 process changed')
    return dict(run=b['run'],positions=45,unchanged=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('run')
    args=parser.parse_args()
    print(json.dumps(dict(personal_v2=check(args.run),
                          p0=unchanged('personal-before','personal-after')),indent=2))
