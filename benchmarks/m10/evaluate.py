"""Rolling-origin evaluation with a common mask, streaming reductions and no live clients."""
import csv
import json
import sys
from pathlib import Path
import numpy as np
from prepare import WORK, ROOT, SHA, START, STOP, H, N, DAY, require
from metrics import METHODS, TARGETS, baseline, metrics, score, time_segments

OUT = Path(__file__).resolve().parent
W = STOP-START-H+1


def write(name,rows):
    with (OUT/name).open('w',encoding='utf8',newline='') as f:
        w = csv.DictWriter(f,fieldnames=rows[0],lineterminator='\n')
        w.writeheader()
        w.writerows(rows)


def calculate(method,x,mask,profile):
    if method=='M10':
        require((WORK/'complete.txt').read_text()==SHA,'missing predictions')
        future = np.load(WORK/'pred.npy',mmap_mode='r')
        require(future.shape==(W,H,N,2),'wrong shape')
    sums = np.zeros((N,2,5),'f8')
    by_time = np.empty((W,H,2,5),'f8')
    for i in range(0,W,32):
        a = np.arange(START+i,min(START+i+32,STOP-H+1))
        t = a[:,None]+np.arange(H)
        y = future[i:i+len(a)] if method=='M10' else baseline(method,x,profile,a,t)
        times,sensors = score(y,x[t],mask[t])
        by_time[i:i+len(a)] = times
        sums += sensors
    require(np.allclose(by_time.sum((0,1)),sums.sum(0),rtol=1e-8,atol=.01),'inconsistent sums')
    np.savez(WORK/(method+'.npz'),time=by_time,sensor=sums)
    print(method, [metrics(c) for c in sums.sum(0)],flush=True)


def summarize(data):
    ids = data['ids']
    with (ROOT/'data/traffic_sensors.csv').open(encoding='utf-8-sig') as f:
        types = {int(r['id']):r['element_type'] for r in csv.DictReader(f)}
    road = np.array([types[int(i)] for i in ids])
    t = np.arange(START,STOP-H+1)[:,None]+np.arange(H)
    segments = time_segments(t)
    segments.update({f'hour_{h:02}':(t%DAY)//4==h for h in range(24)})
    segments.update({f'day_{d}':(t//DAY)%7==d for d in range(7)})
    days = np.datetime64('2024-01-01')+t//DAY
    segments.update({str(d):days==d for d in np.unique(days)})
    overall,by_h,by_seg,by_sensor = [],[],[],[]
    counts = None
    per_sensor = {}
    for method in METHODS:
        with np.load(WORK/(method+'.npz')) as f:
            times,sensors=f['time'],f['sensor']
        if counts is None:
            counts = times[...,0].copy()
        require(np.array_equal(times[...,0],counts),'mask mismatch')
        per_sensor[method]=sensors
        for j,target in enumerate(TARGETS):
            row = dict(method=method,target=target)
            overall.append(dict(**row,**metrics(sensors[:,j].sum(0))))
            for h,v in enumerate(times[:,:,j].sum(0)):
                by_h.append(dict(**row,minutes=(h+1)*15,**metrics(v)))
            for name,select in segments.items():
                by_seg.append(dict(**row,segment=name,**metrics(times[:,:,j][select].sum(0))))
            for kind in np.unique(road):
                by_seg.append(dict(**row,segment=kind,**metrics(sensors[road==kind,j].sum(0))))
    for j,target in enumerate(TARGETS):
        for i,sid in enumerate(ids):
            s = per_sensor['M10'][i,j]
            if not s[0]:
                continue
            errors = {m:round(float(a[i,j,3]/s[0]),6) for m,a in per_sensor.items() if m!='M10'}
            by_sensor.append(dict(target=target,sensor_id=int(sid),road=road[i],**metrics(s),**errors))
    write('overall.csv',overall)
    write('horizons.csv',by_h)
    write('segments.csv',by_seg)
    write('sensors.csv',by_sensor)
    clean = data['clean'][START:]
    details = dict(checkpoint_sha256=SHA,windows=W,sensors=N,
                   historical_empty_cells=int(data['fallback']),
                   clean_slots=clean.sum((0,1)).tolist(),possible_slots=N*(STOP-START),
                   excluded={target:ids[~clean[:,:,j].any(0)].tolist() for j,target in enumerate(TARGETS)})
    (OUT/'coverage.json').write_text(json.dumps(details,indent=2)+'\n',encoding='utf8')
    print(details)


if __name__=='__main__':
    d = np.load(WORK/'ready.npz')
    require(d['sha']==SHA,'stale data')
    x,mask,profile = d['values'],d['clean'],d['profile']
    mode = sys.argv[1] if len(sys.argv)>1 else 'all'
    require(mode in ('all','references','model'),'expected references, model or all')
    for method in METHODS:
        if mode=='all' or ((method=='M10')==(mode=='model')):
            calculate(method,x,mask,profile)
    if mode!='references':
        summarize(d)
