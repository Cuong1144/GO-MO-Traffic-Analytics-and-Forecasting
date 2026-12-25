"""Read local GO-MO CSVs in bounded batches, matching the notebook's local time grid."""
import sys
from pathlib import Path
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as csv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
WORK = ROOT/'tests/runtime/m10_p0'
MODEL = ROOT/'model_du_bao/best_model.pt'
SHA = '053cd7a2383efb7185f36b40a0b7e63bfab8b974bf47ef3dddf8f23bbc5c0b83'
N, H, DAY = 4439, 12, 96
START, STOP = 60*DAY, 121*DAY  # 2024-03-01 inclusive, 2024-05-01 exclusive


def require(ok, message):
    if not ok:
        raise ValueError(message)


def load_model(device):
    from M10.inference import Predictor
    m = Predictor.load(MODEL, device)
    require(m.version == SHA and (len(m.sensor_ids),m.history,m.horizon)==(N,H,H),'checkpoint')
    return m


def records(year, ids):
    types = dict(sensor_id=pa.int32(), entry_date=pa.timestamp('s'), traffic_intensity=pa.float32(),
                 sensor_occupancy=pa.float32(), read_error=pa.string(),is_interpolated=pa.string())
    stream = csv.open_csv(ROOT/f'data/traffic_data_{year}.csv',
        read_options=csv.ReadOptions(block_size=8<<20,use_threads=False),
        convert_options=csv.ConvertOptions(column_types=types,include_columns=list(types),strings_can_be_null=True))
    lookup = np.full(ids.max()+1,-1,dtype=np.int32)
    lookup[ids] = np.arange(len(ids))
    epoch = np.datetime64('2024-01-01','s').astype('i8')
    count = 0
    for batch in stream:
        a = batch[0].to_numpy(False)
        s = lookup[np.clip(a,0,len(lookup)-1)]
        secs = batch[1].to_numpy(False).astype('i8')-epoch
        t = secs//900
        x,y = (batch[i].to_numpy(False) for i in (2,3))
        valid = (a>=0)&(a<len(lookup))&(s>=0)&(t<STOP)&np.isfinite(x)&np.isfinite(y)
        valid &= t>=0 if year==2024 else (t<0)&(t>=-730*DAY)
        if not valid.any():
            continue
        v = np.stack([x[valid].clip(min=0),y[valid].clip(0,100)],axis=-1)
        good = pc.fill_null(pc.equal(batch[4].filter(valid),'N'),False).to_numpy(False)
        flags = pc.utf8_lpad(pc.fill_null(batch[5].filter(valid),'0'),width=3,padding='0')
        clean = np.stack([good & pc.equal(pc.utf8_slice_codeunits(flags,i,i+1),'0').to_numpy(False)
                          for i in range(2)],axis=-1)
        count += len(v)
        yield t[valid],s[valid],v,clean
    print(year,'finite pairs',count,flush=True)


def prepare():
    WORK.mkdir(exist_ok=True,parents=True)
    model = load_model('cpu')
    from metrics import METHODS
    for name in ['complete.txt','ready.npz']+[m+'.npz' for m in METHODS]:
        (WORK/name).unlink(missing_ok=True)
    ids = model.sensor_ids
    values = np.full((STOP,N,2),np.nan,'f4')
    clean = np.zeros(values.shape,bool)
    for t,s,v,c in records(2024,ids):
        values[t,s] = v
        clean[t,s] = c
    obs = np.isfinite(values[:,:,0])
    print('clean test',clean[START:].sum((0,1)),'missing prior history',(~obs[:START-H].any(0)).sum(),flush=True)
    # A calendar-week profile, fitted strictly before validation and test.
    total = np.zeros((7*DAY,N,2),'f8')
    counts = np.zeros(total.shape,'i4')
    latest = np.full(N,-10**8,'i8')
    seed = model.mean.copy()
    for year in [2022,2023]:
        for t,s,v,c in records(year,ids):
            np.add.at(total,(t%(7*DAY),s),v*c)
            np.add.at(counts,(t%(7*DAY),s),c)
            np.maximum.at(latest,s,t)
            keep = latest[s]==t
            seed[s[keep]] = v[keep]
    profile = np.divide(total,counts,out=np.broadcast_to(model.mean,total.shape).copy(),where=counts>0)
    print('profile fallback',np.sum(counts==0),flush=True)
    for i in range(STOP):
        missing = ~obs[i]
        values[i,missing] = (values[i-1] if i else seed)[missing]
    require(np.isfinite(values).all() and np.all(~clean|obs[...,None]),'invalid input')
    np.savez(WORK/'ready.npz',values=values,clean=clean,obs=obs,ids=ids,profile=profile,
             fallback=(counts==0).sum(),sha=SHA)
    print('READY',flush=True)


if __name__=='__main__':
    prepare()
