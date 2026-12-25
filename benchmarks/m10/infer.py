"""Offline frozen checkpoint replay. Cache only inside the ignored benchmark directory."""
import time
import sys
import torch
import numpy as np
from prepare import WORK, N, START, STOP, H, SHA, load_model, require
from M10.model import compute_continuous_time_features

WINDOWS = STOP-START-H+1


@torch.inference_mode()
def run():
    device = 'cuda'
    require(torch.cuda.is_available() and torch.cuda.is_bf16_supported(), 'CUDA BF16 required')
    model = load_model(device)
    batch_size = 4
    path = WORK/'ready.npz'
    smoke = '--smoke' in sys.argv
    d = np.load(path)
    require(d['sha']==SHA, 'wrong cache')
    values, obs = d['values'],d['obs']
    require(np.array_equal(d['ids'], model.sensor_ids), 'sensor ordering')
    epoch = np.datetime64('2024-01-01','s').astype('i8')
    time_features = compute_continuous_time_features(epoch+np.arange(STOP)*900)
    begin = time.monotonic()
    def predict(a):
        idx = a[:,None]+np.arange(-H,0)
        norm = (values[idx]-model.mean)/model.std
        args = [torch.from_numpy(x).to(device) for x in [norm, obs[idx,...,None].astype('f4'), time_features[idx]]]
        with torch.autocast('cuda',dtype=torch.bfloat16):
            result = model.model(*args,model.static).float()
        y = result.cpu().numpy()*model.std+model.mean
        y[...,0] = y[...,0].clip(min=0)
        y[...,1] = y[...,1].clip(0,100)
        require(y.shape==(len(a),H,N,2) and np.isfinite(y).all(),'invalid outputs')
        return y

    sample = predict(np.arange(START,START+batch_size))
    print('Smoke',sample.shape,'peak MiB',torch.cuda.max_memory_allocated()//2**20,flush=True)
    drift = np.abs(sample[0]-predict(np.array([START]))[0]).mean((0,1))
    print('Batch MAE change',drift,flush=True)
    require((drift<[1,.1]).all(),'batch drift')
    if smoke:
        return
    (WORK/'complete.txt').unlink(missing_ok=True)
    output = np.lib.format.open_memmap(WORK/'pred.npy',mode='w+',dtype='f4',shape=(WINDOWS,H,N,2))
    for i in range(0,WINDOWS,batch_size):
        anchors = np.arange(START+i,min(START+i+batch_size,STOP-H+1))
        output[i:i+len(anchors)] = predict(anchors)
        if i%400==0:
            print(i, 'of',WINDOWS, round(time.monotonic()-begin,1),'s',flush=True)
    output.flush()
    (WORK/'complete.txt').write_text(SHA)
    print('PASS',WINDOWS,torch.cuda.get_device_name(),torch.__version__,time.monotonic()-begin)


if __name__=='__main__':
    run()
