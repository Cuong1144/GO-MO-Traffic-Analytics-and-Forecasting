"""Offline smoke test of the actual M10 Predictor entry point at one origin per day."""
from datetime import datetime,timedelta
import numpy as np
from prepare import DAY, H, START, N, WORK, SHA, require, load_model
from metrics import TARGETS, metrics, score
from evaluate import write


def main():
    require((WORK/'complete.txt').read_text()==SHA,'predictions not complete')
    data = np.load(WORK/'ready.npz')
    x,mask,observed = data['values'],data['clean'],data['obs']
    model = load_model('cuda')
    pred = np.load(WORK/'pred.npy',mmap_mode='r')
    rows = []
    sums = {}
    for day in range(61):
        i = day*DAY+(day*13)%84
        a = START+i
        origin = datetime(2024,1,1)+timedelta(minutes=15*(a-1))
        window = x[a-H:a].copy()
        window[~observed[a-H:a]] = np.nan
        live = model.predict_at(window,origin)
        require(live.shape==(H,N,2),'probe')
        for name,y in [('Predictor_FP32',live),('Notebook_BF16',pred[i])]:
            time,_ = score(y[None],x[None,a:a+H],mask[None,a:a+H])
            sums[name] = sums.get(name,0)+time.sum((0,1))
    for name,totals in sums.items():
        for target,total in zip(TARGETS,totals):
            rows.append(dict(method=name,target=target,windows=61,**metrics(total)))
    write('probe.csv',rows)
    print(rows)


if __name__=='__main__':
    main()
