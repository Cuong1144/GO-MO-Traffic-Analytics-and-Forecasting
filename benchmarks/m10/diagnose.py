"""Analyze errors by observed level. Target bins are diagnostic only."""
from evaluate import np, WORK, W, H, START, SHA, TARGETS, write, require
from metrics import metrics


def stamp(i):
    return str(np.datetime64('2024-01-01T00:00')+np.timedelta64(int(15*i),'m'))


def main():
    require((WORK/'complete.txt').read_text()==SHA,'incomplete')
    d = np.load(WORK/'ready.npz')
    pred = np.load(WORK/'pred.npy',mmap_mode='r')
    rows,cases=[],[]
    for j,(name,edges) in enumerate(zip(TARGETS,[[100,500,1000,2000,5000,10000],[2,5,10,20,50,90]])):
        v = d['values'][START:,:,j].copy()
        mask = d['clean'][START:,:,j].copy()
        group = np.searchsorted(edges,v,side='right')
        sums = np.zeros((len(edges)+1,5))
        for h in range(H):
            y,c = v[h:h+W],mask[h:h+W]
            e = np.where(c,pred[:,h,:,j]-y,0)
            bins = group[h:h+W].ravel()
            for k,a in enumerate((c,y*c,e,np.abs(e),np.square(e,dtype='f8'))):
                sums[:,k] += np.bincount(bins,weights=a.ravel(),minlength=len(sums))
            i,n = np.unravel_index(np.abs(e).argmax(),e.shape)
            cases.append(dict(target=name,minutes=(h+1)*15,sensor_id=int(d['ids'][n]),
                              origin=stamp(START+i-1),forecast_time=stamp(START+i+h),
                              actual=float(y[i,n]),predicted=round(float(pred[i,h,n,j]),4),
                              error=round(float(e[i,n]),4)))
        slots = np.bincount(group[mask],minlength=len(sums))
        for lo,hi,stats,nslots in zip([0]+edges,edges+[None],sums,slots):
            if stats[0]:
                rows.append(dict(target=name,lower_inclusive=lo,upper_exclusive=hi,
                                 squared_error_pct=round(float(100*stats[4]/sums[:,4].sum()),4),
                                 unique_slots=int(nslots),**metrics(stats)))
        print(name,metrics(sums.sum(0)),flush=True)
    write('levels.csv',rows)
    write('extremes.csv',cases)


if __name__=='__main__':
    main()
