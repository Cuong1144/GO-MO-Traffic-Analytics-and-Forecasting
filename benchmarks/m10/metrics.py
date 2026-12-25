"""Metric reductions shared by M10 and all causal reference models."""
import numpy as np
from prepare import DAY, H, require

METHODS = ['Persistence','Daily','Weekly','FourWeeks','HistoricalAverage','M10']
TARGETS = ['flow','occupancy']


def baseline(method,x,profile,a,t):
    if method=='Persistence':
        return x[a-1,None]
    if method=='Daily':
        return x[t-DAY]
    if method=='Weekly':
        return x[t-7*DAY]
    if method=='FourWeeks':
        return sum(x[t-k*7*DAY] for k in range(1,5))*.25
    if method=='HistoricalAverage':
        return profile[t%(7*DAY)]
    raise ValueError(method)


def metrics(stats):
    count,actual,err,absolute,squared = stats
    f = lambda v: round(float(v),6)
    require(count>0, 'empty evaluation')
    return dict(count=int(count),mean_actual=f(actual/count),mae=f(absolute/count),
                rmse=f(np.sqrt(squared/count)),wmape_pct=f(absolute*100/actual) if actual else None,
                bias=f(err/count))


def time_segments(t):
    q = t%DAY
    weekday = (t//DAY)%7<5
    peak = weekday & (((q>=28)&(q<=38))|((q>=70)&(q<=82)))
    return {'peak':peak,'offpeak':~peak,'weekend':~weekday,'weekday':weekday}


def score(pred,actual,clean):
    """[anchor, horizon, sensor, target] -> totals for each time and sensor."""
    require(np.isfinite(pred).all(),'nonfinite prediction')
    err = np.where(clean,pred-actual,0.)
    values = (clean,actual*clean,err,np.abs(err),np.square(err,dtype=np.float64))
    time = np.stack([v.sum(axis=2,dtype='f8') for v in values],axis=-1)
    sensor = np.stack([v.sum(axis=(0,1),dtype='f8') for v in values],axis=-1)
    return time,sensor
