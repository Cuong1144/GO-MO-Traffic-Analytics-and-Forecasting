from contextlib import closing
import time
from M11 import store
from lambda2.p6.switch import transfer
from .common import (base,p4,BASE,OUT,STATE,SOURCE,V1,V2,NAME,ROWS,START,require,previous,passed,
                     read,safety,owner)
from . import serving

with owner():
    previous("00-preflight")
    require(not V1.exists() and not V2.exists(),"New run required")
    serving.setup()
    for path in (V1,V2):
        store.initialize(path)
    # A historical ID on this stream remains addressable across switches.
    with closing(base.ro(SOURCE)) as src,closing(store.connect(V1)) as a,closing(store.connect(V2)) as b, \
         closing(serving.connect("write")) as sql,closing(base.ro(p4.p3.REF)) as ref:
        old = read(BASE/"p4/01-resume.json")["forecast_id"]
        for db in (a,b):
            transfer(db,ref,old)
        serving.publish_forecast(sql,b,old)
        history = serving.restore_window(src,0)
        seconds = []
        for i in range(60):
            safety()
            seconds.append(serving.advance(src,a,b,sql,i,history))
        passed("01-prepare",db=NAME,old=old,minutes=60,keys=60*4439,worst_s=max(seconds),
               positions=ROWS[59]["positions"],utc=START+60)
