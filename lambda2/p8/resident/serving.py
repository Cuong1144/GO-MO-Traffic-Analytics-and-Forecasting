from contextlib import closing
from pathlib import Path
import os,shutil,time,json,sys,re
from . import dashboard as d
from .common import WORK,OUT,prior,require,done,read,STREAM
from M11 import store,realtime
from lambda2.p2 import sync,schema,serve
from lambda2.p2.fast import PublishedReader

hd=d.hd
mode=sys.argv[1]
if mode=="seal":
    from .acceptance import monitor_check
    raw=prior("02-raw")["offsets"]
    sinks=prior("05-sinks")
    samples=[json.loads(line) for line in (OUT/"m17.jsonl").read_bytes().splitlines()]
    metrics=monitor_check(samples,STREAM,dict(raw=raw,clean=prior("g02")["offsets"],
            w2=sinks["w2_offsets"],forecast=sinks["forecast_offsets"]),prior("ages")["recovered"])
    require(prior("12-verify")["offsets"]==raw and prior("closed")["samples"]==len(samples)
            and prior("schedule")["duplicate"]==0 and prior("clock")["removed"],"Incomplete")
    done("sealed",metrics=metrics)
    sys.exit()

require(mode in ("publish","serve") and os.path.ismount("/tmp") and
        not Path("/run/mysqld/mysqld.sock").exists(),"Private MySQL only")
hd.trial.STATE=hd.a.STATE=hd.WORK/"stores"
hd.trial.select_trial()
schema.SOCKET=hd.SOCKET
serve.CONFIG,serve.STATE=hd.a.STATE/"readers.json",hd.a.STATE
fid=prior("06-g07")["fid"]
with hd.mysql(),closing(PublishedReader()) as reader:
    hd.setup()
    serve.routes(["mysql"]*3)
    (hd.WORK/"m13").mkdir()
    shutil.copyfile(WORK/"preview.json",hd.WORK/"m13/preview.json")
    if mode=="publish":
        d.reconcile(fid)
        with closing(store.connect(WORK/"speed.sqlite")) as db:
            gen,report=d.load(db,fid)
            with d.listen(d.PORT,serve.handler(None,(hd.a.STATE/"read.secret").read_text(),gen,renderer=reader)):
                api=d.probe(db,fid,reader,OUT)
        done("09-sql",tables=report,gen=gen)
        done("10-api",**api)
        done("publication",fid=fid,method="HTTP")
    else:
        if OUT.name!="e2e2":
            prior("sealed")
        expected=prior("09-sql")["tables"]
        with closing(d.base.ro(WORK/"speed.sqlite")) as db,schema.connect("load") as writer,writer.cursor() as c:
            c.execute("INSERT INTO generations(cut,stage) VALUES (%s,'loading')",(json.dumps(sync.cut(db)),))
            gen=c.lastrowid
            sync.sql_load(db,writer,gen)
            require(sync.compare(db,writer,gen)==expected,"SQL drift")
            c.execute("UPDATE generations SET stage='verified' WHERE gen=%s",(gen,))
            sync.promote(writer,gen,0)
        (hd.WORK/"m17").mkdir()
        report=read(WORK/"status.json")
        report["alerts"]=["Đợt đã hoàn tất · M17 hiển thị mẫu cuối của đợt."]
        (hd.WORK/"m17/status.json").write_text(json.dumps(report))
        page=d.build(realtime.WEB.read_bytes())
        realtime.WEB=hd.WORK/"dashboard.html"
        banner = """<section><h2>Lambda 2.0 · GO-MO-P0</h2><p id="resident"></p></section>
        <script>
        async function showRuntime(){
          const el=document.getElementById("resident");
          try {
            const r=await (await fetch("/api/runtime",{cache:"no-store"})).json();
            el.textContent="Đang phục vụ "+r.published+" · "+(r.stage==="idle"?"Đợi yêu cầu":r.stage)
              +(r.running?" · "+r.running:"")+(r.positions?" · M17 · Mẫu "+r.seq+" · "+r.positions+
              " vị trí · Tồn đọng "+r.lag+" · M07 "+r.schedule+(r.stale?" · Mẫu cũ":""):"")
              +(r.failed?" · Có "+r.failed+" yêu cầu lỗi":"");
          } catch { el.textContent="Chưa đọc được trạng thái worker"; }
          setTimeout(showRuntime,3000);
        }
        showRuntime();
        </script>"""
        if b"<body>" not in page:
            raise ValueError("Unexpected HTML")
        realtime.WEB.write_bytes(page.replace(b"<body>",b"<body>"+banner.encode(),1))
        class Resident(serve.handler(None,(hd.a.STATE/"read.secret").read_text(),gen,renderer=reader)):
            def do_GET(self):
                if self.path!="/api/runtime":
                    return super().do_GET()
                root=Path("/var/lib/gomo-p8")
                progress=read(root/"progress")
                run=progress.get("run")
                with closing(d.base.ro(root/"queue.db")) as queue:
                    failed=queue.execute("SELECT count(*) FROM queue WHERE state='failed'").fetchone()[0]
                result=dict(published=STREAM,stage=progress["stage"],running=run,failed=failed)
                if run and re.fullmatch("e2e[0-9]{4}",run):
                    path=WORK.parent/run/"status.json"
                    if path.exists():
                        snap=read(path)
                        result.update(seq=snap["seq"],lag=sum(r["lag"] for r in snap["partitions"]),
                                      positions=len(snap["partitions"]),schedule=snap["m07"]["state"],
                                      stale=time.time()*1000-snap["at_ms"]>60000,alerts=snap["alerts"])
                self.response_json(result)
        with d.listen(int(os.environ.get("P8_PORT","28880")),Resident):
            print("Serving",STREAM,flush=True)
            while True:
                time.sleep(30)
