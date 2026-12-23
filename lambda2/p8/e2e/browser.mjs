// Drive only the throwaway Chrome child through inherited pipes. No debugging port or shared profile.
import { spawn } from "node:child_process";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { once } from "node:events";
import assert from "node:assert/strict";

const [run,trial] = process.argv.slice(2);
assert.match(run,/^e2e[1-9]\d{0,3}$/);
assert.match(trial,/^web-[a-f0-9]{8}$/);
const dir = path.resolve("tests/runtime/lambda2_a18",run,trial);
assert.equal(fs.realpathSync(dir),dir);
const read = n=>JSON.parse(fs.readFileSync(path.join(dir,n+".json"),"utf8"));
const {fid,html,port,latest}=read("api");
const {stream}=read("../05-sinks");
assert.match(stream,/^sim_e2e[1-9]\d{0,3}_[a-f0-9]+$/);
assert.equal(port,28879);
const home="http://127.0.0.1:28879/";
const hash=b=>createHash("sha256").update(b).digest("hex");
// WSL may publish the Windows loopback forward a few seconds after the API starts.
let response;
for(let i=0;i<12;i++){
  try{
    response=await fetch(home,{redirect:"error",signal:AbortSignal.timeout(3000)});
    break;
  }catch(error){
    if(error.cause?.code!=="ECONNREFUSED" || i===11)throw error;
    await delay(1000);
  }
}
assert.equal(hash(Buffer.from(await response.arrayBuffer())),html);
const profile=fs.mkdtempSync(path.join(tmpdir(),"gomo-e2e-"));
const child=spawn("C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",[
  "--headless=new","--user-data-dir="+profile,"--remote-debugging-pipe","--no-first-run",
  "--disable-default-apps","--disable-extensions","--disable-background-networking","--disable-sync",
  "--disable-gpu","--no-proxy-server","--lang=vi","about:blank"
],{stdio:["ignore","ignore","ignore","pipe","pipe"],windowsHide:true});
const waiting=new Map();
let seq=0, buffer="", sessionId;
const errors=[];
child.stdio[4].setEncoding("utf8").on("data",chunk=>{
  const messages=(buffer+chunk).split("\0");
  buffer=messages.pop();
  for(const m of messages){
    const v=JSON.parse(m);
    if(v.method==="Runtime.exceptionThrown") errors.push(v.params.exceptionDetails.text);
    if(v.id) waiting.get(v.id)?.(v);
  }
});
function send(method,params={},session=sessionId){
  const id=++seq;
  return new Promise((resolve,reject)=>{
    const timeout=setTimeout(()=>reject(Error("Timeout "+method)),10000);
    waiting.set(id,v=>{
      clearTimeout(timeout);
      waiting.delete(id);
      if(v.error) reject(Error(v.error.message));
      else resolve(v.result);
    });
    child.stdio[3].write(JSON.stringify({id,method,params,sessionId:session})+"\0");
  });
}
async function evaluate(expression){
  const {result,exceptionDetails}=await send("Runtime.evaluate",{expression,returnByValue:true});
  if(exceptionDetails) throw Error(exceptionDetails.text);
  return result.value;
}
async function until(expr){
  for(let i=0;i<70;i++){
    if(await evaluate(expr))return;
    await delay(200);
  }
  throw Error(expr+" "+await evaluate('document.body.innerText.slice(0,600)'));
}
try{
  const {targetId}=await send("Target.createTarget",{url:"about:blank"});
  ({sessionId}=await send("Target.attachToTarget",{targetId,flatten:true}));
  await send("Runtime.enable");
  await send("Emulation.setDeviceMetricsOverride",{width:1520,height:1080,deviceScaleFactor:1,mobile:false});
  await send("Page.navigate",{url:home+"?stream="+stream});
  await until('document.querySelector("#connection")?.innerText.includes("Đã kết nối")');
  for(const id of [1001,1002,1001]){
    if(id===1002 && !read("../axis").ids.includes(id))continue;
    await evaluate('document.getElementById("obs-id").value="'+id+'";document.getElementById("observe-form").requestSubmit()');
    await evaluate('document.getElementById("forecast-id").value="'+id+'";document.getElementById("forecast-form").requestSubmit()');
    await until('byId("sensor-title").innerText.endsWith(" '+id+'") && byId("forecast-sensor-title").innerText.endsWith(" '+id+'")');
  }
  const ui=await evaluate('Object.fromEntries(["connection","observed-time","sensor-title","sensor-metrics","sensor-history","day-metrics","raw-time","raw-sample","forecast-counts","forecast-time","forecast-sensor-title","w3","forecast-network","forecast-sensor","compare-hours"].map(k=>[k, byId(k).innerText]))');
  const rows=await evaluate('["forecast-network","forecast-sensor","compare-hours"].map(k=>Array.from(byId(k).rows,r=>Array.from(r.cells,c=>c.innerText)))');
  for(const k of ["observed-time","raw-time","forecast-time","w3"])assert.ok(ui[k].includes(stream),k);
  assert.ok(ui["forecast-counts"].includes(fid.slice(0,8)) && ui["forecast-counts"].includes("G07 đã lưu cùng mã"));
  assert.ok(ui.w3.includes("12/12") && ui.w3.includes("Đã phát"));
  assert.ok(ui["sensor-metrics"].includes(latest.flow+" xe/giờ") && ui["sensor-metrics"].includes(latest.occupancy+"%"));
  for(const k of ["raw-sample","day-metrics"])assert.ok(ui[k].includes("799.020"),k);
  assert.deepEqual(rows.map(v=>v.length),[12,12,3]);
  assert.ok(rows[2].every(r=>r[3]==="0" && r[1].includes("60/60")));
  const fmt=new Intl.NumberFormat("vi-VN",{maximumFractionDigits:1});
  const points=read("status").forecast.sensor.points;
  assert.deepEqual(rows[1],points.map(p=>[p.target,"+"+p.horizon+" phút",fmt.format(p.flow),fmt.format(p.occupancy)]));
  if(read("status").monitor.partitions.length){
    const seq=await evaluate('Number(byId("v2-progress").dataset.seq)');
    await until('Number(byId("v2-progress").dataset.seq) > '+seq);
    ui.monitor=await evaluate('({seq:Number(byId("v2-progress").dataset.seq),text:byId("v2-progress").innerText,alert:byId("monitor-alert").innerText,groups:Array.from(byId("monitor-rows").rows,r=>Array.from(r.cells,c=>c.innerText))})');
    ui.monitor.previous=seq;
    assert.ok(ui.monitor.text.includes("24 vị trí · Tồn đọng 0 · M07 đã xác minh"));
    assert.equal(ui.monitor.alert,"");
    assert.equal(ui.monitor.groups.length,8);
    for(const row of ui.monitor.groups)assert.equal(row[1],"0 / 0 / 0");
  }
  await delay(2300);
  assert.equal(await evaluate('byId("connection").classList.contains("warning")'),false);
  assert.deepEqual(errors,[]);
  const {cssContentSize}=await send("Page.getLayoutMetrics");
  const {data}=await send("Page.captureScreenshot",{format:"png",captureBeyondViewport:true,clip:{...cssContentSize,scale:1}});
  const png=Buffer.from(data,"base64");
  const save=(file,bytes)=>fs.writeFileSync(path.join(dir,file),bytes,{flag:"wx"});
  save("dashboard.png",png);
  save("browser.tmp",JSON.stringify({passed:true,stream,fid,sha256:hash(png),ui,rows,errors},null,2));
  fs.renameSync(path.join(dir,"browser.tmp"),path.join(dir,"browser.json"));
  console.log("PASS Chrome",trial,stream,rows.map(v=>v.length));
}finally{
  const exit=once(child,"exit");
  await send("Browser.close",{},null).catch(()=>child.kill());
  await Promise.race([exit,delay(2000)]);
  if(child.exitCode===null)child.kill();
  if(path.dirname(profile)===tmpdir() && path.basename(profile).startsWith("gomo-e2e-") && fs.realpathSync(profile)===profile)
    fs.rmSync(profile,{recursive:true,force:true,maxRetries:4});
}
