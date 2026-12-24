// Drive only the throwaway Chrome child through inherited pipes. No debugging port or shared profile.
import { spawn } from "node:child_process";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { once } from "node:events";
import assert from "node:assert/strict";


const home="http://127.0.0.1:28888/";
const dir=path.resolve("tests/runtime/lab");
const stream=process.argv[2];
const status=await (await fetch(home+"api/status?forecast_sensor=1001")).json();
const fid=status.forecast.release.id;
assert.equal(status.forecast.release.stream_id,stream);
assert.ok(/^sim_e2e[0-9]+_[0-9a-f]+$/.test(stream));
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
  await send("Page.navigate",{url:home});
  await until('document.getElementById("live")?.innerText.includes("Đã công bố")');
  await until('document.getElementById("minute").innerText.includes("180 / 180")');
  assert.equal(await evaluate('document.getElementById("run").innerText'),stream.split('_')[1]);
  await evaluate('document.getElementById("play").click()');
  await until('document.getElementById("bar").value>1 && document.getElementById("bar").value<180');
  console.log("PASS V2 live dashboard and W1 replay");
  await send("Page.navigate",{url:home+"details?stream="+stream});
  await until('document.querySelector("#connection")?.innerText.includes("Đã kết nối")');

  await evaluate('if(!byId("show-past").checked)byId("show-past").click()');
  await until('byId("forecast-network").rows.length===12');
  await evaluate('document.getElementById("forecast-id").value="1001";document.getElementById("forecast-form").requestSubmit()');
  await until('byId("forecast-sensor-title").innerText.endsWith(" 1001")');
  await until('byId("forecast-sensor").rows.length===12');
  const rows=await evaluate('Array.from(byId("forecast-sensor").rows,r=>Array.from(r.cells,c=>c.innerText))');
  const summary=await evaluate('byId("forecast-counts").innerText');
  assert.ok(summary.includes(fid.slice(0,8)),summary);
  const fmt=new Intl.NumberFormat("vi-VN",{maximumFractionDigits:1});
  assert.equal(rows.length,12);
  assert.deepEqual(rows,status.forecast.sensor.points.map(p=>[p.target,"+"+p.horizon+" phút",fmt.format(p.flow),fmt.format(p.occupancy)]));
  assert.equal(errors.length,0);
  fs.writeFileSync(path.join(dir,"ui-"+stream+".json"),JSON.stringify({fid,summary,stream,rows},null,2));
  console.log("PASS Chrome",fid,rows.length);
}finally{
  const exit=once(child,"exit");
  await send("Browser.close",{},null).catch(()=>child.kill());
  await Promise.race([exit,delay(2000)]);
  if(child.exitCode===null)child.kill();
  if(path.dirname(profile)===tmpdir() && path.basename(profile).startsWith("gomo-e2e-") && fs.realpathSync(profile)===profile)
    fs.rmSync(profile,{recursive:true,force:true,maxRetries:4});
}

