// 50a: SIGTERM reaches the service, every login gets an unbind (logout), a
// submit already received still gets its answer, and the process exits < 30s.
import http from 'node:http';
import { spawn } from 'node:child_process';
import assert from 'node:assert/strict';
import smpp from 'smpp';
let release;
const api = http.createServer((req,res) => {
  let b=''; req.on('data',c=>b+=c); req.on('end',()=>{
    if (req.url.includes('api-send-sms')) { new Promise(r=>release=r).then(()=>{res.writeHead(200,{'Content-Type':'application/json'});res.end(JSON.stringify({id:'00000000-0000-4000-8000-000000000001',status:'queued',message_id:'00000000-0000-4000-8000-000000000001'}));}); return; }
    res.writeHead(404).end('{}');
  });
});
await new Promise(r => api.listen(18194,'127.0.0.1',r));
const child=spawn(process.execPath,['src/index.js'],{cwd:new URL('..',import.meta.url),env:{...process.env,SMPP_ACCOUNTS:JSON.stringify([{system_id:'OTXTA',password:'testonly',api_key:'otxt_a'},{system_id:'OTXTB',password:'testonly',api_key:'otxt_b'}]),GATEWAY_WEBHOOK_TOKEN:'test-only',OPENTXT_API_BASE_URL:'http://127.0.0.1:18194',SMPP_PORT:'12886',PORT:'18195',QUEUED_SYSTEMS:'none'},stdio:['ignore','pipe','pipe']});
let logs='';child.stdout.on('data',x=>logs+=x);child.stderr.on('data',x=>logs+=x);
const exited=new Promise(r=>child.on('exit',(code,sig)=>r({code,sig,at:Date.now()})));
try {
  for(let n=0;n<100&&!logs.includes('listening on :12886');n++)await new Promise(r=>setTimeout(r,50));
  const unbound={};
  const bind=id=>{const s=smpp.connect('smpp://127.0.0.1:12886');s.on('unbind',p=>{unbound[id]=(unbound[id]||0)+1;s.send(p.response());});s.on('error',()=>{});return new Promise(r=>s.bind_transceiver({system_id:id,password:'testonly'},p=>r([s,p.command_status])));};
  const [a,sa]=await bind('OTXTA'); const [b,sb]=await bind('OTXTB');
  assert.equal(sa,0); assert.equal(sb,0);
  const answer=new Promise(r=>a.submit_sm({source_addr:'12025550100',destination_addr:'12025550111',short_message:'hello'},p=>r(p.command_status)));
  for(let n=0;n<100&&!release;n++)await new Promise(r=>setTimeout(r,20));
  assert.ok(release,'submit reached the API');
  const t0=Date.now(); child.kill('SIGTERM');
  for(let n=0;n<100&&!(unbound.OTXTA&&unbound.OTXTB);n++)await new Promise(r=>setTimeout(r,20));
  assert.equal(unbound.OTXTA,1); assert.equal(unbound.OTXTB,1);
  setTimeout(()=>release(),1500);
  assert.equal(await answer,0,'in-flight submit still answered after logout');
  const e=await exited;
  assert.ok(e.at-t0<30000,`exit took ${e.at-t0} ms`);
  assert.equal(e.code,0);
  assert.match(logs,/shutting down \(SIGTERM\)/); assert.match(logs,/drained in \d+ ms \(in-flight left: 0\)/);
  console.log(`PASS: SIGTERM handled, 2 logins logged out, in-flight submit answered, exit ${e.at-t0} ms`);
} finally {child.kill('SIGKILL');api.close();}
process.exit(0);
