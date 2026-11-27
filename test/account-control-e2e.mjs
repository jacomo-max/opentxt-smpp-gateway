import http from 'node:http';
import { spawn } from 'node:child_process';
import assert from 'node:assert/strict';
import smpp from 'smpp';
const api = http.createServer((req,res) => res.writeHead(404).end('{}'));
await new Promise(r => api.listen(18094,'127.0.0.1',r));
const child=spawn(process.execPath,['src/index.js'],{cwd:new URL('..',import.meta.url),env:{...process.env,SMPP_ACCOUNTS:JSON.stringify([{system_id:'OTXT23',password:'testonly',api_key:'otxt_test'}]),GATEWAY_WEBHOOK_TOKEN:'test-only',OPENTXT_API_BASE_URL:'http://127.0.0.1:18094',SMPP_PORT:'12786',PORT:'18095',QUEUED_SYSTEMS:'none'},stdio:['ignore','pipe','pipe']});
let logs='';child.stdout.on('data',x=>logs+=x);child.stderr.on('data',x=>logs+=x);
const sessions=[];
try {
  for(let n=0;n<100&&!logs.includes('listening on :12786');n++)await new Promise(r=>setTimeout(r,50));
  assert.ok(logs.includes('listening on :12786'));
  const bind=async id=>{const s=smpp.connect('smpp://127.0.0.1:12786');sessions.push(s);return new Promise(r=>s.bind_transceiver({system_id:id,password:'testonly'},p=>r(p.command_status)));};
  assert.equal(await bind('OTXT23'),0);
  const change=async payload=>fetch('http://127.0.0.1:18095/accounts/test-only',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
  assert.equal((await change({accounts:[{system_id:'OTXTLT1',password:'testonly',api_key:'otxt_sinktest'}]})).status,200);
  assert.equal(await bind('OTXTLT1'),0);
  assert.equal((await change({remove:['OTXT01']})).status,400);
  assert.equal((await change({remove:['OTXT23']})).status,200);
  assert.notEqual(await bind('OTXT23'),0);
  assert.equal((await change({remove:['OTXTLT1']})).status,200);
  assert.notEqual(await bind('OTXTLT1'),0);
  console.log('PASS: live sink loading, AE bind cut-off and unrelated-login protection over real isolated SMPP connections');
} finally {for(const s of sessions)s.close();child.kill('SIGKILL');api.close();}