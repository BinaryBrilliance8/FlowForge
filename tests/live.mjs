import assert from 'node:assert/strict';
import {randomUUID,createHmac} from 'node:crypto';
import {setTimeout as wait} from 'node:timers/promises';
const origin='http://127.0.0.1:8090', admin=process.env.ADMIN_TOKEN;
const headers={'Content-Type':'application/json',Authorization:'Bearer '+admin};
const web=await fetch('http://127.0.0.1:3090');
assert.match(await web.text(),/FlowForge/);
assert.equal((await fetch(origin+'/api/state')).status,401);
assert.equal((await fetch(origin+'/api/state',{headers:{...headers,Origin:'https://wrong.invalid'}})).status,403);
const events=[];
const socket=new WebSocket('ws://127.0.0.1:8090/ws');
socket.onopen=()=>socket.send(JSON.stringify({token:admin}));
socket.onmessage=e=>events.push(JSON.parse(e.data));
async function until(test){
 for(let i=0;i<150;i++){if(await test())return;await wait(200)}
 assert.fail('Live state did not converge');
}
try{
 await until(()=>events.some(e=>e.type==='ready'));
 const spec={name:'Review gate',steps:[{id:'receive',type:'webhook_trigger',next:'assess'},
 {id:'assess',type:'ai_agent_step',prompt:'Review',next:'deliver',onFalse:'review'},
 ...['deliver','review'].map(id=>({id,type:'http_action',path:'/sink/'+id,timeoutMs:3000}))]};
 const created=await fetch(origin+'/api/workflows',{method:'POST',headers,body:JSON.stringify(spec)});
 assert.equal(created.status,201);
 const {id}=await created.json();
 for(const approved of [true,false]){
  const key=randomUUID(),ts=String(Math.floor(Date.now()/1000));
  async function send(expected,body=JSON.stringify({approved}),bad=false){
   const mac=createHmac('sha256',process.env.WEBHOOK_SECRET).update([ts,id,key,body].join('.')).digest('hex');
   const r=await fetch(origin+'/hooks/'+id,{method:'POST',headers:{'Content-Type':'application/json',
     'X-Timestamp':ts,'X-Signature':bad?'invalid':mac,'Idempotency-Key':key},body});
   assert.equal(r.status,expected);
   return (await r.json()).id;
  }
  await send(401,'{}',true);
  const ids=await Promise.all(Array.from({length:16},()=>send(202)));
  assert.equal(new Set(ids).size,1);
  await send(409,'{}');
  let run;
  await until(async()=>{run=await (await fetch(origin+'/api/runs/'+ids[0],{headers})).json();return run.status==='completed'});
  const terminal=approved?'deliver':'review';
  assert.deepEqual(run.tasks.map(t=>t.stepId),['receive','assess',terminal]);
  assert.equal(run.tasks[2].output.mode,terminal);
  await until(()=>events.some(e=>e.runId===ids[0]&&e.stepId===terminal&&e.status==='completed'));
 }
 console.log('PASS console, auth, HMAC, 16-way duplicate delivery, conflict, both AI branches, Redis to WS');
}finally{socket.close()}

