'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const root=process.env.TOOLQ_OBSERVE_SOURCE;
const html=fs.readFileSync(path.join(root,'toolQ_UI/Qwen_html_20260819_council.html'),'utf8');
const start=html.indexOf('function _p4num('),end=html.indexOf('function initP4()',start);
assert(start>0&&end>start);
function context(post){
  const boxes={};for(const id of ['#covBody','#dstBody','#trBody','#trQ','#prvList','#prvBody'])boxes[id]={innerHTML:'',value:'test'};
  const cache=new Map(),clicks=[{dataset:{pi:'0'}}];
  const sandbox={console,Date,Number,JSON,Promise,Map,isFinite,Error,
    $:id=>boxes[id],$$:()=>clicks,window:{},
    esc:s=>String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;'),
    ago:()=> 'age',
    TQ:{api:{post,err:e=>String(e.message||e)}},
    _stabCacheGet:k=>cache.get(k),_stabCacheSet:(k,v)=>cache.set(k,v),
    document:{createElement:()=>({})}};
  vm.createContext(sandbox);vm.runInContext(html.slice(start,end),sandbox);
  return {s:sandbox,boxes,cache,clicks};
}
async function main(){
  let release,calls=0;
  const c=context((route)=>{
    assert.equal(route,'/observability');calls++;
    return new Promise(resolve=>{release=resolve});
  });
  const one=c.s._stabDiag(),two=c.s._stabDiag();
  assert.equal(calls,1);
  release({ok:true,result:'observability',status:'snapshot',counts:{raw_turns:null}});
  assert.equal((await one).diag,(await two).diag);
  await c.s._stabDiag();assert.equal(calls,1);

  const pending=[];
  const t=context(route=>{assert.equal(route,'/pre_search');return new Promise((resolve,reject)=>pending.push({resolve,reject}));});
  const old=t.s.runTrace(),fresh=t.s.runTrace();
  pending[1].resolve({ok:true,elapsed_ms:0,retrieval_trace:{retrieve_stage:'S2',query_budget_ms:5000,channels:{semantic:'<img src=x>'},deadline_events:[{stage:'sparse'}]}});
  await fresh;
  assert.match(t.boxes['#trBody'].innerHTML,/S2/);
  assert.match(t.boxes['#trBody'].innerHTML,/latency 0 ms/);
  assert.match(t.boxes['#trBody'].innerHTML,/degraded/);
  assert(!t.boxes['#trBody'].innerHTML.includes('<img'));
  const rendered=t.boxes['#trBody'].innerHTML;
  pending[0].reject(Error('old request failed'));await old;
  assert.equal(t.boxes['#trBody'].innerHTML,rendered);

  const p=context(route=>{
    assert.equal(route,'/provenance');
    return Promise.resolve({ok:true,generated_at:'2026-01-01T00:00:00Z',measured:{sample:1,resolved:1,failed:0},
      items:[{id:1,raw_turn_id:1,source_path:'safe',reason:'resolved',bbox:'<img>',page:'<svg>',source_sha256:null}]});
  });
  await p.s.loadProvenance();p.clicks[0].onclick();
  assert(p.boxes['#prvBody'].innerHTML.includes('stale'));
  assert(!p.boxes['#prvBody'].innerHTML.includes('<img>'));
  assert(!p.boxes['#prvBody'].innerHTML.includes('<svg>'));
  assert(html.includes("r.retrieval_trace||r.trace"));
  console.log('PASS: shared inflight; real trace; zero latency; stale response; escaped provenance; timestamps');
}
main().catch(e=>{console.error(e);process.exitCode=1});
