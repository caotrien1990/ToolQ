'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const root=process.env.TOOLQ_OBSERVE_SOURCE;
const html=fs.readFileSync(path.join(root,'toolQ_UI/Qwen_html_20260819_council.html'),'utf8');
const start=html.indexOf('function _p4num('),end=html.indexOf('function initP4()',start);
assert(start>0&&end>start);
function context(post){
  const boxes={};for(const id of ['#covBody','#dstBody','#trBody','#trQ','#prvList','#prvBody'])boxes[id]={innerHTML:'',value:'test'};
  for(const box of Object.values(boxes))box.appendChild=()=>{};
  const cache=new Map(),clicks=[{dataset:{pi:'0'}}];
  const sandbox={console,Date,Number,JSON,Promise,Map,isFinite,Error,
    $:id=>boxes[id],$$:()=>clicks,window:{},
    esc:s=>String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;'),
    ago:()=> 'age',
    TQ:{api:{post,err:e=>String(e.message||e)}},
    _stabCacheGet:k=>cache.get(k),_stabCacheSet:(k,v)=>cache.set(k,v),
    document:{createElement:()=>({}),getElementById:()=>null}};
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
  release({ok:true,result:'observability',status:'snapshot',counts:{raw_turns:null},context:{zone:'*',corpus_epoch:'c1',vector_index_epoch:'v1',retrieval_policy_version:'p1'}});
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
  const ctx={zone:'Z1',corpus_epoch:'c1',vector_index_epoch:'v1',retrieval_policy_version:'p1'};
  const base=c.s._p4CacheKey(' Coverage ',ctx);
  assert.equal(base,c.s._p4CacheKey('coverage',ctx));
  for(const field of Object.keys(ctx))assert.notEqual(base,c.s._p4CacheKey('coverage',{...ctx,[field]:'changed'}));
  assert.equal(c.s._p4CacheKey('coverage',{}),null);
  let epochCalls=0;
  const epoch=context(()=>{epochCalls++;return Promise.resolve({result:'observability',context:{...ctx,corpus_epoch:'c'+epochCalls}})});
  await epoch.s._stabDiag('coverage',ctx);
  await epoch.s._stabDiag('coverage',{...ctx,corpus_epoch:'c2'});
  assert.equal(epochCalls,2,'changed epoch must miss in-memory cache');
  assert.equal([...epoch.cache.keys()].filter(k=>k.startsWith('toolq.cache.observe.v2:')).length,2);
  let refreshed=0,finish;
  vm.runInContext('_diagSharedAt=0',epoch.s);
  epoch.s.TQ.api.post=()=>new Promise(resolve=>{finish=resolve});
  const stale=await epoch.s._stabDiag('coverage',null,()=>{refreshed++});
  assert.equal(stale.cached,true);
  finish({result:'observability',context:{...ctx,corpus_epoch:'c3'}});
  for(let i=0;i<8;i++)await Promise.resolve();
  assert.equal(refreshed,1,'SWR must deliver new snapshot');
  vm.runInContext('_diagShared=null;_diagSharedAt=0',epoch.s);
  epoch.s.TQ.api.post=()=>Promise.reject(Error('offline after reload'));
  const reloaded=await epoch.s._stabDiag('coverage');
  assert.equal(reloaded.cached,true);
  assert.equal(reloaded.diag.status,'stale');
  assert.equal(reloaded.diag.context.corpus_epoch,'c3');
  await assert.rejects(()=>epoch.s._stabDiag('coverage',{...ctx,zone:'other'}),/offline/);
  const ops=[];
  const race=context(route=>route==='/ops_progress'?new Promise(resolve=>ops.push(resolve)):
    Promise.resolve({result:'observability',context:ctx,counts:{raw_turns:1}}));
  const covOld=race.s.loadCoverage(),covNew=race.s.loadCoverage();
  ops[1]({p5:{reason:'new'}});await covNew;
  ops[0]({p5:{reason:'old'}});await covOld;
  assert.match(race.boxes['#covBody'].innerHTML,/new/);
  assert(!race.boxes['#covBody'].innerHTML.includes('>old<'));
  const show=context(route=>Promise.resolve(route==='/ops_progress'?{}:{
    result:'observability',status:'degraded',generated_at:'2026-01-01T00:00:00Z',
    counts:{raw_turns:null,vector_chunks:3},degraded:['legacy_metrics_contract'],
    quality:{encoding:{numerator:1,denominator:2,ratio:.5,status:'measured'}}}));
  await show.s.loadCoverage();await show.s.loadDistill();
  assert.match(show.boxes['#covBody'].innerHTML,/legacy_metrics_contract/);
  assert.match(show.boxes['#covBody'].innerHTML,/stale/);
  assert.match(show.boxes['#covBody'].innerHTML,/vector_chunks/);
  assert.match(show.boxes['#dstBody'].innerHTML,/50.0%/);
  assert.match(show.boxes['#dstBody'].innerHTML,/legacy_metrics_contract/);
  assert.equal(show.s._p4n(null),'—');
  for(const stage of ['S0','S1','S2']){
    const trace=context(route=>Promise.resolve(route==='/pre_search'?{
      ok:true,hits:[{raw_turn_id:1},{raw_turn_id:2}],trace:{retrieve_stage:stage,deadline_events:[{stage:'semantic'}]}
    }:{items:[{ref:{kind:'raw',id:1},resolvable:true,reason:'resolved',source_path:'file.py'}]}));
    await trace.s.runTrace();
    assert.match(trace.boxes['#trBody'].innerHTML,/partial/);
    assert(trace.boxes['#trBody'].innerHTML.includes('stage_'+stage.toLowerCase()+'_budget_exhausted'));
    assert.match(trace.boxes['#trBody'].innerHTML,/resolved 1 \/ 2/);
    assert.match(trace.boxes['#trBody'].innerHTML,/citation_unresolved/);
  }
  const good=context(route=>Promise.resolve(route==='/pre_search'?{
    ok:true,hits:[{raw_turn_id:1}],trace:{retrieve_stage:'S1'}
  }:{items:[{ref:{kind:'raw',id:1},resolvable:true,reason:'resolved',source_path:'file.py'}]}));
  await good.s.runTrace();
  assert.match(good.boxes['#trBody'].innerHTML,/resolved 1 \/ 1/);
  assert.match(good.boxes['#trBody'].innerHTML,/completed/);
  console.log('PASS: inflight, epoch/zone/policy cache, unknown, legacy, quality, S0-S2, citations 1/1 positive + 1/2 negative, stale and escaping');
}
main().catch(e=>{console.error(e);process.exitCode=1});
