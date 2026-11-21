const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const test=require('node:test');
const html=fs.readFileSync(process.argv[2],'utf8');
const section=html.slice(html.indexOf('/* Provider setup uses one canonical configuration. */'),html.indexOf('function beLabel()'));
const scripts=[...html.matchAll(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/g)];
const ids=[...html.matchAll(/\bid="([^"]+)"/g)].map(m=>m[1]);
function htmlFunction(name,end){return html.slice(html.indexOf("async function "+name+"("),html.indexOf(end));}
function page(){
  const elements=Object.fromEntries(ids.map(id=>[id,{value:'',textContent:'',innerHTML:'',hidden:false,disabled:false,placeholder:'',
    dataset:{},style:{},classList:{add(){},remove(){}},listeners:{},
    setAttribute(k,v){this[k]=v;},addEventListener(k,f){this.listeners[k]=f;},focus(){}}]));
  const logs=[],calls=[];
  const context=vm.createContext({
    console,performance,Promise,Set,Map,Object,JSON,Array,String,Number,RegExp,Math,AbortController,setTimeout,clearTimeout,
    document:{},window:{},confirm:()=>true,
    $:sel=>elements[sel.slice(1)], esc:v=>String(v),toast:(...args)=>logs.push(args),
    TQ:{api:{err:e=>e.error_name||e.error||String(e),errorText:e=>e.error||e.error_name}},
  });
  vm.runInContext(section+'\ninitProvider();',context);
  const run=src=>vm.runInContext(src,context);
  const reply={ok:true,provider:{model:'saved',base_url:'https://example.invalid',configured:true,secret:{configured:true,fingerprint:'synthetic'},circuit:{}},control:{kill_switch:false}};
  context.TQ.api.get=async(path)=>{calls.push(['GET',path]);return path==='/qagent_control_token'?{ok:true,control_token:'synthetic-capability'}:{ok:true,api_model:'saved',cli_model:'cli-saved'};};
  context.TQ.api.post=async(path,body,timeout,signal,headers)=>{
    calls.push([path,body,headers]);
    if(path==='/qagent_status')return reply;
    if(path==='/qnight_backend')return {ok:true,model_id:'saved',backend:'local'};
    if(path==='/qagent_models')return {ok:true,models:['saved']};
    return {ok:true};
  };
  return {elements,context,logs,calls,run,reply};
}
test('full inline scripts parse and provider form has a single visible config',()=>{
  scripts.forEach(m=>new vm.Script(m[1]));
  assert(!html.includes('id="provTarget"'));
  assert(!html.includes('id="provSlots"'));
  for(const id of ['provDrift','provProbeHelp','provControlState','askProviderNote'])assert(ids.includes(id));
  assert(!section.includes('localStorage')&&!section.includes('sessionStorage')&&!section.includes('document.cookie'));
});
test('API sends header through the public post entry and preserves JSON error shape',async()=>{
  const c=vm.createContext({AbortController,setTimeout,clearTimeout,fetch:async(_url,opt)=>{
    assert.equal(opt.headers['X-ToolQ-Control-Token'],'synthetic');
    assert.equal(opt.headers['Content-Type'],'application/json');
    return {ok:true,status:200,text:async()=>JSON.stringify({ok:false,error_name:'PROVIDER_AUTH_FAILED',control:{kill_switch:false}})};
  }});
  const source=html.slice(html.indexOf('const TQ={'),html.indexOf('TQ.fx='));
  vm.runInContext(source,c);
  await assert.rejects(()=>vm.runInContext("TQ.api.post('/qagent_probe',{},1000,undefined,{'X-ToolQ-Control-Token':'synthetic'})",c),
    e=>e.error_name==='PROVIDER_AUTH_FAILED' && e.control.kill_switch===false);
});
test('unlock single-flight and explicit locking keeps provider disabled on reload',async()=>{
  const p=page();
  await Promise.all([p.run('providerControl.unlock()'),p.run('providerControl.unlock()')]);
  assert.equal(p.calls.filter(x=>x[0]==='GET').length,1);
  assert.equal(p.elements.ltSave.disabled,false);
  await p.run('providerControl.lock()');
  assert.equal(p.elements.ltSave.disabled,true);
  const before=p.calls.length;
  await p.run('loadProvider()');
  assert.equal(p.elements.ltSave.disabled,true);
  assert(!p.calls.slice(before).some(x=>x[1]==='/qagent_control_token'));
  await p.run('providerControl.unlock(true)');
  assert.equal(p.elements.ltSave.disabled,false);
});
test('one unauthorized retry then lock; body never contains the capability',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  let count=0;
  p.context.TQ.api.post=async(path,body,ms,signal,headers)=>{
    count++;assert.equal(headers['X-ToolQ-Control-Token'],'synthetic-capability');
    assert(!JSON.stringify(body).includes('synthetic-capability'));
    throw {ok:false,error_name:'QAGENT_CONTROL_UNAUTHORIZED'};
  };
  await assert.rejects(()=>p.run("providerControl.send('/qagent_probe',{},1000)"));
  assert.equal(count,2);assert(p.elements.ltSave.disabled);
});
test('failed lock preserves existing capability; provider errors keep controls usable',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  p.context.TQ.api.post=async()=>{throw {error_name:'PROVIDER_AUTH_FAILED'};};
  await p.run('providerControl.lock()');
  assert(!p.elements.ltSave.disabled);
  await assert.rejects(()=>p.run("providerControl.send('/qagent_probe',{},1000)"));
  assert(!p.elements.ltSave.disabled);
});
test('kill switch supersedes a handshake response already in flight',async()=>{
  const p=page();let finish;
  p.context.TQ.api.get=()=>new Promise(r=>finish=r);
  const pending=p.run('providerControl.unlock()');
  p.run('providerControl.status({control:{kill_switch:true}})');
  finish({ok:true,control_token:'late-secret'});
  assert.equal(await pending,false);
  assert(p.elements.ltSave.disabled);
  assert(p.elements.provControlState.textContent.includes('Người vận hành'));
});
test('provider form uses one source and preserves edits while reads are pending',async()=>{
  const p=page();p.elements.askBackendSel.value='api';
  p.elements.provModelIn.value='user-edit';
  p.elements.provModelIn.listeners.input();
  await p.run('loadProvider()');
  assert.equal(p.elements.provModelIn.value,'user-edit');
  assert.equal(p.elements.ltHost.value,'https://example.invalid');
  assert.equal(p.elements.provModelCur.textContent,'saved');
  assert(p.elements.askModelList.innerHTML.includes('saved'));
});
test('probe suppresses duplicate clicks and uses the pinned failure copy',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  let finish,count=0;
  p.context.TQ.api.post=()=>{count++;return new Promise((r,j)=>finish=j);};
  const first=p.elements.ltTest.onclick();
  await p.elements.ltTest.onclick();
  assert.equal(count,1);
  finish({error_name:'CIRCUIT_OPEN'});
  await first;
  assert.equal(p.logs.at(-1)[0],'Kiểm tra thất bại: CIRCUIT_OPEN');
  assert(!p.elements.ltTest.disabled);
});
test('save never erases newer edits and awaits both catalog and provider refresh',async()=>{
  const p=page();await p.run('loadProvider()');
  let finish;const base=p.context.TQ.api.post;
  p.context.TQ.api.post=(path,...args)=>path==='/qagent_save'?new Promise(r=>finish=r):base(path,...args);
  const save=p.elements.ltSave.onclick();
  p.elements.provModelIn.value='newer';p.elements.provModelIn.listeners.input();
  finish({ok:true});await save;
  assert.equal(p.elements.provModelIn.value,'newer');
  assert(p.calls.filter(x=>x[0]==='/qagent_models').length>=2);
});
test('pref comparison waits for every write and ignores stale generations',async()=>{
  const p=page();p.elements.askBackendSel.value='api';let done;
  p.context.pending=new Promise(r=>done=r);
  p.run('prefWrites.add(pending)');
  const compare=p.run('compareAskProvider()');
  await Promise.resolve();assert.equal(p.calls.length,0);
  p.run('prefWrites.delete(pending)');done();await compare;
  let response;
  const base=p.context.TQ.api.get;
  p.context.TQ.api.get=path=>path==='/ask_pref'?new Promise(r=>response=r):base(path);
  const old=p.run('compareAskProvider()');
  p.elements.askBackendSel.value='cli';
  p.context.TQ.api.get=base;
  await p.run('compareAskProvider()');
  const latest=p.elements.askProviderNote.textContent;
  response({api_model:'obsolete'});await old;
  assert.equal(p.elements.askProviderNote.textContent,latest);
});

test('Night first control opens capability before confirmation, but respects manual lock',async()=>{
  const p=page();let confirms=0;
  p.context.NG_BE_CUR={qnight:'local'};
  p.context.loadBe=async()=>{};
  p.context.confirm=()=>{confirms++;return true;};
  p.run(htmlFunction('setBe','/* ═════════════ G10b · runPhase'));
  await p.run("setBe('qnight')");
  assert.equal(confirms,1);
  assert(p.calls.some(x=>x[0]==='/qnight_backend' && x[1].backend==='api' && x[2]?.['X-ToolQ-Control-Token']));
  await p.run('providerControl.lock()');
  const before=p.calls.length;
  await p.run("setBe('qnight')");
  assert.equal(confirms,1);assert.equal(p.calls.length,before);
});
test('comparison includes actual marker fallback but current matching input suppresses advice',async()=>{
  const p=page();p.elements.askBackendSel.value='api';
  p.context.TQ.api.get=async()=>({ok:true,api_model:''});
  const base=p.context.TQ.api.post;
  p.context.TQ.api.post=async(path,body,...args)=>{
    if(path==='/qnight_backend'){assert.equal(body.target,'qnight');return {ok:true,backend:'cli',model_id:'fallback-old'};}
    return base(path,body,...args);
  };
  await p.run('compareAskProvider()');
  assert(p.elements.askProviderNote.textContent.includes('fallback-old'));
  p.elements.askModelIn.value='saved';
  await p.run('compareAskProvider()');
  assert.equal(p.elements.askProviderNote.textContent,'');
});
test('catalog suggestions do not silently rewrite the model being saved',async()=>{
  const p=page();
  await p.run('loadProvider()');
  p.run("TQ.models=['vendor/short']");
  p.elements.provModelIn.value='short';
  let sent;
  const base=p.context.TQ.api.post;
  p.context.TQ.api.post=async(path,body,...rest)=>{
    if(path==='/qagent_save'){sent=body;throw {error_name:'PROVIDER_MODEL_MISSING'};}
    if(path==='/qagent_probe')throw {error_name:'PROVIDER_MODEL_MISSING',suffix_matches:['vendor/short']};
    return base(path,body,...rest);
  };
  await p.elements.ltSave.onclick();
  assert.equal(sent.model,'short');
  await p.elements.ltTest.onclick();
  assert(p.elements.ltLog.textContent.includes('Gần đúng: short → vendor/short; Lưu để dùng id catalog'));
});
test('hints consume the lowercase states returned by the breaker',async()=>{
  const p=page();
  for(const [state, cooldown, expected] of [['open',12,'12'],['open',0,'tab Hỏi'],['open',null,'Mở khóa'],['half_open',0,'Đang chờ']]){
    p.reply.provider.circuit={state,cooldown_remaining_sec:cooldown};
    p.context.statusReply=p.reply;
    p.run('providerControl.status(statusReply)');
    assert(p.elements.provCircuit.textContent.includes(expected));
  }
});

test('catalog failure preserves the last-good models and both datalists',async()=>{
  const p=page();await p.run('loadModelCatalog()');
  const before=[...p.context.TQ.models], ask=p.elements.askModelList.innerHTML, provider=p.elements.provModelList.innerHTML;
  p.context.TQ.api.post=async()=>{throw {error_name:'NETWORK'};};
  await p.run('loadModelCatalog()');
  assert.deepEqual([...p.context.TQ.models],before);
  assert.equal(p.elements.askModelList.innerHTML,ask);
  assert.equal(p.elements.provModelList.innerHTML,provider);
  assert(p.logs.at(-1)[0].includes('Không đọc được danh sách model'));
});
test('stored refusal hint survives unrelated failures and candidate success, resets only stored success',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  const base=p.context.TQ.api.post;
  let error={error_name:'CIRCUIT_OPEN'};
  p.context.TQ.api.post=async(path,...args)=>{
    if(path!=='/qagent_probe')return base(path,...args);
    if(error)throw error;
    return {ok:true,candidate:!!p.elements.ltHost.value};
  };
  await p.elements.ltTest.onclick();
  error={error_name:'PROVIDER_AUTH_FAILED'};await p.elements.ltTest.onclick();
  error={error_name:'CIRCUIT_OPEN'};await p.elements.ltTest.onclick();
  assert(!p.elements.provCircuit.textContent.includes('Đã thử nhiều lần'));
  await p.elements.ltTest.onclick();
  const expected='Đã thử nhiều lần mà kết nối vẫn chưa mở — đường kết nối có thể đang kẹt; hãy lưu lại cấu hình hoặc nạp lại danh sách model, nếu vẫn không được thì nhờ người vận hành đặt lại ở tầng máy chủ.';
  assert.equal(p.elements.provCircuit.textContent,expected);
  assert(!p.elements.ltLog.textContent.includes(expected));
  p.elements.ltHost.value='https://candidate.invalid';error=null;
  await p.elements.ltTest.onclick();
  p.run('providerControl.render()');await p.run('loadModelCatalog()');
  assert.equal(p.elements.provCircuit.textContent,expected);
  p.elements.ltHost.value='';await p.elements.ltTest.onclick();
  assert(!p.elements.provCircuit.textContent.includes('Đã thử nhiều lần'));
});
test('probe copy uses the response mode and the pinned mode-neutral request line',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  assert(html.includes('<h3>Kiểm tra · log</h3>'));
  for(const candidate of [true,false]){
    let finish;
    p.context.TQ.api.post=()=>new Promise(r=>finish=r);
    const task=p.elements.ltTest.onclick();
    assert.equal(p.elements.ltLog.textContent,'POST /qagent_probe');
    finish({ok:true,candidate,model:'model'});await task;
    assert.equal(p.logs.at(-1)[0],candidate
      ?'Kiểm tra thành công với giá trị đã nhập (field nào để trống thì lấy giá trị đã lưu)'
      :'Kiểm tra thành công với cấu hình đã lưu');
    assert(p.elements.ltLog.textContent.startsWith('Thành công · '));
  }
  p.context.TQ.api.post=async()=>{throw {error_name:'PROVIDER_AUTH_FAILED'};};
  await p.elements.ltTest.onclick();
  assert.equal(p.logs.at(-1)[0],'Kiểm tra thất bại: PROVIDER_AUTH_FAILED');
});
test('circuit hints describe automatic retesting without naming an operator',async()=>{
  const p=page();
  for(const [state,secs,expected] of [
    ['open',0,'thời gian chờ đã qua, lần thử tiếp theo sẽ tự kiểm tra lại — hãy hỏi lại ở tab Hỏi'],
    ['open',9,'đang chờ, lần thử tiếp theo sau khi hết chờ sẽ tự kiểm tra lại'],
    ['open',null,'Mở khóa rồi lưu lại'],
    ['half_open',0,'người vận hành']]){
    p.reply.provider.circuit={state,cooldown_remaining_sec:secs};p.context.statusReply=p.reply;
    p.run('providerControl.status(statusReply)');
    assert(p.elements.provCircuit.textContent.includes(expected));
    if(secs===9)assert(p.elements.provCircuit.textContent.includes('9'));
  }
});
test('loadBe cannot restore an invitation while control is locked, off or pending',async()=>{
  const p=page();p.context.NG_BE_CUR={};
  p.run(htmlFunction('loadBe','/* Night uses the same page capability'));
  for(const phase of ['locked','off','pending']){
    if(phase==='off')p.run("providerControl.status({control:{kill_switch:true}})");
    if(phase==='pending'){p.run("providerControl.status({control:{kill_switch:false}})");await p.run('providerControl.unlock(true)');p.run('providerControl.busy(true)');}
    await p.run('loadBe()');
    for(const id of ['ngBeApi','ngBeQs']){
      assert(!p.elements[id].title.includes('click để chuyển'));
      assert.equal(p.elements[id]['aria-disabled'],'true');
    }
  }
  p.run('providerControl.busy(false)');
  for(const id of ['ngBeApi','ngBeQs'])assert(p.elements[id].title.includes('click để chuyển'));
});


test('both Qwen health views agree on local-only, pending, loading, down and missing gateway data',async()=>{
  const p=page();p.run(htmlFunction('refreshServices','/* ═════════════════ VÙNG'));
  for(const [qwen,tag,cell,dot,width] of [
    [{ok:true,state:'ready',local_only:true,upstream_ok:null},'chạy tại chỗ','chạy tại chỗ',' ok','100'],
    [{ok:true,state:'ready',local_only:false,upstream_ok:null},'chưa rõ','Upstream: chưa rõ','','45'],
    [{ok:false,state:'loading',loading:true},'Đang nạp model','Đang nạp model',' wr','45'],
    [{ok:false,state:'down'},'down','down',' wr','8'],
    [{ok:true,state:'ready'},'up','up',' ok','100']]){
    p.context.TQ.api.get=async()=>({services:{qwen}});
    await p.run('refreshServices(true)');
    const panel=p.elements.modelLoad.innerHTML.split('<span>qwen</span>')[1].split('<span>bge</span>')[0];
    const row=p.elements.diagSvc.innerHTML.split('<tr>').find(v=>v.includes('</i>qwen</td>'));
    assert(panel.includes(tag)&&panel.includes('width:'+width+'%'));
    assert(row.includes(cell)&&row.includes('class="dot'+dot+'"'));
  }
});

test('malformed catalog response preserves both last-good option lists',async()=>{
  const p=page();await p.run('loadModelCatalog()');
  const options=p.elements.askModelList.innerHTML;
  p.context.TQ.api.post=async()=>({ok:true});
  await p.run('loadModelCatalog()');
  assert.deepEqual([...p.context.TQ.models],['saved']);
  assert.equal(p.elements.askModelList.innerHTML,options);
  assert.equal(p.elements.provModelList.innerHTML,options);
  assert(p.logs.at(-1)[0].includes('BAD_RESPONSE'));
});
// ===== QSAVE S4 legs: LB-3 + §15.6 + §15.7 (draft-v36) =====

test('LB-3 (a) TIMEOUT with http_status 401 locks by first-match-wins',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  p.context.TQ.api.post=async()=>{throw {error_name:'TIMEOUT',http_status:401};};
  await assert.rejects(()=>p.run("providerControl.send('/qagent_probe',{},1000)"));
  assert(p.elements.ltSave.disabled);
});

test('LB-3 (a) TIMEOUT non-save locks, TIMEOUT save stays unlocked',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  p.context.TQ.api.post=async()=>{throw {error_name:'TIMEOUT'};};
  await assert.rejects(()=>p.run("providerControl.send('/qagent_probe',{},1000)"));
  assert(p.elements.ltSave.disabled);
  await p.run('providerControl.unlock(true)');
  await assert.rejects(()=>p.run("providerControl.send('/qagent_save',{},1000)"));
  assert(!p.elements.ltSave.disabled);
});

test('LB-3 (b) parseable 503 body with locking name and loading text becomes MODEL_LOADING no-lock',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  const body=JSON.stringify({ok:false,error_name:'QAGENT_DOWN',error:'loading model now'});
  p.context.fetch=async()=>({ok:false,status:503,text:async()=>body});
  const source=html.slice(html.indexOf('const TQ={'),html.indexOf('TQ.fx='));
  const c=vm.createContext({AbortController,setTimeout,clearTimeout,fetch:p.context.fetch,TQ:{api:{err:e=>e.error_name||e.error||String(e),errorText:e=>e.error||e.error_name}}});
  vm.runInContext(source,c);
  await assert.rejects(()=>vm.runInContext("TQ.api.post('/qagent_probe',{},1000)",c),e=>e.error_name==='MODEL_LOADING');
  p.context.TQ.api.post=async()=>{throw {error_name:'MODEL_LOADING'};};
  await assert.rejects(()=>p.run("providerControl.send('/qagent_probe',{},1000)"));
  assert(!p.elements.ltSave.disabled);
});

test('LB-3 (f) NETWORK maps phase offline',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  p.context.TQ.api.post=async()=>{throw {error_name:'NETWORK'};};
  await assert.rejects(()=>p.run("providerControl.send('/qagent_probe',{},1000)"));
  assert(p.run('providerControl.offline()')===true);
});

test('LB-3 (g) kill_switch maps phase off and stays off under failure',async()=>{
  const p=page();
  p.run('providerControl.status({control:{kill_switch:true}})');
  assert(!p.run('providerControl.canStart()'));
  p.context.TQ.api.post=async()=>{throw {error_name:'QAGENT_DOWN'};};
  await p.run('providerControl.unlock(true)').catch(()=>{});
  await p.run('loadProvider()').catch(()=>{});
  assert(p.elements.provControlState.textContent.includes('Người vận hành'));
});

test('§15.6 QAGENT_BAD_RESPONSE packet stays unlocked; NETWORK locks',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  p.context.TQ.api.post=async()=>{throw {ok:false,error_name:'QAGENT_BAD_RESPONSE',error:'bad body'};};
  await assert.rejects(()=>p.run("providerControl.send('/qagent_probe',{},1000)"));
  assert(!p.elements.ltSave.disabled);
  p.context.TQ.api.post=async()=>{throw {error_name:'NETWORK'};};
  await assert.rejects(()=>p.run("providerControl.send('/qagent_probe',{},1000)"));
  assert(p.elements.ltSave.disabled);
});

test('§15.7 no-token fall-through: initial-load rejection falls through to failure',async()=>{
  const p=page();
  assert(!p.run('providerControl.open()'));
  p.context.TQ.api.post=async()=>{throw {error_name:'PROVIDER_AUTH_FAILED'};};
  await p.run('refreshProvider()');
  assert(p.elements.ltSave.disabled);
  assert(p.elements.provState.textContent.length>0);
});

test('§15.7 unlock-catch routes failure only when seq matches epoch',async()=>{
  const p=page();
  p.context.TQ.api.get=async()=>{throw {error_name:'QAGENT_DOWN'};};
  const ok=await p.run('providerControl.unlock(true)');
  assert.equal(ok,false);
  assert(p.elements.ltSave.disabled);
});

test('§15.7 QAGENT_DOWN initial-load sets unavailable until a successful status',async()=>{
  const p=page();
  p.context.TQ.api.post=async()=>{throw {error_name:'QAGENT_DOWN'};};
  await p.run('refreshProvider()');
  assert(p.elements.provUnlock.disabled);
  p.run('providerControl.status({control:{kill_switch:false},provider:{circuit:{}}})');
  assert(!p.elements.provUnlock.disabled);
});

test('§15.7 degraded never bumps epoch; fall-through kills handshake and send re-unlocks',async()=>{
  const p=page();await p.run('providerControl.unlock()');
  const before=p.run('providerControl.open()');
  p.context.TQ.api.post=async(path)=>{ if(path==='/qagent_status') throw {error_name:'PROVIDER_AUTH_FAILED'}; return {ok:true,model_id:'saved',backend:'local'}; };
  await p.run('refreshProvider()');
  assert.equal(p.run('providerControl.open()'),before);
  assert(!p.elements.ltSave.disabled);
  let finish;
  const p2=page();
  p2.context.TQ.api.get=()=>new Promise(r=>finish=r);
  const pending=p2.run('providerControl.unlock()');
  p2.context.TQ.api.post=async(path)=>{ if(path==='/qagent_status') throw {error_name:'PROVIDER_AUTH_FAILED'}; return {ok:true,model_id:'saved',backend:'local'}; };
  await p2.run('refreshProvider()');
  finish({ok:true,control_token:'late'});
  assert.equal(await pending,false);
});

test('§9.6 preservation: failure never overwrites phase off at every censused site',async()=>{
  const p=page();
  p.run('providerControl.status({control:{kill_switch:true}})');
  p.run("providerControl.failure({error_name:'NETWORK'})");
  assert(p.elements.provControlState.textContent.includes('Người vận hành'));
  p.run("providerControl.failure({error_name:'QAGENT_CONTROL_DISABLED'})");
  assert(p.elements.provControlState.textContent.includes('Người vận hành'));
  p.run("providerControl.failure({error_name:'QAGENT_DOWN'})");
  assert(p.elements.provControlState.textContent.includes('Người vận hành'));
  p.run("providerControl.degraded({error_name:'PROVIDER_AUTH_FAILED'})");
  assert(p.elements.provControlState.textContent.includes('Người vận hành'));
});
