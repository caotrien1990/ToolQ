'use strict';
const fs=require('fs'),path=require('path'),vm=require('vm'),assert=require('assert/strict');
const html=fs.readFileSync(path.join(__dirname,'../toolQ_UI/Qwen_html_20260819_council.html'),'utf8');
const start=html.indexOf('function initP3Primary(){'),end=html.indexOf('function initP4(){',start);
assert(start>0&&end>start);
for(const enabled of [null,'0','1']){
 const panel={hidden:false};
 const s={document:{getElementById:()=>panel},localStorage:{getItem:()=>enabled}};
 vm.runInNewContext(html.slice(start,end),s);
 assert.equal(panel.hidden,enabled!=='1');
}
const block=html.slice(html.indexOf('<div id="p3Primary"'),html.indexOf('<div class="rt">chính'));
assert(block.includes('data-go="ingest">Nạp'));
assert(block.includes('data-go="ask">Hỏi'));
assert(block.includes('data-go="recent">Thư viện'));
for(const id of ['ingest','ask','recent'])assert(html.includes('id="pg-'+id+'"'));
assert(!block.includes('PTS'));
console.log('PASS P3 UI: default-off; three controls target existing pages; no metrics');
