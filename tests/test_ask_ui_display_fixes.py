"""Ask tab display fixes: degraded badge + duplicate-source dedupe (UI only).

Behavioral tests in the style of test_sixpoint_ask_ui.py: extract the helper
slice from the served HTML and run it under node.
"""
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"


def _helpers_source():
    html = HTML.read_text(encoding="utf-8")
    start = html.index("function srcDisplayRef")
    end = html.index("function toggleCitations")
    esc_stub = "const esc=s=>String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');\n"
    return esc_stub + html[start:end]


DRIVER = r"""
const input=JSON.parse(require("fs").readFileSync(0,"utf8"));
eval(input.source);
const out={};
const srcs=[
  {n:1,source_ref:"x.jsonl:4673",score:0.9143},
  {n:2,source_ref:"y.jsonl:10",score:0.5},
  {n:3,source_ref:"x.jsonl:4673",score:0.9143}
];
const dd=dedupeSources(srcs);
out.src_len=dd.length;
out.src_ns=dd.map(s=>s.n);
const hi=dedupeSources([
  {n:1,source_ref:"a:1",score:0.3},
  {n:2,source_ref:"a:1",score:0.9}
]);
out.hi_len=hi.length;
out.hi_n=hi[0]&&hi[0].n;
const hits=dedupeHits([
  {id:1,source_path:"feature-bleed-2.html",source_line_start:3,score:0.6},
  {id:2,source_path:"feature-bleed-2.html",source_line_start:3,score:0.7},
  {id:3,source_path:"tail_read.py",source_line_start:9,score:0.4}
]);
out.hit_len=hits.length;
out.hit_ids=hits.map(h=>h.id);
out.badge_none=degBadgeHtml({});
out.badge_deg=degBadgeHtml({degraded:true});
out.badge_part=degBadgeHtml({partial:true,graph_degraded_reason:"graph offline"});
out.block_toggle=srcZoneBlock(srcs).includes("trích dẫn (2)");
console.log(JSON.stringify(out));
"""


def _run():
    proc = subprocess.run(["node", "-e", DRIVER], input=json.dumps({"source": _helpers_source()}),
                          text=True, encoding="utf-8", capture_output=True, timeout=15)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def test_dedupe_sources_collapses_same_ref_keeps_first_on_tie():
    out = _run()
    assert out["src_len"] == 2
    assert out["src_ns"] == [1, 2]


def test_dedupe_sources_keeps_highest_score():
    out = _run()
    assert out["hi_len"] == 1
    assert out["hi_n"] == 2


def test_dedupe_hits_collapses_same_path_and_line():
    out = _run()
    assert out["hit_len"] == 2
    assert out["hit_ids"] == [2, 3]


def test_degraded_badge_only_when_flagged():
    out = _run()
    assert out["badge_none"] == ""
    assert "kết quả suy giảm" in out["badge_deg"]
    assert "kết quả từng phần" in out["badge_part"]
    assert "graph offline" in out["badge_part"]


def test_citation_toggle_counts_distinct_sources():
    out = _run()
    assert out["block_toggle"] is True
