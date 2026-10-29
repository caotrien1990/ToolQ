"""Sprint 2 (B7) tests — graph node labels must not be raw JSON.

Imports the REAL module-level ``_graph_label_snip`` from ``clm_lib.routes_read``
(plan guardrail: no extracted copies for the fix's tests — an extracted-copy
test can false-green). Byte-identity oracle for the fall-through / plain-text
cases is a VENDORED copy of the pre-fix nested ``_snip`` (routes_read.py
:2430-2441 at pin 4E09019D...), kept below as ``_legacy_snip``.
"""
import json
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "bin") not in sys.path:
    sys.path.insert(0, str(ROOT / "bin"))

from clm_lib.routes_read import _graph_label_snip  # noqa: E402


def _legacy_snip(s: Any, n: int) -> str:
    """Pre-fix nested _snip, copied verbatim (oracle for byte-identity)."""
    import re as _re
    t = str(s or "")
    t = _re.sub(r"```.*?```", " ", t, flags=_re.S)       # code blocks
    t = _re.sub(r"`[^`]*`", " ", t)                       # inline code
    t = _re.sub(r"https?://\S+", " ", t)                  # urls
    t = _re.sub(r"[#*|>~\[\]{}]{1,}", " ", t)             # md tokens
    t = _re.sub(r"[=-]{3,}", " ", t)                      # md rulers
    t = " ".join(t.split())
    return t[:n]


POINT_DOC = (
    '{"point_id": "dp_10293", "title": "Quy trinh chuan bi du lieu huan luyen", '
    '"text": "Noi dung that cua diem chung cat: can lam sach du lieu tho, '
    'loai bo cac doan trung lap va chuan hoa dinh dang truoc khi dua vao '
    'mo hinh; buoc nay quyet dinh chat luong dau ra cua toan bo he thong.", '
    '"score": 0.9123, "zone": "Z5", "kind": "procedure"}'
)


# --- ladder step 1: full parse -------------------------------------------

def test_full_json_extracts_text_value():
    doc = '{"point_id": "dp_1", "text": "Nội dung thật của điểm chưng cất", "score": 0.5}'
    out = _graph_label_snip(doc, 240)
    assert out == "Nội dung thật của điểm chưng cất"
    assert '"point_id"' not in out


def test_key_priority_text_beats_title():
    doc = '{"title": "Tiêu đề phụ", "text": "Thân bài chính"}'
    assert _graph_label_snip(doc, 240) == "Thân bài chính"


def test_full_json_unescapes_quotes():
    doc = json.dumps({"text": 'Anh noi "xin chao" voi toi', "score": 1},
                     ensure_ascii=False)
    assert _graph_label_snip(doc, 240) == 'Anh noi "xin chao" voi toi'


def test_nested_object_key_one_level():
    doc = '{"id": 7, "meta": {"summary": "Tom tat ben trong"}, "zone": "Z1"}'
    assert _graph_label_snip(doc, 240) == "Tom tat ben trong"


def test_top_level_array_of_objects():
    doc = '[{"text": "Noi dung trong mang"}, {"text": "Thu hai"}]'
    assert _graph_label_snip(doc, 240) == "Noi dung trong mang"


def test_extracted_text_still_runs_legacy_pipeline():
    doc = '{"text": "Doc **tai lieu** tai https://example.com/a ngay"}'
    raw = "Doc **tai lieu** tai https://example.com/a ngay"
    assert _graph_label_snip(doc, 240) == _legacy_snip(raw, 240)


# --- ladder step 2: truncated prefix, tolerant regex ----------------------

def test_truncated_json_uses_regex_extraction():
    prefix = POINT_DOC[:240]
    assert len(prefix) == 240
    out = _graph_label_snip(prefix, 240)
    assert out == "Quy trinh chuan bi du lieu huan luyen"
    assert '"point_id"' not in out and '"text":' not in out
    # truncation still applies AFTER extraction
    assert _graph_label_snip(prefix, 20) == "Quy trinh chuan bi d"


def test_truncated_json_regex_unescapes():
    doc = json.dumps({"title": 'Ke hoach "dac biet" cho quy',
                      "text": "x" * 260}, ensure_ascii=False)
    out = _graph_label_snip(doc[:240], 240)
    assert out == 'Ke hoach "dac biet" cho quy'


# --- extraction yields empty -> "" (caller owns the fallback) -------------

def test_empty_extraction_returns_empty_string():
    assert _graph_label_snip('{"text": ""}', 240) == ""
    assert _graph_label_snip('{"text": "", "title": ""}', 240) == ""


def test_empty_extraction_regex_path_returns_empty_string():
    doc = '{"title": "", "text": "' + "y" * 260 + '"}'
    assert _graph_label_snip(doc[:240], 240) == ""


# --- ladder step 3: fall through byte-identical to the legacy _snip -------

def test_plain_text_byte_identical():
    cases = [
        "Họp lúc 9h sáng mai tại phòng 2, mang theo báo cáo tháng.",
        "[Ghi chú] Nhắc lịch bảo trì máy lúc 14h chiều nay.",
        "{nhắc nhỏ} Nộp báo cáo trước thứ Sáu.",
        "# Tiêu đề chính\n\n- Mục **quan trọng** và `code` kèm https://example.com/x",
        "Xem chi tiet tai https://example.com/abc?x=1 roi quay lai day.",
        "Dong dau tien\nDong thu hai    nhieu   khoang trang",
    ]
    for text in cases:
        for n in (48, 70, 240):
            assert _graph_label_snip(text, n) == _legacy_snip(text, n)


def test_fenced_json_falls_through_unchanged():
    text = '```json\n{"text": "abc"}\n```\nGhi chu them o cuoi'
    assert _graph_label_snip(text, 240) == _legacy_snip(text, 240)


def test_json_without_human_key_falls_through_unchanged():
    doc = '{"point_id": "dp_9", "score": 0.25, "zone": "Z1"}'
    assert _graph_label_snip(doc, 240) == _legacy_snip(doc, 240)
    assert '"point_id"' in _graph_label_snip(doc, 240)


def test_json_array_of_strings_falls_through_unchanged():
    doc = '["tao", "chuoi", "cam"]'
    assert _graph_label_snip(doc, 240) == _legacy_snip(doc, 240)


def test_unterminated_first_value_falls_through_unchanged():
    # The tolerant regex needs a CLOSED string value; a 240-char prefix cut
    # inside the first human value is the plan's accepted fall-through shape.
    doc = '{"text": "' + "z" * 260 + '", "role": "user"}'
    prefix = doc[:240]
    assert _graph_label_snip(prefix, 240) == _legacy_snip(prefix, 240)


def test_none_and_empty_inputs():
    assert _graph_label_snip(None, 70) == ""
    assert _graph_label_snip("", 70) == ""


# --- timing gate (plan R10): ladder < 1 ms/call avg over 1,000 calls ------

def test_ladder_timing_under_1ms_per_call():
    prefix = POINT_DOC[:240]
    for _ in range(50):  # warm-up: first-call imports
        _graph_label_snip(prefix, 240)
    start = time.perf_counter()
    for _ in range(1000):
        _graph_label_snip(prefix, 240)
    avg_ms = (time.perf_counter() - start) / 1000 * 1000
    assert avg_ms < 1.0, f"ladder too slow: {avg_ms:.3f} ms/call"
