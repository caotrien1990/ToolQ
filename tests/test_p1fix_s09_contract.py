"""S9 contract hardening (C5): uniform CONTROL_CHARS reject at normalize's tail.

Plan: STAGE2_PLAN.md Sprint 9 (v8, SHA b6072a27...). The contract path's
NUL check used to cover the file kind only (NUL-only, plus the `replaced`
flag); non-file kinds passed unchecked. S9 hoists ONE uniform content
check to the COMMON TAIL of `normalize` (bin/clm_lib/input_pipeline.py):
on `result["content"]`, after the kind branches AND after the
redaction/heartbeat-strip (the checked string IS the shipped string),
before return -- and before the code-chunking block, so chunkers never
run on dirty content. Rejection error: INPUT_DECODE_REJECTED (bare code,
identical to the retained file-branch carrier).

The file-branch check at :80-81 (`detected.replaced` OR NUL in
`detected.text`) is RETAINED byte-identical (DEC-E4): it is the only
carrier of the `replaced` flag, which the common tail cannot see
(`detected` is local to the file branch). The file kind GAINS C0/DEL
rejection through the tail check; a file NUL is caught by :80 first
(same error either way -- the pre/post evidence pair in the sprint
record proves the tail check is what newly rejects file C0).

input_contract.py is NOT edited by S9: the decoder is S22's unification
target, and `contract_enabled` stays untouched (the path stays OFF).
ENABLEMENT IS REJECTED for this campaign: no env flip, no migration.

Extension set at input_pipeline.py:77 (recorded per plan): {".pdf",
".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp"}. The registry kinds
are text/code/document/image -- no capability has kind "pdf", so the
"pdf" half of the kind disjunct is unreachable via lookup (DEC-C9);
.pdf files are caught by the suffix arm. "document" is the registry
table's own kind, never a normalize kind: rejected at :48 as unknown.

Harness: package imports (as the phase-1 tests do). The autouse
`_isolate_ingest_roots` fixture in tests/conftest.py puts tmp_path
inside the allowed ingest roots, so file-kind fixtures work with real
temp files + explicit snapshots.
"""

import sys
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))

from clm_lib import input_contract as ic  # noqa: E402
from clm_lib import input_pipeline as ip  # noqa: E402
from clm_text_integrity import CONTROL_CHARS  # noqa: E402

CLEAN = "clean fact with prose"
PAYLOADS = {
    "clean": CLEAN,
    "nul": "bad\x00fact",
    "bel": "ding\x07bell",
    "esc": "ansi\x1b[0m",
    "del": "rub\x7fout",
}
TEXT_KINDS = ["manual_text", "clipboard", "chat", "code"]


def _text_body(kind, payload):
    body = {"source_type": kind, "zone": "Z1", "content": payload}
    if kind == "url":
        body["url"] = "https://example.test/doc"
    return body


def _file_case(tmp_path, payload, name="doc.txt"):
    path = tmp_path / name
    path.write_bytes(b"on-disk placeholder\n")
    return {"source_type": "file", "zone": "Z1", "path": str(path)}, payload.encode("utf-8")


def test_normalize_rejects_nul_reachable_kinds(tmp_path):
    started = time.monotonic()
    # Shared-constant pin: normalize rejects exactly the S1 set.
    assert ip.CONTROL_CHARS is CONTROL_CHARS
    assert len(CONTROL_CHARS) == 30
    # Matrix: 6 reachable kinds x clean/NUL/C0 payloads.
    for kind in TEXT_KINDS + ["url"]:
        for label, payload in PAYLOADS.items():
            body = _text_body(kind, payload)
            if label == "clean":
                res = ip.normalize(body)
                assert res["content"] == CLEAN
                assert res["original_source_type"] == kind
            else:
                with pytest.raises(ValueError) as excinfo:
                    ip.normalize(body)
                assert str(excinfo.value) == "INPUT_DECODE_REJECTED"
    for label, payload in PAYLOADS.items():
        body, snapshot = _file_case(tmp_path, payload)
        if label == "clean":
            res = ip.normalize(body, snapshot=snapshot)
            assert res["content"] == CLEAN
            assert res["original_source_type"] == "file"
        else:
            with pytest.raises(ValueError) as excinfo:
                ip.normalize(body, snapshot=snapshot)
            assert str(excinfo.value) == "INPUT_DECODE_REJECTED"
    # "document" is never a normalize kind: rejected at :48 as unknown.
    with pytest.raises(ValueError) as excinfo:
        ip.normalize({"source_type": "document", "zone": "Z1", "content": CLEAN})
    assert str(excinfo.value) == "INPUT_SOURCE_UNSUPPORTED"
    # CR exemption: tab/CR/LF are NOT in CONTROL_CHARS (explicit matrix cases).
    for exempt in ("line1\r\nline2", "a\tb", "a\rb", "plain\ntext"):
        res = ip.normalize(_text_body("manual_text", exempt))
        assert res["content"] == exempt
    assert time.monotonic() - started < 5


def test_normalize_pdf_image_parser_reject(tmp_path):
    # DEC-C9: no capability has kind "pdf"; .pdf resolves to "document".
    assert ic.resolve_capability("x.pdf").kind == "document"
    assert "pdf" not in {c.kind for c in ic.capability_registry().values()}
    # Kind arm: image capability via lookup.
    assert ic.resolve_capability("shot.png").kind == "image"
    path = tmp_path / "shot.png"
    path.write_bytes(b"image-bytes")
    with pytest.raises(ValueError) as excinfo:
        ip.normalize({"source_type": "image", "zone": "Z1", "path": str(path)},
                     snapshot=b"image-bytes")
    assert str(excinfo.value).startswith("INPUT_LOCAL_PARSER_UNAVAILABLE")
    # Suffix arm: every extension in the :77 set rejects, whatever the kind.
    for ext in (".pdf", ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp"):
        path = tmp_path / ("doc" + ext)
        path.write_bytes(b"payload")
        with pytest.raises(ValueError) as excinfo:
            ip.normalize({"source_type": "file", "zone": "Z1", "path": str(path)},
                         snapshot=b"payload")
        assert str(excinfo.value).startswith("INPUT_LOCAL_PARSER_UNAVAILABLE")
    # Kind "pdf" + .pdf path: caught by the suffix arm, not the kind disjunct.
    path = tmp_path / "doc.pdf"
    path.write_bytes(b"%PDF-1.7")
    with pytest.raises(ValueError) as excinfo:
        ip.normalize({"source_type": "pdf", "zone": "Z1", "path": str(path)},
                     snapshot=b"%PDF-1.7")
    assert str(excinfo.value).startswith("INPUT_LOCAL_PARSER_UNAVAILABLE")


def test_normalize_rejects_replaced_input(tmp_path):
    # S22 pinned-behavior change #4: b"\x80\x81\x82" is now REFUSED by
    # the shared decoder (no latin-1 fallback), and normalize rejects
    # it via the refused arm. The error name at normalize level is
    # unchanged: INPUT_DECODE_REJECTED. The test NAME is kept (it pins
    # the normalize-level rejection, not the decoder's old shape).
    det = ic.detect_encoding_and_language(b"\x80\x81\x82")
    assert det.refused is True and det.reason == "undecodable"
    assert det.encoding is None and det.text == ""
    path = tmp_path / "odd.txt"
    path.write_bytes(b"\x80\x81\x82")
    body = {"source_type": "file", "zone": "Z1", "path": str(path)}
    with pytest.raises(ValueError) as excinfo:
        ip.normalize(body, snapshot=b"\x80\x81\x82")
    assert str(excinfo.value) == "INPUT_DECODE_REJECTED"


def test_contract_stays_off_by_default(monkeypatch):
    monkeypatch.delenv("CLM_INPUT_CONTRACT", raising=False)
    assert ic.contract_enabled() is False
