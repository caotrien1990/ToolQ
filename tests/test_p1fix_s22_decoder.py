"""P1FIX Sprint 22 (C4): shared BOM-aware decoder + watcher compat shim.

Plan: STAGE2_PLAN.md section "Sprint 22" (POST-SOAK ONLY; G-SOAK ended
06:23 17/11/2026, verified expired at S22 execution). The shared decoder
lives in clm_lib/input_contract.py (detect_encoding_and_language); the
watcher's _decode_text_bytes is a shape-preserving shim delegating to it.

Ladder (DECIDED): BOM (utf-16/utf-8-sig) -> utf-8 strict -> guarded
BOM-less UTF-16 heuristic -> cp1252 -> REFUSE. cp1258 DROPPED; the
latin-1 last resort is DROPPED (pinned-behavior change #4).

D-S22-1 (NUL fall-through, FORCED by the plan's own requirements): a
guess rung whose decoded text bears NUL does NOT return it -- at a
non-terminal rung the ladder FALLS THROUGH to the next rung (BOM-less
UTF-16LE bytes decode successfully under UTF-8 strict as NUL-interleaved
text, so a refuse at the UTF-8 rung would make the heuristic
unreachable); at the terminal cp1252 rung it REFUSES. The BOM rung is
AUTHORITATIVE and exempt: the incident file's decoded text carries 854
ESC chars (genuine ANSI content, zero NUL), and the plan pins the
incident file as the BOM-rung positive control. The predicate is NUL
ONLY -- not the full S1 CONTROL_CHARS set -- because the plan's
calibration set explicitly includes the incident file's content
re-encoded BOM-less with a 100% TP criterion: a full-set check on the
heuristic rung refuses it (ESC content) and would force the fallback
over an ANSI artifact, not a heuristic failure. NUL is the misdecode
signal (the plan's own 4-CRITERIA calls S1's constant "the NUL signal"
in this sprint); other CONTROL_CHARS in honestly decoded text are
content, policed downstream by S1/S3/S9 -- never a decode refusal.
This narrows the DEC-B54(a) parenthetical ("refusal predicate = S1's
CONTROL_CHARS") to its NUL member at the decoder's guess rungs; the
deviation is recorded here and in the run log for G3b judgment. A
failed BOM decode refuses ("undecodable") -- the BOM claims an encoding
that does not decode; no fall-through into misdecoding.

D-S22-2: refusal reason codes are "control_chars" (terminal rung
decoded but NUL-bearing -- the code names the S1 set the NUL member
comes from) and "undecodable" (no rung decoded / BOM decode failed).

D-S22-7: heuristic decodes are labelled "utf-16-le"/"utf-16-be",
distinct from the BOM rung's "utf-16" -- the calibration test must be
able to tell a heuristic fire from a BOM decode by the label alone.

The E1 tripwire (test_decode_guard_corpus_tripwire) asserts decode/guard
agreement on the NUL dimension only: the guard's mojibake, round-trip,
and non-NUL control dimensions are guard-only, not decoder dimensions.
The corpus excludes low-interleave UTF-16 (the heuristic's designed
blind spot, where conservative refusal is correct by design).
"""

from __future__ import annotations

import importlib.util
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib import input_contract as ic  # noqa: E402
from clm_text_integrity import validate_text_integrity  # noqa: E402

INCIDENT = (
    ROOT / "staging" / "q-hardening" / "retro_lock_1_1_to_1_4"
    / "HERMC2_DIRECT_RAW_OUTPUT.txt"
)

# Pre-land baseline: contract-decoder time on the 100-file corpus,
# measured 19/11/2026 by probe_s22_calib.py (0.053 ms/file). The
# benchmark asserts the new decoder stays within 2x of it (D-S22-3).
BASELINE_PER_FILE_MS = 0.053

VIET = "Xin chào đồng nghệ — tiếng Việt có dấu đầy đủ.\nDòng hai: 1234567890."
ASCII_DOC = "Hello world, this is a test file.\nSecond line here.\nThird line.\n"
MIXED = "ABC 123 — café — Xin chào — end."


def _refused(det: Any) -> str:
    """Assert the full 7-field refused payload (DEC-B48 + DEC-C36)."""
    assert det.text == ""
    assert det.encoding is None
    assert det.language is None
    assert det.refused is True
    assert det.reason in ("control_chars", "undecodable")
    assert det.bom is False
    assert det.replaced is False
    return str(det.reason)


def _accepted(det: Any, encoding: str, text: str) -> None:
    assert det.refused is False
    assert det.reason is None
    assert det.encoding == encoding
    assert det.text == text
    assert det.replaced is False


def load_watcher() -> Any:
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_s22_test", BIN / "clm_folder_watcher.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def watcher() -> Any:
    return load_watcher()


@pytest.fixture
def conn(watcher: Any):
    c = sqlite3.connect(":memory:")
    watcher.ensure_schema(c)
    c.commit()
    try:
        yield c
    finally:
        c.close()


# ------------------------------------------------------------------ rungs

def test_decoder_bom_utf16le():
    for text in (ASCII_DOC, VIET, MIXED):
        det = ic.detect_encoding_and_language(text.encode("utf-16"))
        _accepted(det, "utf-16", text)
        assert det.bom is True
    # Explicit BE BOM (FE FF) also decodes via the BOM rung.
    det = ic.detect_encoding_and_language(b"\xfe\xff" + ASCII_DOC.encode("utf-16-be"))
    _accepted(det, "utf-16", ASCII_DOC)
    assert det.bom is True


def test_decoder_bomless_utf16le_heuristic():
    for text in (ASCII_DOC, VIET, MIXED):
        det = ic.detect_encoding_and_language(text.encode("utf-16-le"))
        _accepted(det, "utf-16-le", text)
        assert det.bom is False
        assert det.language in ("en", "vi", "und")


def test_decoder_bomless_utf16be_heuristic():
    # DEC-B54(f): the heuristic covers LE + BE (both interleave patterns).
    for text in (ASCII_DOC, VIET, MIXED):
        det = ic.detect_encoding_and_language(text.encode("utf-16-be"))
        _accepted(det, "utf-16-be", text)
        assert det.bom is False


def test_decoder_rejects_nul():
    assert _refused(ic.detect_encoding_and_language(b"a\x00b")) == "control_chars"
    assert _refused(ic.detect_encoding_and_language(b"\x00\x00\x00\x00")) == "control_chars"
    # Odd-length NUL-interleaved bytes: not valid UTF-16, NUL-bearing.
    assert _refused(ic.detect_encoding_and_language(b"H\x00i\x00!")) == "control_chars"
    # NUL-bearing binary that is not UTF-16-shaped (low interleave ratio).
    assert _refused(ic.detect_encoding_and_language(b"hello\x00world\x00" * 4)) == "control_chars"
    # Undecodable bytes (undefined cp1252 + NUL): no rung decodes cleanly.
    assert _refused(ic.detect_encoding_and_language(b"\x81\xff\xfe binary \x00 junk")) == "undecodable"


def test_decoder_cp1252_clean_preserved():
    det = ic.detect_encoding_and_language(b"caf\xe9")
    _accepted(det, "cp1252", "café")
    assert det.bom is False
    cases = [
        "café au lait — naïve façade — über alles",
        "São Paulo, Zürich, Málaga, København",
        "“Hello,” she said — ‘it’s fine’ — 50€",
    ]
    for text in cases:
        det = ic.detect_encoding_and_language(text.encode("cp1252"))
        _accepted(det, "cp1252", text)


def test_decoder_utf8_preserved():
    for text in (ASCII_DOC, VIET, MIXED, "plain ascii"):
        det = ic.detect_encoding_and_language(text.encode("utf-8"))
        _accepted(det, "utf-8", text)
        assert det.bom is False
    det = ic.detect_encoding_and_language(b"\xef\xbb\xbfhello")
    _accepted(det, "utf-8", "hello")
    assert det.bom is True
    det = ic.detect_encoding_and_language(b"")
    _accepted(det, "utf-8", "")
    assert det.bom is False


# ------------------------------------------------------- tripwire + provenance

def _rung_oracle(raw: bytes) -> bool:
    """True when some HONEST strict decode yields NUL-free text.

    Honesty: utf-8/cp1252 decodes count directly; a BOM-less UTF-16
    decode counts ONLY when the heuristic guard fires for its direction
    (even length + interleave ratio above the shipped threshold over
    the sampled prefix) -- an unguarded utf-16 decode of arbitrary
    bytes is garbage, not evidence (b"hello\\x00world\\x00" decodes
    NUL-free as utf-16-le but its ratio is 0.167: correctly refused).
    The guard formula is re-derived here; the shipped constants are
    imported so the oracle tracks the calibrated threshold. The guard
    itself is pinned independently by the calibration test.
    """
    for enc in ("utf-8", "cp1252"):
        try:
            text = raw.decode(enc)
        except UnicodeDecodeError:
            continue
        if "\x00" not in text:
            return True
    if len(raw) % 2 == 0:
        prefix = raw[:ic.UTF16_SAMPLE_PREFIX_LEN]
        odd = prefix[1::2]
        even = prefix[0::2]
        ratio_le = odd.count(0) / len(odd) if odd else 0.0
        ratio_be = even.count(0) / len(even) if even else 0.0
        for enc, ratio in (("utf-16-le", ratio_le), ("utf-16-be", ratio_be)):
            if ratio > ic.UTF16_INTERLEAVE_THRESHOLD:
                try:
                    text = raw.decode(enc)
                except UnicodeDecodeError:
                    continue
                if "\x00" not in text:
                    return True
    return False


def test_decode_guard_corpus_tripwire():
    corpus: list[bytes] = [
        ASCII_DOC.encode("utf-8"),
        VIET.encode("utf-8"),
        b"\xef\xbb\xbfhello",
        b"caf\xe9",
        "café — naïve".encode("cp1252"),
        ASCII_DOC.encode("utf-16"),
        ASCII_DOC.encode("utf-16-le"),
        ASCII_DOC.encode("utf-16-be"),
        VIET.encode("utf-16-le"),
        b"",
        b"a\x00b",
        b"\x00\x00\x00\x00",
        b"hello\x00world\x00" * 4,
        b"\x81\xff\xfe binary \x00 junk",
        b"\x80\x81\x82",
        bytes(range(256)) * 2,
        b"\x1b[31mred\x1b[0m",  # ANSI content: honestly decoded, NUL-free
    ]
    for raw in corpus:
        det = ic.detect_encoding_and_language(raw)
        bomed = raw.startswith((b"\xff\xfe", b"\xfe\xff", b"\xef\xbb\xbf"))
        if bomed and not det.refused:
            # Authoritative rung: accept is trusted even when the content
            # bears CONTROL_CHARS (incident-file ESC content). The guard
            # still sees the text downstream; the decoder must not lie
            # about the encoding.
            assert det.bom is True
            continue
        if det.refused:
            assert not _rung_oracle(raw), "refused but a NUL-free rung decode exists"
        else:
            assert "\x00" not in det.text
            issues = validate_text_integrity(det.text).issues
            assert "nul_byte_present" not in issues

def test_decoder_provenance_carried():
    det = ic.detect_encoding_and_language(ASCII_DOC.encode("utf-16"))
    assert (det.encoding, det.bom, det.replaced, det.refused, det.reason) == (
        "utf-16", True, False, False, None)
    det = ic.detect_encoding_and_language(ASCII_DOC.encode("utf-8"))
    assert (det.encoding, det.bom, det.replaced, det.refused) == ("utf-8", False, False, False)
    assert det.language == "en"
    det = ic.detect_encoding_and_language(ASCII_DOC.encode("utf-16-le"))
    assert (det.encoding, det.bom) == ("utf-16-le", False)
    det = ic.detect_encoding_and_language(b"caf\xe9")
    assert (det.encoding, det.bom, det.language) == ("cp1252", False, "und")
    # The decoder does NO newline normalization (CRLF ownership: the shim).
    det = ic.detect_encoding_and_language(b"line1\r\nline2\rline3\n")
    assert det.text == "line1\r\nline2\rline3\n"
    assert det.refused is False
    # Refused payload carries the FULL 7 fields, never a fabricated decode.
    det = ic.detect_encoding_and_language(b"\x80\x81\x82")
    assert _refused(det) == "undecodable"


# ------------------------------------------------------------- calibration

CP1252_SET: list[tuple[str, bytes]] = [
    ("pinned", b"caf\xe9"),
    ("accents", "café au lait — naïve façade — über alles".encode("cp1252")),
    ("cities", "São Paulo, Zürich, Málaga, København".encode("cp1252")),
    ("punct", b"\x91\x92\x93\x94\x85\x96\x97\x80"),
    ("highbytes", b"\xe9\xe8\xea\xfb\xf9\xe7\xf1"),
    ("para", ("Le café est très bon. Voilà l'été — naïve façade, 100% sûr. " * 6).encode("cp1252")),
    ("quotes", "“Hello,” she said — ‘it’s fine’ — 50€".encode("cp1252")),
    ("mixed", b"plain ascii plus caf\xe9 and \x93quotes\x94"),
]

UTF16_SET: list[tuple[str, str, str]] = [
    ("viet-le", VIET, "utf-16-le"),
    ("viet-be", VIET, "utf-16-be"),
    ("ascii-le", ASCII_DOC, "utf-16-le"),
    ("ascii-be", ASCII_DOC, "utf-16-be"),
    ("mixed-le", MIXED, "utf-16-le"),
    ("mixed-be", MIXED, "utf-16-be"),
]


def test_decoder_calibration_sets():
    """P4-U8 gate evidence: 0 FP on the cp1252 set + 100% TP on UTF-16.

    Set sizes are asserted (plan: sizes recorded at the S22 gate). The
    incident file is the BOM-rung positive control ONLY and does not
    count toward the heuristic TP rate.
    """
    assert len(CP1252_SET) == 8
    for name, raw in CP1252_SET:
        det = ic.detect_encoding_and_language(raw)
        assert det.refused is False, name
        assert det.encoding == "cp1252", name  # heuristic must NOT fire
    utf16_members = list(UTF16_SET)
    incident_text = INCIDENT.read_bytes().decode("utf-16")
    utf16_members.append(("incident-le", incident_text, "utf-16-le"))
    utf16_members.append(("incident-be", incident_text, "utf-16-be"))
    assert len(utf16_members) == 8
    for name, text, enc in utf16_members:
        det = ic.detect_encoding_and_language(text.encode(enc))
        assert det.refused is False, name
        assert det.encoding == enc, name
        assert det.text == text, name
    # Positive control: the incident file's bytes exercise the BOM rung.
    det = ic.detect_encoding_and_language(INCIDENT.read_bytes())
    assert det.encoding == "utf-16"
    assert det.bom is True
    assert det.refused is False
    assert len(det.text) == 65617
    assert det.text == incident_text


# -------------------------------------------------------------- benchmark

def _corpus() -> list[tuple[str, bytes, str | None]]:
    """100 files across 9 categories -> (name, bytes, expected encoding).

    Expected encoding None means refused. Category cycle: utf-8,
    utf-8-BOM, cp1252, utf-16+BOM, utf-16LE BOM-less, utf-16BE BOM-less,
    binary, NUL-bearing, empty.
    """
    members: list[tuple[str, bytes, str | None]] = []
    utf8_doc = ("hello world\n" * 20).encode("utf-8")
    cp_doc = ("café résumé\n" * 20).encode("cp1252")
    shapes: list[tuple[bytes, str | None]] = [
        (utf8_doc, "utf-8"),
        (b"\xef\xbb\xbf" + utf8_doc, "utf-8"),
        (cp_doc, "cp1252"),
        (("hello world\n" * 20).encode("utf-16"), "utf-16"),
        (("hello world\n" * 20).encode("utf-16-le"), "utf-16-le"),
        (("hello world\n" * 20).encode("utf-16-be"), "utf-16-be"),
        (bytes(range(256)) * 2, None),
        (b"hello\x00world\x00" * 4, None),
        (b"", "utf-8"),
    ]
    for i in range(100):
        raw, enc = shapes[i % len(shapes)]
        members.append((f"corpus-{i:03d}", raw, enc))
    return members


def test_benchmark_decode_corpus(watcher: Any):
    corpus = _corpus()
    assert len(corpus) == 100
    accepted = refused = 0
    for name, raw, expected in corpus:
        det = ic.detect_encoding_and_language(raw)
        if expected is None:
            assert det.refused is True, name
            _refused(det)
            refused += 1
        else:
            assert det.refused is False, name
            assert det.encoding == expected, name
            accepted += 1
    assert (accepted, refused) == (78, 22)
    # CRLF case: the decoder preserves CRLF; the shim normalizes it.
    crlf = b"line1\r\nline2\rline3\n"
    assert ic.detect_encoding_and_language(crlf).text == "line1\r\nline2\rline3\n"
    assert watcher._decode_text_bytes(crlf) == "line1\nline2\nline3\n"
    # Incident bytes through the decoder: BOM rung.
    det = ic.detect_encoding_and_language(INCIDENT.read_bytes())
    assert det.encoding == "utf-16" and det.bom is True and det.refused is False
    # Timing: 20 passes amortize noise; bound is 2x the pre-land baseline.
    raws = [raw for _, raw, _ in corpus]
    t0 = time.perf_counter()
    for _ in range(20):
        for raw in raws:
            ic.detect_encoding_and_language(raw)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    per_file_ms = elapsed_ms / (20 * len(raws))
    assert per_file_ms <= 2 * BASELINE_PER_FILE_MS, (
        f"decode slowed: {per_file_ms:.4f} ms/file vs baseline {BASELINE_PER_FILE_MS} ms/file")


# -------------------------------------------------------------- real ingest

def test_real_ingest_corpus_no_nul_turns(watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    prose = (
        "Alpha main track note. The garden report describes roses, rain, "
        "and the morning watering schedule for the east beds.\n"
    )
    cases: list[tuple[str, bytes, int]] = [
        ("utf16le.md", prose.encode("utf-16-le"), 1),
        ("utf16be.md", prose.encode("utf-16-be"), 1),
        ("cp1252.md", "café report: roses, rain, and the morning schedule.\n".encode("cp1252"), 1),
        ("nul.md", b"hello\x00world\x00" * 4, 0),
        ("undecodable.md", b"\x81\x8d\x8f\x90 binary blob \x81", 0),
    ]
    for name, raw, expected_n in cases:
        src = str(tmp_path / name)
        n = watcher.ingest_file(conn, src, "Z5", "code", "root", content=raw)
        conn.commit()
        assert int(n) == expected_n, name
    rows = conn.execute("SELECT user_prompt FROM raw_turns").fetchall()
    assert len(rows) == 3
    texts = [r[0] for r in rows]
    assert texts.count(prose) == 2
    assert "café report: roses, rain, and the morning schedule.\n" in texts
    # DB-wide NUL scan in BLOB form: zero NUL turns created.
    nul_rows = conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE instr(CAST(user_prompt AS BLOB), x'00') > 0"
    ).fetchone()[0]
    assert nul_rows == 0
    # Disk path: _read_file inherits the shim too.
    le_file = tmp_path / "disk-le.md"
    le_file.write_bytes(prose.encode("utf-16-le"))
    assert watcher._read_file(str(le_file)) == prose
    bad_file = tmp_path / "disk-bad.md"
    bad_file.write_bytes(b"hello\x00world\x00" * 4)
    notes: list = []
    assert watcher._read_file(str(bad_file), on_skip=notes.append) is None
    assert notes == ["undecodable"]
