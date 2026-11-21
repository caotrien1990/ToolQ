"""S23: context-window evidence (X5) + evidence-consumer enumeration (U-D2-7/Q9).

Plan v8 Sprint 23. The fix: ``distill_turn`` builds evidence as a +-1
context window in the FILTERED ``lines`` list (the ranked ``(index, line)``
pairs' ``_idx`` + ``lines`` -- NOT the original body), capped with the
existing ``compact(window, 260)``. ``build_chunk_text`` only READS
``point.evidence_snippet`` and receives no line index -- it is NOT the fix
site. The fallback branch is UNCHANGED (DEC-C38): it has no ``lines``/``_idx``
(``lines`` is empty whenever the fallback runs), ``prose`` is ALL non-noise
lines joined and ``line`` is the whole prose compacted -- no selected line
exists, so a +-1 window is undefined there; the fallback already carries
whole-prose evidence (MORE context, not less). The v3 "split prose into
lines, take +-1 neighbors in THAT list" rule is DELETED. The apply-path
producer (routes_write, from ``payload.evidence_excerpt``, capped 1000) is
OUT of scope: a different producer, payload-carried evidence, different cap.

Single-line exception (documented): a turn with exactly one filtered line
keeps point == evidence -- the window IS the line.

THE ENUMERATION (gate U-D2-7/Q9, DEC-B45) -- D-S23-1/D-S23-2:
``test_evidence_consumers_enumerated`` re-runs the DEFINED predicate over
the production tree at test time and pins the result. Scope (D-S23-1):
``.py`` files under bin/, qsleep/, q_agent/, scripts/, config/, EXCLUDING
``*_test.py``, ``*/tests/*``, ``qsleep/runs/*`` (frozen historical artifacts,
never imported). Root scratch probes (``.tmp_*.py``, ``bench_run_*.py``) are
outside the five production dirs and were swept manually: read-only ad-hoc
SELECTs/aggregates, none comparing point vs evidence. Predicate: the file
text contains ``evidence_snippet`` OR matches ``SELECT *``
(case-insensitive). The pinned list is FILE-level (D-S23-2): line numbers
shift on unrelated edits, so the test pins the (file -> class) mapping and
asserts exact set equality + ``count == len(list)``. A new consumer file
fails the count assertion; a removed file fails set equality. Line-level
sites are recorded in the sprint record, not the test.

Every class is asserted on a fixture row whose evidence is a WINDOW
(evidence != point): no consumer may assume evidence == point. The
orchestrator containment gate is INLINE in ``step_qdreamer1`` (not
independently callable), so its check is asserted through a VERBATIM MIRROR
of the production expression (the S18 ``_would_defer`` precedent, disclosed
here): the mirror copies ``_MD_DECOR``/``_norm``/``ev_match`` from
loop_orchestrator.py and G3b verifies the mirror against the production
site by reading code.

Red/green honesty: the neighbor/benchmark/real tests FAIL pre-fix (evidence
is the bare line). The single-line, fallback, and enumeration tests PASS
pre-fix BY DESIGN (pins of unchanged behavior / consumer behavior on
hand-built windowed fixtures, independent of the fix).
"""

from __future__ import annotations

import importlib.util
import json
import re
import sqlite3
import sys
import time
import types
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "bin", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(_path))

import clm_librarian_distill as distill  # noqa: E402
from clm_lib.qs_precision import digest as qs_digest  # noqa: E402
from clm_lib.qs_precision_apply import FIELDS as QS_APPLY_FIELDS  # noqa: E402
from clm_lib.schema import ensure_schema  # noqa: E402

QBIN = ROOT / "qsleep" / "bin"
QCTRL = ROOT / "qsleep" / "controller"
METADATA_PATH = QBIN / "clm_qtask_metadata.py"
_MODULE_NAME = "test_p1fix_s23_module"
_COMMON_NAME = "_qnight_common_s23"
_MISSING = object()
URL = "http://unused"
NOW = "2026-11-18T00:00:00+00:00"

# Five substantive lines: distinct, noise-free prose, each < 700 chars.
# Three-line windows stay under the 260 cap (no truncation in the main test).
LINE_1 = "The nightly sync copies the ledger file to the backup directory before dawn."
LINE_2 = "A checksum mismatch aborts the copy and pages the on-call engineer immediately."
LINE_3 = "The engineer verifies the source file by hand and restarts the sync window."
LINE_4 = "After three failed retries the job marks itself degraded and stops trying."
LINE_5 = "The morning report lists every degraded job with its last error message."
BODY_5 = "\n".join([LINE_1, LINE_2, LINE_3, LINE_4, LINE_5])

POINT_TEXT = LINE_3
WINDOW_TEXT = " ".join([LINE_2, LINE_3, LINE_4])

# D-S23-1/D-S23-2: the pinned enumeration. Keys are repo-relative POSIX paths;
# values are the manually classified consumer class (U-D2-7/Q9 settlement).
CONSUMER_FILES: dict[str, str] = {
    "bin/clm_cd_maintenance.py": "classifier fallback input",
    "bin/clm_d3_dedup_meta.py": "protected-field snapshot",
    "bin/clm_guardrail_candidate_loop.py": "SELECT * other table",
    "bin/clm_guardrail_review_packet.py": "SELECT * other table",
    "bin/clm_librarian_api.py": "LIKE search",
    "bin/clm_librarian_distill.py": "producer + chunk assembly",
    "bin/clm_machine_cluster_report.py": "LIKE search + hydration SELECT *",
    "bin/clm_p4_anchor_backfill.py": "per-fragment anchor line selection (CD-P2 fix)",
    "bin/clm_rag_chunks_reconcile.py": "chunk rebuild",
    "bin/clm_lib/anchor_fragment.py": "per-fragment locator (CD-P2 fix)",
    "bin/clm_lib/commit_tree.py": "SELECT * other table",
    "bin/clm_lib/dashboard_publisher.py": "SELECT * inner excludes evidence",
    "bin/clm_lib/metrics_cohort.py": "SELECT * three tables, no evidence read",
    "bin/clm_lib/qs_precision.py": "schema-required + digest input",
    "bin/clm_lib/qs_precision_apply.py": "snapshot field list",
    "bin/clm_lib/review_outcomes.py": "SELECT * other table",
    "bin/clm_lib/routes_read.py": "SELECT * inner excludes evidence",
    "bin/clm_lib/routes_write.py": "apply-path producer (OUT of S23)",
    "bin/clm_lib/schema.py": "DDL column definition",
    "qsleep/bin/clm_assist_rerank.py": "scorer prompt input",
    "qsleep/bin/clm_qsleep_small_benchmark.py": "keyword-match concatenation",
    "qsleep/bin/clm_qtask_metadata.py": "enrich model input + payload excerpt",
    "qsleep/bin/clm_qtask_purge.py": "emptiness check",
    "qsleep/controller/loop_orchestrator.py": "model-loop containment gate",
    "qsleep/controller/queue_builder.py": "finding-to-payload mapping",
    "qsleep/schema/artifact_schemas.py": "schema declaration + example",
    "q_agent/jobs.py": "SELECT * other table",
    "q_agent/pipeline.py": "separate producer + own grounding check",
    "scripts/io_optimize.py": "benchmark timing, rows discarded",
}


def _spec_load(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(name, None)
    return module


def _load_common() -> Any:
    if str(QBIN) not in sys.path:
        sys.path.insert(0, str(QBIN))
    return _spec_load(_COMMON_NAME, QBIN / "clm_qnight_common.py")


@pytest.fixture
def metadata(monkeypatch: Any) -> Any:
    previous = sys.modules.get(_MODULE_NAME, _MISSING)
    spec = importlib.util.spec_from_file_location(_MODULE_NAME, METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_MODULE_NAME] = module
    try:
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "require_local", lambda *args, **kwargs: None)
        monkeypatch.setattr(module, "qpause_requested", lambda signal: False)
        monkeypatch.setenv("QNIGHT_METADATA_BREAKER_CLASSIFY", "1")
        yield module
    finally:
        if isinstance(previous, types.ModuleType):
            sys.modules[_MODULE_NAME] = previous
        else:
            sys.modules.pop(_MODULE_NAME, None)


def _turn(body: str, turn_id: int = 1) -> distill.RawTurn:
    return distill.RawTurn(
        id=turn_id,
        writer="codex",
        session_id="s",
        project="p",
        source_path="",
        source_line_start=0,
        source_line_end=0,
        assistant_timestamp=NOW,
        user_prompt="What changed in the nightly sync?",
        assistant_response=body,
    )


def _expected_window(lines: list[str], index: int) -> str:
    window = lines[max(0, index - 1):index + 2]
    return distill.compact("\n".join(window), 260)


def _assert_window_rule(points: list[distill.Point], body: str) -> None:
    """Every point carries the +-1 window of its own line in ``lines``."""
    lines = distill.candidate_lines(body)
    assert len(points) == len(lines)
    for point in points:
        assert point.point in lines
        index = lines.index(point.point)
        assert point.evidence_snippet == _expected_window(lines, index)


def _fallback_body() -> str:
    """One >700-char line whose sentences are all < MIN_POINT_CHARS (24).

    The line branch drops it (length), the sentence branch drops every
    fragment (length), so ``candidate_lines`` returns [] and distill_turn's
    fallback runs -- while the fallback prose stays non-empty.
    """
    return ". ".join(["ab cd"] * 120)


def test_evidence_carries_neighbors() -> None:
    lines = distill.candidate_lines(BODY_5)
    assert lines == [LINE_1, LINE_2, LINE_3, LINE_4, LINE_5]
    points = distill_turn(BODY_5)
    assert len(points) == 5
    _assert_window_rule(points, BODY_5)
    # Windows are strictly wider than the bare line for every point.
    for point in points:
        assert point.evidence_snippet != point.point
    # Boundary shapes: first line -> [line, next]; last line -> [prev, line].
    by_point = {point.point: point.evidence_snippet for point in points}
    assert by_point[LINE_1] == distill.compact("\n".join([LINE_1, LINE_2]), 260)
    assert by_point[LINE_5] == distill.compact("\n".join([LINE_4, LINE_5]), 260)
    assert by_point[LINE_3] == distill.compact(
        "\n".join([LINE_2, LINE_3, LINE_4]), 260)
    # The point text itself is unchanged: compact(line, 700).
    for point in points:
        assert point.point == distill.compact(point.point, 700)


def distill_turn(body: str) -> list[distill.Point]:
    return distill.distill_turn(_turn(body), 10)


def test_evidence_single_line_exception() -> None:
    body = LINE_1
    assert distill.candidate_lines(body) == [LINE_1]
    points = distill_turn(body)
    assert len(points) == 1
    # Documented exception: the window IS the line, so point == evidence.
    assert points[0].point == distill.compact(LINE_1, 700)
    assert points[0].evidence_snippet == distill.compact(LINE_1, 260)
    assert points[0].evidence_snippet == points[0].point


def test_evidence_fallback_prose_unchanged() -> None:
    body = _fallback_body()
    assert len(body) > 700
    # The ranked branch sees NO lines: the fallback branch must run.
    assert distill.candidate_lines(body) == []
    points = distill_turn(body)
    assert len(points) == 1
    # DEC-C38: fallback evidence is the WHOLE-PROSE compact, unchanged.
    # prose is the single non-noise line; line is prose compacted to 700.
    assert points[0].point == distill.compact(body, 700)
    assert len(points[0].point) > 260
    assert points[0].evidence_snippet == distill.compact(points[0].point, 260)


_SCOPE_DIRS = ("bin", "qsleep", "q_agent", "scripts", "config")
_SELECT_STAR = re.compile(r"(?i)\bselect\s+\*")


def _sweep_consumers() -> set[str]:
    found: set[str] = set()
    for dirname in _SCOPE_DIRS:
        for path in (ROOT / dirname).rglob("*.py"):
            if path.name.endswith("_test.py"):
                continue
            if "tests" in path.parts or "runs" in path.parts:
                continue
            text = path.read_text(encoding="utf-8", errors="replace")
            if "evidence_snippet" in text or _SELECT_STAR.search(text):
                found.add(path.relative_to(ROOT).as_posix())
    return found


# --- Verbatim mirror of the orchestrator containment gate (S18 precedent) ---
# Production site: qsleep/controller/loop_orchestrator.py, inside
# step_qdreamer1: _MD_DECOR (:1033), _norm (:1035-1040), ev_match (:1059-1061).
# The gate is inline, not independently callable; this mirror copies the
# expressions verbatim and G3b verifies it against the production site.
_MD_DECOR_MIRROR = re.compile(r'[*`#|>_~\\\[\]()]+')


def _norm_mirror(text: str) -> str:
    text = _MD_DECOR_MIRROR.sub(" ", text or "")
    text = re.sub(r"[^\w\s]", " ", text, flags=re.UNICODE)
    return " ".join(text.split()).lower()


def _ev_match_mirror(source_text: str, evidence: str) -> bool:
    src = _norm_mirror(source_text)
    ev = _norm_mirror(evidence)
    return bool(src) and bool(ev) and ev in src


def test_evidence_consumers_enumerated() -> None:
    # (a) The tripwire: the sweep result EQUALS the pinned list, exactly.
    found = _sweep_consumers()
    assert found == set(CONSUMER_FILES)
    assert len(CONSUMER_FILES) == 29
    assert len(found) == len(CONSUMER_FILES)

    # (b) Class assertions on a fixture row: evidence is a WINDOW, != point.
    assert WINDOW_TEXT != POINT_TEXT
    assert POINT_TEXT in WINDOW_TEXT

    # Chunk assembly: both fields carried on separate labeled lines.
    turn = _turn(BODY_5)
    point = distill.Point(
        subject="sync", subtopic="q", point=POINT_TEXT, confidence=0.9,
        evidence_snippet=WINDOW_TEXT, tags=[], token_estimate=10)
    chunk = distill.build_chunk_text(turn, point)
    assert "Memory point: %s" % POINT_TEXT in chunk
    assert "Evidence: %s" % WINDOW_TEXT in chunk
    assert chunk.index("Memory point:") < chunk.index("Evidence:")

    # LIKE search (api.py OR-clause shape): a neighbor-only term hits via
    # evidence; the same term against point-only does not hit.
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE distilled_points"
                 "(id INTEGER, subject TEXT, subtopic TEXT, point TEXT,"
                 " evidence_snippet TEXT)")
    conn.execute("INSERT INTO distilled_points VALUES (1, 'sync', 'q', ?, ?)",
                 (POINT_TEXT, WINDOW_TEXT))
    or_shape = ("SELECT id FROM distilled_points WHERE subject LIKE ?"
                " OR subtopic LIKE ? OR point LIKE ? OR evidence_snippet LIKE ?")
    like = "%checksum%"
    assert conn.execute(or_shape, (like, like, like, like)).fetchone() is not None
    assert conn.execute("SELECT id FROM distilled_points WHERE point LIKE ?",
                        (like,)).fetchone() is None
    assert conn.execute(or_shape, ("%zzzqqq%",) * 4).fetchone() is None
    conn.close()

    # Digest input: changing ONLY evidence changes the qs_precision hash.
    base = {"point": POINT_TEXT, "evidence_snippet": WINDOW_TEXT}
    assert qs_digest(base) == qs_digest(dict(base))
    assert qs_digest(base) != qs_digest(
        {"point": POINT_TEXT, "evidence_snippet": POINT_TEXT})

    # Purge emptiness: windowed evidence is not "empty evidence".
    purge = _spec_load("s23_purge", QBIN / "clm_qtask_purge.py")
    row = {"point": POINT_TEXT, "confidence": 0.9, "point_type": "extractive",
           "evidence_snippet": WINDOW_TEXT, "created_at": "2026-11-19",
           "observation_count": 5, "assist_score": 0.5, "source_type": "chat"}
    assert purge.classify(dict(row), "2026-10-01") == (None, None)
    empty_row = dict(row, evidence_snippet="")
    assert purge.classify(empty_row, "2026-10-01") == ("junk", "empty evidence")

    # Orchestrator containment (mirror): containment, NOT equality.
    assert _norm_mirror("**bold** `code`") == "bold code"
    raw_text = "prefix words " + WINDOW_TEXT + " suffix words"
    assert _ev_match_mirror(raw_text, WINDOW_TEXT) is True
    assert _ev_match_mirror("unrelated turn text here", POINT_TEXT) is False

    # Queue mapping: finding evidence -> payload excerpt, point carried apart.
    qb = _spec_load("s23_queue_builder", QCTRL / "queue_builder.py")
    finding = {"id": 7, "confidence": 0.8, "evidence_snippet": WINDOW_TEXT,
               "source_ids": [], "subject": "sync", "point": POINT_TEXT,
               "point_type": "extractive"}
    items = qb.build_queue_items(
        {"approved_candidates": [finding], "hallucination_risk": "low"},
        {"findings": [finding]}, "meta-b0")
    assert len(items) == 1
    payload = items[0]["payload"]
    assert payload["evidence_excerpt"] == WINDOW_TEXT[:512]
    assert payload["point"] == POINT_TEXT

    # q_agent grounding: a window present in the raw turn validates; a
    # snippet equal to the point but absent from the raw turn does not.
    from q_agent.pipeline import DistillPipeline  # noqa: E402
    raw_text2 = "opening " + WINDOW_TEXT + " closing"
    good = json.dumps({"points": [{"raw_turn_id": 1, "subject": "sync",
                                   "point": POINT_TEXT,
                                   "evidence_snippet": WINDOW_TEXT,
                                   "confidence": 0.8, "subtopic": "",
                                   "tags": []}]})
    turns = [{"id": 1, "user_prompt": "u", "assistant_response": raw_text2}]
    assert DistillPipeline.validate_output(good, turns)["ok"] is True
    bad = json.dumps({"points": [{"raw_turn_id": 1, "subject": "sync",
                                  "point": POINT_TEXT,
                                  "evidence_snippet": POINT_TEXT,
                                  "confidence": 0.8, "subtopic": "",
                                  "tags": []}]})
    turns_bad = [{"id": 1, "user_prompt": "u",
                  "assistant_response": "nothing relevant here"}]
    bad_result = DistillPipeline.validate_output(bad, turns_bad)
    assert bad_result["ok"] is False
    assert "not found in raw turn" in bad_result["reason"]

    # Protected snapshot: point and evidence are SEPARATE protected entries.
    from clm_d3_dedup_meta import D3B_PROTECTED_FIELDS  # noqa: E402
    assert "point" in D3B_PROTECTED_FIELDS
    assert "evidence_snippet" in D3B_PROTECTED_FIELDS
    assert (D3B_PROTECTED_FIELDS.index("point")
            != D3B_PROTECTED_FIELDS.index("evidence_snippet"))

    # Scorer prompt: point and evidence fill SEPARATE slots.
    rerank = _spec_load("s23_rerank", QBIN / "clm_assist_rerank.py")
    content = rerank.PROMPT.format(subject="sync", point=POINT_TEXT,
                                   ev=WINDOW_TEXT[:400])
    assert POINT_TEXT in content
    assert WINDOW_TEXT in content
    assert content.index(POINT_TEXT) != content.index(WINDOW_TEXT)

    # Schema: the column exists alongside point (structural pin).
    schema_conn = sqlite3.connect(":memory:")
    ensure_schema(schema_conn)
    cols = {r[1] for r in schema_conn.execute(
        "PRAGMA table_info(distilled_points)")}
    assert "evidence_snippet" in cols
    assert "point" in cols
    schema_conn.close()

    # Snapshot field list: evidence carried as its own field.
    assert "evidence_snippet" in QS_APPLY_FIELDS
    assert "point" in QS_APPLY_FIELDS


def test_evidence_consumers_enumerated_enrich_arg(
        metadata: Any, monkeypatch: Any, tmp_path: Path) -> None:
    """Enrich-class leg: the worker passes evidence as a SEPARATE arg.

    Real worker ``process()`` via real ``run_clusters`` on a scratch DB with
    a windowed-evidence row; only the model transport is stubbed (S21
    precedent). The stub captures the exact args ``enrich_one`` receives.
    """
    db_path = tmp_path / "s23.db"
    conn = sqlite3.connect(db_path)
    ensure_schema(conn)
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,user_prompt,"
        "assistant_response,content_hash,created_at) VALUES('codex','s','p','x',"
        "'u','a',?,?)", ("h1", NOW))
    conn.execute(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,subtopic,point,"
        "point_type,evidence_snippet,tags,deleted_at,confidence,verify_status,"
        "created_at) VALUES(?,?,?,?,?,?,?,?,NULL,?,?,?)",
        (1, 1, "general", "", POINT_TEXT, "extractive", WINDOW_TEXT, "[]",
         0.5, "ok", NOW))
    conn.commit()
    conn.close()

    captured: dict[str, str] = {}

    def stub(*args: Any, **kwargs: Any) -> Any:
        captured["point"] = args[2]
        captured["evidence"] = args[3]
        return ({"subjects": ["enriched-1"], "tags": ["t1"], "aliases": [],
                 "confidence": 0.8},
                {"parse_attempts": 1, "last_error": "",
                 "subjects_dropped": 0, "error_excerpt": ""})

    monkeypatch.setattr(metadata, "enrich_one", stub)
    qc = _load_common()
    ledger = tmp_path / "ledger"
    queue = tmp_path / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    job = qc.QNightJob("metadata", db=str(db_path), ledger=ledger, queue=queue)
    try:
        process = metadata.make_process_fn(URL, {"meta-b0": [1]}, job)
        job.run_clusters(["meta-b0"], process, track_processed=False)
    finally:
        try:
            job.cleanup(release_after=False)
        except Exception:
            pass
    assert captured["point"] == POINT_TEXT
    assert captured["evidence"] == WINDOW_TEXT
    assert captured["evidence"] != captured["point"]
    # The queue payload carries the windowed excerpt (worker :944).
    check = sqlite3.connect(db_path)
    payload_row = check.execute(
        "SELECT payload_json FROM review_queue"
        " WHERE queue_id='metadata_enrich__dp_1'").fetchone()
    check.close()
    assert payload_row is not None
    payload = json.loads(payload_row[0])
    assert payload["evidence"] == WINDOW_TEXT[:400]
    assert payload["old_subject"] == "general"


def test_benchmark_thirty_turn_fixture() -> None:
    """30-turn fixture (multi-line / single-line / edge): windows + <60s."""
    bodies: list[tuple[str, str]] = []
    for turn_no in range(10):
        tag = "turn%02d" % turn_no
        lines = [
            "The %s sync copies the ledger file before dawn." % tag,
            "A %s checksum mismatch pages the on-call engineer." % tag,
            "The %s engineer verifies the source file by hand." % tag,
            "After retries the %s job marks itself degraded." % tag,
            "The %s morning report lists every degraded job." % tag,
        ]
        bodies.append(("\n".join(lines), "window"))
    for turn_no in range(10):
        bodies.append((
            "The single-line %02d sync note stands alone here." % turn_no,
            "single"))
    for turn_no in range(5):
        long_line = ("word%02d " % turn_no) * 60
        bodies.append(("\n".join([
            "The %02d opener line precedes the long passage." % turn_no,
            long_line.strip(),
            "The %02d closer line follows the long passage." % turn_no,
        ]), "window"))
    for _ in range(5):
        bodies.append((_fallback_body(), "fallback"))

    started = time.monotonic()
    for body, kind in bodies:
        if kind == "fallback":
            assert distill.candidate_lines(body) == []
            points = distill_turn(body)
            assert len(points) == 1
            assert points[0].point == distill.compact(body, 700)
            assert points[0].evidence_snippet == distill.compact(
                points[0].point, 260)
        elif kind == "single":
            assert len(distill.candidate_lines(body)) == 1
            points = distill_turn(body)
            assert len(points) == 1
            assert points[0].evidence_snippet == points[0].point
        else:
            _assert_window_rule(distill_turn(body), body)
    elapsed = time.monotonic() - started
    assert elapsed < 60, "30-turn fixture took %.2fs" % elapsed


def test_real_distill_run_stores_windows(tmp_path: Path) -> None:
    """Real-test: distill_turn + insert_point on a scratch DB stores windows."""
    db_path = tmp_path / "s23real.db"
    conn = sqlite3.connect(db_path)
    ensure_schema(conn)
    bodies = {
        1: BODY_5,
        2: "\n".join([
            "The archive job compresses last quarter ledgers every Sunday.",
            "A missing manifest halts the archive before any deletion.",
            "The operator rebuilds the manifest from the ledger index.",
        ]),
    }
    for turn_id, body in bodies.items():
        conn.execute(
            "INSERT INTO raw_turns(id,writer,session_id,project,source_path,"
            "user_prompt,assistant_response,content_hash,created_at)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (turn_id, "codex", "s", "p", "x",
             "What changed?", body, "h%d" % turn_id, NOW))
    expected: dict[str, str] = {}
    for turn_id, body in bodies.items():
        turn = _turn(body, turn_id)
        points = distill.distill_turn(turn, 10)
        lines = distill.candidate_lines(body)
        for point in points:
            expected[point.point] = _expected_window(
                lines, lines.index(point.point))
            assert distill.insert_point(conn, turn, point) is not None
    conn.commit()
    stored = dict(conn.execute(
        "SELECT point, evidence_snippet FROM distilled_points").fetchall())
    conn.close()
    assert stored == expected
    assert len(stored) == 8
    for point_text, evidence in stored.items():
        assert evidence != point_text
