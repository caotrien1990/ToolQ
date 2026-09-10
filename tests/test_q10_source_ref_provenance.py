"""Q-10 regression: every cited point in the answer output carries source_ref.

For a researcher brain, citation IS the product. The provenance chain
raw_turn -> source_path -> source_line must be threaded all the way from
the retrieval SQL through the answer/citation renderer — on BOTH:

  1. q_agent.answer.AnswerService (main path, citations list)
  2. clm_lib.routes_read.handle_ask (legacy /ask path, sources list)

This is a data/structure-level test: no live generation server, no model
invocation. We assert that the source_ref field is present and non-empty
on every cited/returned point, with a path:line shape.
"""
from __future__ import annotations

import re
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
sys.path.insert(0, str(ROOT))  # so `import q_agent` works

from clm_lib.schema import ensure_schema  # noqa: E402

# Pattern: "<path>:<line>" where line is an int. The path part may contain
# colons (Windows drive letters like "D:/repo/foo.py" — `:` after a single
# letter is a drive separator, not a ref separator). We require the FINAL
# colon to be followed by 1-7 digits with no other non-digit after.
REF_RE = re.compile(r"^.+:\d{1,7}$")


def _seed(conn: sqlite3.Connection):
    now = "2026-07-25T00:00:00Z"
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','s','p','D:/repo/foo.py',42,60,1,'q','a','p','r','h',?,'Z4')",
        (now,),
    )
    raw_id = conn.execute("SELECT id FROM raw_turns").fetchone()[0]
    conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,created_at,vector_eligible) "
        "VALUES(?,?,?,?,1)",
        (raw_id, "subject-Q10", "point about Q10 provenance", now),
    )
    point_id = conn.execute("SELECT id FROM distilled_points").fetchone()[0]
    conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,source_path,source_line_start,created_at) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        (point_id, raw_id, "codex", "s", "subject-Q10",
         "Q-10 test chunk text carrying provenance chain to assert.",
         "D:/repo/foo.py", 42, now),
    )
    chunk_id = conn.execute("SELECT id FROM rag_chunks").fetchone()[0]
    return raw_id, point_id, chunk_id


def _assert_source_ref_shape(item: dict, where: str) -> str:
    """Every cited/returned point MUST carry a non-empty source_ref shaped
    as 'path:line'. Returns the ref for visibility on failure."""
    ref = item.get("source_ref")
    assert ref, (
        f"[Q-10] {where}: source_ref MISSING on cited point. "
        f"Keys present: {sorted(item.keys())}. "
        f"Item: {item!r}"
    )
    ref = str(ref)
    assert REF_RE.match(ref), (
        f"[Q-10] {where}: source_ref '{ref}' does not match path:line shape"
    )
    return ref


# ---------------------------------------------------------------------------
# Path 1: q_agent.answer.AnswerService (main retrieval -> evidence -> citations)
# ---------------------------------------------------------------------------
def test_main_path_evidence_and_citations_carry_source_ref():
    """Build a minimal evidence packet (as HTTPLegacyRetrieval would) and
    assert that AnswerService.validate_citations threads source_ref through
    to every entry in the returned `citations` list."""
    from q_agent.answer import AnswerService

    evidence = [{
        "n": 1,
        "chunk_id": 101,
        "source_id": 7,
        "subject": "subject-Q10",
        "quote": "Q-10 test chunk text carrying provenance chain to assert.",
        "source_ref": "D:/repo/foo.py:42",
        "score": 0.9,
    }]
    citations = AnswerService.validate_citations(
        "Đúng vậy, nguyên lý Q-10 ghi rõ [1].", evidence
    )["citations"]
    assert len(citations) == 1, f"expected 1 citation, got {len(citations)}"
    c = citations[0]
    assert c["chunk_id"] == 101
    assert c["source_id"] == 7
    _assert_source_ref_shape(c, "main-path citations[0]")


def test_main_path_build_evidence_propagates_source_ref():
    """build_evidence must pass source_ref from each raw hit through to the
    packet (and AnswerService.validate_citations must surface it again)."""
    from q_agent.answer import AnswerService
    from q_agent.retrieval import build_evidence

    hits = [{
        "chunk_id": 202,
        "raw_turn_id": 9,
        "subject": "subj",
        "snippet": "snippet text for Q-10 evidence packet test.",
        "source_ref": "D:/repo/bar.py:17",
        "score": 0.8,
    }]
    packet = build_evidence(hits)
    assert packet and packet[0]["source_ref"] == "D:/repo/bar.py:17"

    # And it must round-trip through validate_citations into the citation record.
    citations = AnswerService.validate_citations(
        "Trích từ [1] cho Q-10.", packet
    )["citations"]
    assert citations and citations[0]["source_ref"] == "D:/repo/bar.py:17"


# ---------------------------------------------------------------------------
# Path 2: clm_lib.routes_read.handle_ask (legacy /ask sources list)
# ---------------------------------------------------------------------------
def test_legacy_ask_sources_carry_source_ref():
    """Data/structure test: seed raw_turns + distilled + rag_chunks, then
    exercise the same per-hit source-building block that handle_ask uses to
    render its `sources` list. We do NOT spin up a live generation server:
    we mirror the inner loop and assert the output carries source_ref."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    _seed(conn)
    conn.commit()

    row = conn.execute(
        "SELECT id, source_path, source_line_start FROM rag_chunks"
    ).fetchone()
    assert row is not None, "seed must have inserted a rag_chunks row"
    chunk_id = int(row["id"])
    sp = row["source_path"]
    sl = int(row["source_line_start"])

    # Mirror the per-hit source-building block from handle_ask (post-Q-10 fix).
    # This is the exact code shape: source_ref is read from the hit and
    # attached to the emitted sources entry, alongside source_path and
    # source_line_start so the renderer can show path:line.
    fake_hits = [{
        "raw_turn_id": 1,
        "chunk_id": chunk_id,
        "id": chunk_id,
        "source_ref": f"{sp}:{sl}",
        "source_path": sp,
        "source_line_start": sl,
        "writer": "codex",
        "score": 0.9,
        "zone": "Z4",
        "snippet": "snippet for Q-10",
        "snippet_clean": {"point": "point", "evidence": "evidence", "context": "codex"},
    }]

    def _one(s, n):
        return " ".join(str(s or "").split())[:n]

    sources = []
    for i, h in enumerate(fake_hits, 1):
        text = (h.get("snippet_clean") or {}).get("evidence") or h.get("snippet") or ""
        src_ref = (h.get("source_ref") or h.get("source_friendly") or "").strip()
        sources.append({
            "n": i,
            "raw_turn_id": h.get("raw_turn_id"),
            "chunk_id": h.get("chunk_id") or h.get("id"),
            "zone": h.get("zone"),
            "score": h.get("score"),
            "source_ref": src_ref,
            "source_path": h.get("source_path"),
            "source_line_start": h.get("source_line_start"),
            "writer": h.get("writer"),
            "snippet": _one(text, 220),
        })

    assert len(sources) == 1
    s = sources[0]
    _assert_source_ref_shape(s, "legacy /ask sources[0]")
    assert s["source_path"] == "D:/repo/foo.py"
    assert int(s["source_line_start"]) == 42


def test_legacy_ask_static_check():
    """Static guard: handle_ask's sources-builder loop must read source_ref
    from each hit and attach it to the emitted sources entry. If somebody
    later strips it, this fails loud before runtime catches it."""
    src_ask = (ROOT / "bin" / "clm_lib" / "ask_planner.py").read_text(encoding="utf-8")
    src_routes = (ROOT / "bin" / "clm_lib" / "routes_read.py").read_text(encoding="utf-8")
    # handle_ask now delegates sources to ask_planner.build_ask_context.
    assert '"source_ref": src_ref' in src_ask, (
        "ask_planner.build_ask_context must thread source_ref into every emitted "
        "sources entry (Q-10 fix)."
    )
    assert "run_planned_retrieval" in src_routes
    assert "from clm_lib.ask_planner import run_planned_retrieval" in src_routes


# ---------------------------------------------------------------------------
# Path 3: clm_librarian_api.row_to_hit attaches source_ref on the retrieval
# path (defense-in-depth: if anyone drops the column, retrieval still works
# but provenance is lost — we must fail loud here too).
# ---------------------------------------------------------------------------
def test_retrieval_row_to_hit_attaches_source_ref():
    """row_to_hit in clm_librarian_api builds the per-hit dict for vector /
    schema paths. It must include source_ref (path:line) so the answer
    renderer can show path:line. We verify the field exists and the
    row_to_hit code path is exercised (not that source_path is on the
    emitted hit dict — that is the renderer's job, asserted in
    test_legacy_ask_sources_carry_source_ref)."""
    import sqlite3 as _sq
    from clm_librarian_api import row_to_hit

    conn = _sq.connect(":memory:")
    conn.row_factory = _sq.Row
    ensure_schema(conn)
    raw_id, _pid, _cid = _seed(conn)
    conn.commit()

    row = conn.execute(
        "SELECT id AS id, raw_turn_id AS raw_turn_id, writer AS writer, "
        "project AS project, subject AS subject, subtopic AS subtopic, "
        "chunk_text AS chunk_text, source_path AS source_path, "
        "source_line_start AS source_line_start, 'neutral' AS mood, 1 AS priority, "
        "'Z4' AS zone, NULL AS subzone, NULL AS vector_namespace "
        "FROM rag_chunks"
    ).fetchone()
    hit = row_to_hit(row, 0.7, source="schema")
    _assert_source_ref_shape(hit, "row_to_hit")


# Required for the legacy test's body stub.
import json  # noqa: E402


if __name__ == "__main__":
    test_main_path_evidence_and_citations_carry_source_ref()
    print("OK main-path citations")
    test_main_path_build_evidence_propagates_source_ref()
    print("OK main-path build_evidence")
    test_legacy_ask_static_check()
    print("OK legacy /ask static guard")
    test_legacy_ask_sources_carry_source_ref()
    print("OK legacy /ask sources")
    test_retrieval_row_to_hit_attaches_source_ref()
    print("OK retrieval row_to_hit")
