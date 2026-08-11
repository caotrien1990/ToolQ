"""Capture the genuine P1a (commit b1a619a) _hybrid_retrieve baseline.

This script is run ONCE inside a `git worktree` checkout of b1a619a, but it
uses the CURRENT repo's `clm_lib/schema.py` for the in-memory DB seed so the
seeded rows match what the parity test seeds (the retrieval_class column is
additive; P1a's `_hybrid_retrieve` simply never reads it).

It writes tests/fixtures/p1a_hybrid_retrieve_parity.json, which the parity
test then loads and compares against the CURRENT `_hybrid_retrieve` output
under CODE_MEMORY_FILTER_ENABLED=0 (the production default).

Do not run this from the live working tree — run it inside the worktree.
"""
# pyright: reportFunctionMemberAccess=false, reportAttributeAccessIssue=false, reportGeneralTypeIssues=false
from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import sys
from pathlib import Path

# ---- args: <p1a_repo_root> <current_repo_root> <output_json_path> ----------
P1A_ROOT = Path(sys.argv[1]).resolve()
CUR_ROOT = Path(sys.argv[2]).resolve()
OUT_PATH = Path(sys.argv[3]).resolve()

# Make the P1a bin/ importable so we load P1a's routes_read.py.
P1A_BIN = P1A_ROOT / "bin"
CUR_BIN = CUR_ROOT / "bin"
for p in (str(P1A_BIN), str(CUR_BIN)):
    if p not in sys.path:
        sys.path.insert(0, p)


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _seed_conn():
    """Build the in-memory DB the same way the parity test does. Uses the
    CURRENT schema (which is a strict superset of P1a's); the additive
    retrieval_class column is ignored by P1a's code path."""
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    schema = _load("clm_lib.schema_p1a_capture", CUR_BIN / "clm_lib/schema.py")
    schema.ensure_schema(c)
    c.execute(
        "INSERT INTO raw_turns(writer, session_id, source_path, user_prompt, "
        "assistant_response, content_hash, created_at) VALUES "
        "('w','s','x.md','p','r','h1','2026-08-11T00:00:00Z')"
    )
    rt_id = c.execute("SELECT id FROM raw_turns").fetchone()[0]
    classes = ["conversation", "code", "documentation", "legacy"]
    chunk_ids: dict[str, int] = {}
    for i, cls in enumerate(classes, start=1):
        c.execute(
            "INSERT INTO distilled_points(raw_turn_id, subject, point, point_type, "
            "confidence, created_at, retrieval_class) VALUES (?,?,?,?,?,?,?)",
            (rt_id, f"s{i}", f"pt-{cls}", "extractive", 0.5,
             "2026-08-11T00:00:00Z", cls),
        )
        pid = c.execute("SELECT id FROM distilled_points WHERE point=?",
                        (f"pt-{cls}",)).fetchone()[0]
        c.execute(
            "INSERT INTO rag_chunks(point_id, raw_turn_id, writer, session_id, "
            "subject, chunk_text, created_at) VALUES (?,?,?,?,?,?,?)",
            (pid, rt_id, "w", "s", f"s{i}", f"chunk-{cls}",
             "2026-08-11T00:00:00Z"),
        )
        cid = c.execute("SELECT id FROM rag_chunks WHERE point_id=?",
                        (pid,)).fetchone()[0]
        chunk_ids[cls] = int(cid)
    c.commit()
    return c, chunk_ids


def _hit(cid: int) -> dict:
    """Match the shape used by the parity test (deterministic, one hit per
    seeded chunk)."""
    return {
        "id": cid,
        "raw_turn_id": cid,  # unique per chunk, avoids max_per_raw_turn=2 cap
        "score": 1.0,
        "source": "fts",
        "writer": "w",
        "project": "p",
        "subject": "s",
        "subtopic": "t",
        "snippet": f"doc-{cid}",
        "source_ref": "x:1",
        "mood": "neutral",
        "priority": 1,
    }


def _install_stubs(mod):
    """Stub every upstream channel exactly the same way the test does, so
    _hybrid_retrieve runs deterministically with no live embedding service."""
    os.environ["CLM_QUERY_EXPAND"] = "0"
    os.environ["CLM_SPARSE"] = "0"
    mod.schema_hint_fast_path = lambda *_: []
    mod.fts_query = lambda *_: list(_install_stubs._fts_hits)
    mod.vector_query = lambda *_: []
    mod._semantic_hits = lambda *_: ([], None)
    mod.filter_hits_by_zone = lambda _c, h, _z, _s: h
    mod._read_rerank_cache = lambda *_: ({}, "cache_miss")
    fake = type(sys)("clm_lib.rerank")
    fake.rerank = lambda *a, **k: None
    fake._last_error = None
    sys.modules["clm_lib.rerank"] = fake
    if "clm_lib" in sys.modules:
        sys.modules["clm_lib"].rerank = fake


def _run(p1a_routes, conn, query: str, hits: list[dict]):
    _install_stubs._fts_hits = hits
    _install_stubs(p1a_routes)
    trace: dict = {}
    out = p1a_routes._hybrid_retrieve(conn, query, 10, [], None, 30, trace)
    return out, trace


def main():
    # Load P1a's routes_read.py from the worktree.
    p1a = _load("clm_lib.routes_read_p1a_capture", P1A_BIN / "clm_lib/routes_read.py")

    conn, chunk_ids = _seed_conn()
    classes = ["conversation", "code", "documentation", "legacy"]
    hits = [_hit(chunk_ids[cls]) for cls in classes]

    # Drive the same queries the parity test will use. Each produces the full
    # ordered hit list P1a would have emitted. Multiple queries prove the
    # capture is not overfit to a single string.
    queries = [
        "hi anh",                          # ambiguous (mixed intent in new code)
        "fix this bug in my_function",     # code intent
        "đọc tài liệu readme",             # doc intent
        "what did we decide yesterday?",   # unmatched (mixed intent in new code)
    ]

    fixture = {
        "_metadata": {
            "captured_from_commit": "b1a619a",
            "captured_from_message": "fix(rag): unify FTS writer projection + repair mojibake",
            "capture_date": "2026-08-11",
            "note": (
                "P1a _hybrid_retrieve had no retrieval_class filter block. "
                "Each query's `hits` field is the FULL ordered output P1a "
                "emitted with the same seed + stubs + flags the parity test "
                "uses. The current implementation under CODE_MEMORY_FILTER_"
                "ENABLED=0 must equal this byte-for-byte."
            ),
        },
        "seed": {
            "classes": classes,
            "chunk_ids": chunk_ids,
        },
        "queries": {},
    }

    for q in queries:
        out, trace = _run(p1a, conn, q, hits)
        # Normalize to JSON-serializable primitive dicts.
        out_norm = []
        for h in out:
            d = dict(h)
            # Sort list-type fields deterministically (literal_phrase_matches
            # / identifier_matches are added by _finalize_hit_ranking).
            for k in ("literal_phrase_matches", "identifier_matches"):
                if k in d and isinstance(d[k], list):
                    d[k] = sorted(str(x) for x in d[k])
            out_norm.append(d)
        fixture["queries"][q] = {
            "hits": out_norm,
            "trace_keys": sorted(trace.keys()),
        }

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(fixture, indent=2, sort_keys=True), encoding="utf-8")
    print(f"WROTE {OUT_PATH}")
    for q, payload in fixture["queries"].items():
        ids = [int(h["id"]) for h in payload["hits"]]
        print(f"  q={q!r} -> {len(ids)} hits ids={ids}")


if __name__ == "__main__":
    main()
