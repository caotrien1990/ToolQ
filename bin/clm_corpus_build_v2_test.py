"""Unit tests for clm_corpus_build_v2 (WHY: protect semantic dedupe + nDCG metric).

Covers:
- nDCG binary formula: rank 1 relevant -> 1.0; rank 3 relevant -> 1/log2(4) ≈ 0.5;
  missing relevant -> 0.0; empty relevant set -> 0.0.
- Fixture DB build: small synthetic distilled/raw/rag triple allows the v2
  builder to insert new golden queries without touching production DB.
- Semantic dedupe: a candidate whose keyword phrase overlaps an existing
  query_text above threshold must be skipped.
"""

from __future__ import annotations

import math
import sqlite3
from pathlib import Path

import pytest

import clm_corpus_build_v2 as v2


# ---------------------------------------------------------------------------
# nDCG unit tests (formula contract)
# ---------------------------------------------------------------------------

def test_ndcg_rank_one_gives_one() -> None:
    # single relevant item at rank 1 -> perfect nDCG
    assert v2.ndcg_at_k([7, 1, 2], {7}, 10) == pytest.approx(1.0)


def test_ndcg_rank_three_discounts() -> None:
    # relevant at rank 3 -> DCG = 1/log2(4) = 0.5 ; IDCG = 1.0
    expected = (1.0 / math.log2(4)) / 1.0
    assert v2.ndcg_at_k([1, 2, 7], {7}, 10) == pytest.approx(expected)


def test_ndcg_rank_two_discounts() -> None:
    expected = (1.0 / math.log2(3)) / 1.0
    assert v2.ndcg_at_k([1, 7, 2], {7}, 10) == pytest.approx(expected)


def test_ndcg_missing_relevant_returns_zero() -> None:
    assert v2.ndcg_at_k([1, 2, 3], {99}, 10) == 0.0


def test_ndcg_empty_relevant_returns_zero() -> None:
    assert v2.ndcg_at_k([1, 2, 3], set(), 10) == 0.0


def test_ndcg_truncates_to_k() -> None:
    # relevant at rank 11 with k=10 -> 0 (7 is NOT in first 10 items)
    retrieved = [1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 7]
    assert v2.ndcg_at_k(retrieved, {7}, 10) == 0.0


def test_ndcg_k_greater_than_list_uses_full_list() -> None:
    # relevant at rank 2 within list of 3, k=10 -> 1/log2(3)
    expected = 1.0 / math.log2(3)
    assert v2.ndcg_at_k([1, 7, 2], {7}, 10) == pytest.approx(expected)


# ---------------------------------------------------------------------------
# Jaccard / dedupe helpers
# ---------------------------------------------------------------------------

def test_jaccard_basic() -> None:
    assert v2.jaccard({"a", "b"}, {"a", "b"}) == pytest.approx(1.0)
    assert v2.jaccard({"a", "b"}, {"c", "d"}) == pytest.approx(0.0)
    assert v2.jaccard(set(), {"a"}) == 0.0
    assert v2.jaccard({"a", "b"}, {"a", "b", "c", "d"}) == pytest.approx(2 / 4)


def test_is_semantic_dup_high_overlap() -> None:
    existing = [v2.query_keyword_set("Tôi muốn tìm hiểu về provider codo workaround")]
    new_phrase = ["provider", "codo", "workaround"]
    assert v2.is_semantic_dup(new_phrase, existing, threshold=0.5)


def test_is_semantic_dup_distinct_returns_false() -> None:
    existing = [v2.query_keyword_set("Tôi muốn tìm hiểu về provider codo workaround")]
    new_phrase = ["router", "gemma", "backup"]
    assert not v2.is_semantic_dup(new_phrase, existing, threshold=0.5)


# ---------------------------------------------------------------------------
# Fixture DB build (small synthetic)
# ---------------------------------------------------------------------------

# Each fixture row uses a DISTINCT keyword set so semantic dedupe does not
# collapse them into one. Each point is >150 chars to satisfy the SQL filter.
FIXTURE_POINTS: dict[int, tuple[str, str]] = {
    101: (
        "điểm phân tích dài vượt ngưỡng 150 ký tự để thỏa điều kiện length "
        "của pipeline build corpus v1 v2 nói về provider codo workaround "
        "openrouter drift artifact sandbox comc3 model route chi tiết.",
        "user prompt về provider codo workaround openrouter drift artifact "
        "sandbox comc3 model route với đủ dung lượng chữ cái.",
    ),
    102: (
        "điểm phân tích dài vượt ngưỡng 150 ký tự để thỏa điều kiện length "
        "của pipeline build corpus v1 v2 nói về router gemma backup restore "
        "snapshot redis kafka publish consumer worker chi tiết.",
        "user prompt về router gemma backup restore snapshot redis kafka "
        "publish consumer worker với đủ dung lượng chữ cái.",
    ),
    103: (
        "điểm phân tích dài vượt ngưỡng 150 ký tự để thỏa điều kiện length "
        "của pipeline build corpus v1 v2 nói về ingest ledger xroot denylist "
        "token capex transactions mutex semaphore chi tiết kỹ thuật.",
        "user prompt về ingest ledger xroot denylist token capex transactions "
        "mutex semaphore với đủ dung lượng chữ cái.",
    ),
}


def _create_fixture_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    # minimal schemas compatible with fetch_candidates SQL
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY,
            user_prompt TEXT,
            assistant_response TEXT,
            content_hash TEXT,
            redacted INTEGER DEFAULT 0,
            deleted_at TEXT
        );
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            point TEXT,
            subtopic TEXT,
            evidence_snippet TEXT,
            qwen_verify_status TEXT,
            deleted_at TEXT
        );
        CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY,
            point_id INTEGER,
            raw_turn_id INTEGER,
            chunk_text TEXT,
            deleted_at TEXT
        );
        """
    )
    for i, (point, prompt) in FIXTURE_POINTS.items():
        raw_id = i - 100
        conn.execute(
            "INSERT INTO raw_turns(id, user_prompt, assistant_response, content_hash, redacted) "
            "VALUES (?, ?, ?, ?, 0)",
            (raw_id, prompt, "assistant response text", f"hash{raw_id}"),
        )
        conn.execute(
            "INSERT INTO distilled_points(id, raw_turn_id, subject, point, subtopic, "
            "evidence_snippet, qwen_verify_status) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (i, raw_id, "subject", point, "subtopic", "evidence", "semantic_verified"),
        )
        conn.execute(
            "INSERT INTO rag_chunks(id, point_id, raw_turn_id, chunk_text) VALUES (?, ?, ?, ?)",
            (1000 + i, i, raw_id, point),
        )
    conn.commit()
    return conn


def test_build_corpus_v2_inserts_rows(tmp_path: Path) -> None:
    db = tmp_path / "fixture.db"
    conn = _create_fixture_db(db)
    try:
        report = v2.build_corpus_v2(
            conn,
            n_paraphrase=2,
            n_fill_blank=1,
            n_ambiguous=0,
            seed=42,
            batch_id="raw_grounded_v2_TEST",
        )
        assert report["built"] == 3
        assert report["batch_id"] == "raw_grounded_v2_TEST"
        assert report["history_before"] == 0
        assert report["history_after"] == 3
        assert report["history_match"]
        assert len(report["queries"]) == 3
        for q in report["queries"]:
            assert q["batch_id"] == "raw_grounded_v2_TEST"
            assert q["qtype"] in ("paraphrase", "fill_blank")
            assert q["expected_point_ids"] == [q["source_point_id"]]
            assert q["keyword_phrase"]
        # rows actually in the table
        rows = conn.execute(
            "SELECT query_text, qtype, source_point_id, batch_id FROM real_golden_queries"
        ).fetchall()
        assert len(rows) == 3
        assert {r["batch_id"] for r in rows} == {"raw_grounded_v2_TEST"}
    finally:
        conn.close()


def test_build_corpus_v2_skips_used_source_points(tmp_path: Path) -> None:
    db = tmp_path / "fixture.db"
    conn = _create_fixture_db(db)
    try:
        v2.init_table(conn)
        # pre-existing row consumes point 101 -> next build must not reuse it
        conn.execute(
            "INSERT INTO real_golden_queries(query_text, expected_point_ids, qtype, "
            "source_point_id, built_at, batch_id) VALUES (?, ?, ?, ?, ?, ?)",
            ("existing query about provider codo workaround", "[101]", "paraphrase",
             101, v2.utc_now(), "raw_grounded_v2_prior"),
        )
        conn.commit()
        report = v2.build_corpus_v2(
            conn,
            n_paraphrase=2,
            n_fill_blank=0,
            n_ambiguous=0,
            seed=42,
            batch_id="raw_grounded_v2_NEW",
        )
        # 2 free source points (102, 103) -> built == 2, none referencing 101
        assert report["built"] == 2
        assert all(q["source_point_id"] != 101 for q in report["queries"])
        assert {q["source_point_id"] for q in report["queries"]} == {102, 103}
    finally:
        conn.close()


def test_build_corpus_v2_dry_run_does_not_insert(tmp_path: Path) -> None:
    db = tmp_path / "fixture.db"
    conn = _create_fixture_db(db)
    try:
        report = v2.build_corpus_v2(
            conn,
            n_paraphrase=2,
            n_fill_blank=0,
            n_ambiguous=0,
            seed=42,
            insert=False,
            batch_id="raw_grounded_v2_DRY",
        )
        assert report["built"] == 2
        assert report["history_after"] == report["history_before"]
        cnt = conn.execute("SELECT COUNT(*) FROM real_golden_queries").fetchone()[0]
        assert cnt == 0
    finally:
        conn.close()
