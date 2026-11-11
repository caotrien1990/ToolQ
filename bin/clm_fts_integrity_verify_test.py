#!/usr/bin/env python3
"""Regression tests for clm_fts_integrity_verify (D4 closure).

Each test builds a synthetic in-temp DB, injects exactly one failure shape,
and asserts the verifier reports the expected class + disposition + exit code.
WHY documented per test: the invariant being protected, not the current code.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import clm_fts_integrity_verify as v


_FTS_CREATE = (
    "CREATE VIRTUAL TABLE IF NOT EXISTS rag_chunks_fts USING fts5("
    "chunk_text, subject, subtopic, tags, "
    "tokenize='unicode61 remove_diacritics 2')"
)

# Mirror live schema (only columns the verifier cares about).
_RAG_CHUNKS_CREATE = """
CREATE TABLE rag_chunks (
    id INTEGER PRIMARY KEY,
    point_id INTEGER NOT NULL,
    raw_turn_id INTEGER NOT NULL,
    writer TEXT NOT NULL,
    session_id TEXT NOT NULL,
    project TEXT,
    subject TEXT NOT NULL,
    subtopic TEXT,
    chunk_text TEXT NOT NULL,
    tags_json TEXT NOT NULL,
    source_path TEXT NOT NULL,
    source_line_start INTEGER NOT NULL,
    source_line_end INTEGER NOT NULL,
    token_estimate INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    deleted_at TEXT,
    deleted_by TEXT,
    deleted_reason TEXT,
    aliases_json TEXT NOT NULL DEFAULT '[]'
)
"""

_DP_CREATE = """
CREATE TABLE distilled_points (
    id INTEGER PRIMARY KEY,
    raw_turn_id INTEGER NOT NULL,
    subject TEXT NOT NULL,
    subtopic TEXT,
    point TEXT NOT NULL,
    evidence_snippet TEXT,
    tags TEXT NOT NULL DEFAULT '[]',
    verify_status TEXT NOT NULL DEFAULT 'pending',
    verify_source TEXT,
    qwen_verify_status TEXT,
    rag_indexed INTEGER NOT NULL DEFAULT 0,
    migration_batch_id INTEGER,
    created_at TEXT NOT NULL,
    deleted_at TEXT
)
"""

_RT_CREATE = """
CREATE TABLE raw_turns (
    id INTEGER PRIMARY KEY,
    writer TEXT NOT NULL,
    session_id TEXT NOT NULL,
    project TEXT,
    source_path TEXT NOT NULL,
    source_line_start INTEGER NOT NULL,
    source_line_end INTEGER NOT NULL,
    user_prompt TEXT,
    assistant_response TEXT,
    assistant_timestamp TEXT,
    created_at TEXT NOT NULL,
    deleted_at TEXT
)
"""


def _make_db():
    fd, path = tempfile.mkstemp(suffix=".db", prefix="clm_fts_verify_test_")
    os.close(fd)
    conn = sqlite3.connect(path)
    conn.execute(_RAG_CHUNKS_CREATE)
    conn.execute(_DP_CREATE)
    conn.execute(_RT_CREATE)
    conn.execute(_FTS_CREATE)
    conn.commit()
    return conn, path


def _insert_dp(conn, dp_id, raw_turn_id=1, point="alpha point", verify_status="ok",
               rag_indexed=0, deleted_at=None):
    conn.execute(
        "INSERT INTO distilled_points(id, raw_turn_id, subject, subtopic, point, "
        " verify_status, rag_indexed, created_at, deleted_at) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (dp_id, raw_turn_id, "s", "t", point, verify_status, rag_indexed,
         "2026-08-11T00:00:00+00:00", deleted_at),
    )


def _insert_rt(conn, rt_id=1, deleted_at=None):
    conn.execute(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, "
        " source_line_start, source_line_end, created_at, deleted_at) "
        "VALUES (?,?,?,?,?,?,?,?)",
        (rt_id, "w", "s", "sp", 1, 2, "2026-08-11T00:00:00+00:00", deleted_at),
    )


def _insert_chunk(conn, cid, dp_id=1, chunk_text="alpha text", subject="s",
                  subtopic="t", tags_json='["a","b"]', aliases_json="[]",
                  deleted_at=None, insert_fts=True, fts_tags=None):
    conn.execute(
        "INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, session_id, "
        " subject, subtopic, chunk_text, tags_json, source_path, "
        " source_line_start, source_line_end, token_estimate, created_at, "
        " deleted_at, aliases_json) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (cid, dp_id, 1, "w", "s", subject, subtopic, chunk_text, tags_json,
         "sp", 1, 2, 100, "2026-08-11T00:00:00+00:00", deleted_at, aliases_json),
    )
    if insert_fts:
        # Mirror live writer behavior: space-joined tags (distill-style) by default.
        tag_text = fts_tags if fts_tags is not None else (tags_json + " " + aliases_json)
        conn.execute(
            "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) "
            "VALUES (?,?,?,?,?)",
            (cid, chunk_text, subject, subtopic, tag_text),
        )


_VCS_CREATE = """
CREATE TABLE IF NOT EXISTS vector_chunks_semantic (
    id INTEGER PRIMARY KEY,
    chunk_id INTEGER NOT NULL,
    deleted_at TEXT,
    deleted_by TEXT,
    deleted_reason TEXT
)
"""


def _ensure_vcs(conn):
    conn.execute(_VCS_CREATE)


def _insert_vector(conn, vid, chunk_id, deleted_at=None):
    conn.execute(
        "INSERT INTO vector_chunks_semantic(id, chunk_id, deleted_at) "
        "VALUES (?,?,?)",
        (vid, chunk_id, deleted_at),
    )


class FtsIntegrityVerifyTests(unittest.TestCase):
    def setUp(self):
        self._paths = []
        self._conns = []

    def tearDown(self):
        for c in self._conns:
            c.close()
        for p in self._paths:
            if os.path.exists(p):
                try:
                    os.remove(p)
                except OSError:
                    pass

    def _new(self):
        c, p = _make_db()
        self._conns.append(c)
        self._paths.append(p)
        return c

    # ---- clean state ------------------------------------------------------
    def test_clean_state_returns_zero_findings(self):
        """WHY: when rag_chunks and FTS are in perfect sync, the verifier must
        report zero findings and exit_hint=0 — otherwise every CI run would
        page the team on a healthy DB."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, rag_indexed=1)
        _insert_chunk(conn, 100, dp_id=1, chunk_text="alpha memory note")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(report["exit_hint"], 0)
        self.assertEqual(report["findings"], [])
        self.assertEqual(report["counts"]["live_rag_chunks"], 1)
        self.assertEqual(report["counts"]["rag_chunks_fts_rows"], 1)
        self.assertEqual(report["identity"]["orphan_fts_rows"], 0)
        self.assertEqual(report["identity"]["missing_in_fts"], 0)

    # ---- missing in FTS ---------------------------------------------------
    def test_missing_in_fts_is_repairable(self):
        """WHY: a live rag_chunks row whose id is absent from FTS will never
        match a search; the verifier must classify this as repairable so the
        operator knows an incremental rebuild can fix it."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1)
        _insert_chunk(conn, 100, dp_id=1, chunk_text="alpha", insert_fts=True)
        _insert_chunk(conn, 101, dp_id=1, chunk_text="beta", insert_fts=False)
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(report["identity"]["missing_in_fts"], 1)
        self.assertEqual(report["counts"]["delta"], 1)
        self.assertEqual(report["exit_hint"], 2)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertIn("missing_in_fts", reason_codes)
        self.assertIn("count_divergence", reason_codes)

    # ---- orphan FTS rows --------------------------------------------------
    def test_orphan_fts_rows_from_soft_deleted_chunk(self):
        """WHY: when a chunk is soft-deleted, its FTS row must be removed on
        the next rebuild. Detecting the orphan is the rebuild's correctness
        precondition; a miss would surface soft-deleted content in search."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1)
        _insert_chunk(conn, 100, dp_id=1, chunk_text="alpha", insert_fts=True)
        _insert_chunk(conn, 101, dp_id=1, chunk_text="beta",
                      deleted_at="2026-08-11T01:00:00+00:00", insert_fts=True)
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(report["identity"]["orphan_fts_rows"], 1)
        self.assertEqual(report["exit_hint"], 2)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertIn("orphan_fts_rows", reason_codes)

    # ---- strict vs canonical content parity -------------------------------
    def test_writer_format_drift_is_investigate_not_repairable(self):
        """WHY: distill inserts FTS.tags as ' '.join(tags) while rebuild
        expects tags_json||' '||aliases_json. After FTS5 tokenization both
        forms produce the same token stream, so search behavior is unchanged.
        Rebuilding these rows would NOT fix the underlying writer bug and
        would re-drift on the next distill run. Verifier must classify as
        'investigate' (writer-side), not 'repairable'."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1)
        # Insert chunk with distill-style FTS tags (space-joined).
        _insert_chunk(conn, 100, dp_id=1, chunk_text="alpha",
                      tags_json='["alpha","beta"]', aliases_json="[]",
                      fts_tags="alpha beta")
        conn.commit()
        report_strict = v.verify(conn, parity="strict")
        self.assertEqual(report_strict["content"]["strict_mismatch"], 1)
        self.assertEqual(report_strict["content"]["canonical_mismatch"], 0)
        self.assertEqual(report_strict["exit_hint"], 3)
        findings = [f for f in report_strict["findings"]
                    if f["reason_code"] == "writer_format_inconsistency"]
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0]["disposition"], "investigate")

    def test_canonical_content_drift_is_repairable(self):
        """WHY: if the FTS content genuinely diverges (different tokens after
        tokenization), search results will be wrong. This is a functional
        corruption that an incremental rebuild can and must fix."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1)
        # FTS row has *different* tokens from the source chunk_text.
        _insert_chunk(conn, 100, dp_id=1, chunk_text="alpha memory note",
                      fts_tags='["a","b"] []')
        # Manually corrupt the FTS row to make canonical mismatch on chunk_text.
        conn.execute(
            "UPDATE rag_chunks_fts SET chunk_text=? WHERE rowid=?",
            ("stale content not matching source", 100),
        )
        conn.commit()
        report = v.verify(conn, parity="canonical")
        self.assertEqual(report["content"]["canonical_mismatch"], 1)
        self.assertEqual(report["exit_hint"], 2)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertIn("canonical_content_drift", reason_codes)

    # ---- soft-delete ------------------------------------------------------
    def test_soft_deleted_dp_orphan_live_chunk_is_investigate(self):
        """WHY: a live chunk whose parent dp is soft-deleted is referential
        corruption (chunk points at tombstone). It is not safe for the FTS
        rebuild to 'fix' this because the chunk itself is the problem, not
        the FTS mirror. Must classify as investigate."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, deleted_at="2026-08-11T01:00:00+00:00")
        _insert_chunk(conn, 100, dp_id=1, chunk_text="alpha", insert_fts=True)
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(
            report["invariants"]["live_chunks_with_missing_or_deleted_dp"], 1)
        self.assertEqual(report["exit_hint"], 3)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertIn("live_chunks_orphan_dp", reason_codes)

    # ---- legacy / no aliases_json ----------------------------------------
    def test_legacy_schema_without_aliases_json(self):
        """WHY: schemas from before the aliases_json migration must still be
        verifiable. The verifier should fall back to comparing tags against
        tags_json alone, not crash with 'no such column'."""
        fd, path = tempfile.mkstemp(suffix=".db", prefix="clm_fts_legacy_")
        os.close(fd)
        self._paths.append(path)
        conn = sqlite3.connect(path)
        self._conns.append(conn)
        # Create schema WITHOUT aliases_json.
        conn.execute("""
            CREATE TABLE rag_chunks (
                id INTEGER PRIMARY KEY,
                point_id INTEGER NOT NULL,
                raw_turn_id INTEGER NOT NULL,
                writer TEXT NOT NULL,
                session_id TEXT NOT NULL,
                subject TEXT NOT NULL,
                subtopic TEXT,
                chunk_text TEXT NOT NULL,
                tags_json TEXT NOT NULL,
                source_path TEXT NOT NULL,
                source_line_start INTEGER NOT NULL,
                source_line_end INTEGER NOT NULL,
                token_estimate INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                deleted_at TEXT
            )""")
        conn.execute(_DP_CREATE)
        conn.execute(_RT_CREATE)
        conn.execute(_FTS_CREATE)
        conn.commit()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1)
        conn.execute(
            "INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, session_id,"
            " subject, subtopic, chunk_text, tags_json, source_path,"
            " source_line_start, source_line_end, token_estimate, created_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (100, 1, 1, "w", "s", "s", "t", "alpha", '["a"]', "sp", 1, 2, 100,
             "2026-08-11T00:00:00+00:00"),
        )
        conn.execute(
            "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags)"
            " VALUES (?,?,?,?,?)",
            (100, "alpha", "s", "t", '["a"]'),
        )
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertFalse(report["schema"]["has_aliases_json"])
        self.assertEqual(report["exit_hint"], 0, msg=json.dumps(report, indent=2))
        self.assertEqual(report["content"]["strict_mismatch"], 0)

    # ---- rerun idempotency ------------------------------------------------
    def test_verify_is_idempotent_and_read_only(self):
        """WHY: the verifier is supposed to be safe to run repeatedly against
        production. Running it twice must produce byte-identical reports
        (modulo generated_at) and MUST NOT mutate the DB."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1)
        _insert_chunk(conn, 100, dp_id=1, chunk_text="alpha")
        conn.commit()
        # Capture DB state.
        before_chunks = conn.execute("SELECT * FROM rag_chunks").fetchall()
        before_fts = conn.execute("SELECT rowid, * FROM rag_chunks_fts").fetchall()
        r1 = v.verify(conn, parity="strict")
        r2 = v.verify(conn, parity="strict")
        # Strip generated_at for comparison.
        r1.pop("generated_at"); r2.pop("generated_at")
        self.assertEqual(r1, r2)
        after_chunks = conn.execute("SELECT * FROM rag_chunks").fetchall()
        after_fts = conn.execute("SELECT rowid, * FROM rag_chunks_fts").fetchall()
        self.assertEqual(before_chunks, after_chunks)
        self.assertEqual(before_fts, after_fts)

    # ---- non-candidate stability ------------------------------------------
    def test_excluded_dp_does_not_affect_fts_findings(self):
        """WHY: a dp that the P6 matcher EXCLUDES from indexing (non-servable:
        rejected/quarantine, on either status column) but has no live chunk
        must NOT trigger FTS findings. The coverage gate's job is to flag
        indexable dp missing chunks; it must not over-flag excluded dp.
        (W4 update: 'pending' is NOT excluded anymore — see
        test_pending_dp_without_chunk_is_reported.)"""
        conn = self._new()
        _insert_rt(conn, 1)
        # verify_status='rejected' dp with no live chunk.
        _insert_dp(conn, 1, verify_status="rejected")
        # An OK dp with a live chunk (control).
        _insert_dp(conn, 2, verify_status="ok", rag_indexed=1)
        _insert_chunk(conn, 100, dp_id=2, chunk_text="alpha")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(
            report["invariants"]["live_dp_ok_no_live_chunk"], 0)
        # exit_hint may be 0 (clean) — rejected dp is correctly not flagged.
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertNotIn("eligible_dp_missing_chunk", reason_codes)

    # ---- W4: coverage gate uses the P6 indexable matcher -------------------
    def test_pending_dp_without_chunk_is_reported(self):
        """WHY: since RC-C new points are born verify_status='pending' and
        nothing promotes pending -> ok, but the P6 producer (distill
        index_chunk) DOES index them. An ok-only eligibility predicate
        silently reported 0 while ~120k pending points had no chunk (7d RAG
        coverage 0.49% vs gauge 1.0). A pending point with no chunk is a real
        coverage gap and must be counted + surfaced as a finding."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, verify_status="pending")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(
            report["invariants"]["live_dp_ok_no_live_chunk"], 1)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertIn("eligible_dp_missing_chunk", reason_codes)
        self.assertEqual(report["exit_hint"], 3)

    def test_suspect_dp_without_chunk_is_not_reported(self):
        """WHY: 'suspect' is the P6 low-confidence HOLD
        (schema.INDEX_HELD_POINT_STATUSES): servable but deliberately not
        indexed. Counting it as missing coverage would force the gauge to
        demand chunks the producer is told not to write. Must be excluded."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, verify_status="suspect")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(
            report["invariants"]["live_dp_ok_no_live_chunk"], 0)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertNotIn("eligible_dp_missing_chunk", reason_codes)

    def test_ok_dp_without_chunk_is_still_reported(self):
        """WHY: 'ok' remains indexable under P6 (it is servable and not held),
        so the historical case — an ok point missing its chunk — must still be
        flagged. The matcher switch may not regress the original coverage gate."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, verify_status="ok")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(
            report["invariants"]["live_dp_ok_no_live_chunk"], 1)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertIn("eligible_dp_missing_chunk", reason_codes)

    def test_qwen_rejected_dp_without_chunk_is_not_reported(self):
        """WHY: servability is checked on BOTH status columns
        (schema.SERVABLE_STATUS_COLUMNS); a point the Qwen verdict quarantined
        must not be demanded into the FTS index even if legacy verify_status
        looks fine."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, verify_status="ok")
        conn.execute("UPDATE distilled_points SET qwen_verify_status='rejected' WHERE id=1")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(
            report["invariants"]["live_dp_ok_no_live_chunk"], 0)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertNotIn("eligible_dp_missing_chunk", reason_codes)

    def test_empty_point_text_is_not_reported(self):
        """WHY: a dp whose point text is blank carries nothing to index; the
        coverage gate keeps its non-empty-point clause alongside the P6
        matcher, so blank points stay out of the count."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, verify_status="pending", point="   ")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(
            report["invariants"]["live_dp_ok_no_live_chunk"], 0)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertNotIn("eligible_dp_missing_chunk", reason_codes)

    # ---- K-37: orphan mirrors (FTS + semantic vectors) --------------------
    def test_k37_orphan_mirrors_flagged_for_deleted_parent(self):
        """WHY (K-37, 2026-11-11): the production audit found 3,169 live
        chunks whose parent point was soft-deleted or missing, and every
        mirror layer still carried them (3,169 FTS rows, 2,973 live semantic
        vectors). Retrieval filters them out today, but any future reader
        that forgets the live-chain predicate would serve them. The chunk
        invariant alone cannot see a mirror that drifts on its own, so each
        mirror layer needs its own gauge + finding."""
        conn = self._new()
        _ensure_vcs(conn)
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, deleted_at="2026-08-11T01:00:00+00:00")
        _insert_dp(conn, 2, rag_indexed=1)
        _insert_chunk(conn, 100, dp_id=1, chunk_text="orphan text", insert_fts=True)
        _insert_chunk(conn, 101, dp_id=2, chunk_text="healthy text", insert_fts=True)
        _insert_vector(conn, 500, chunk_id=100)
        _insert_vector(conn, 501, chunk_id=101)
        _insert_vector(conn, 502, chunk_id=100, deleted_at="2026-08-11T02:00:00+00:00")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(
            report["invariants"]["live_chunks_with_missing_or_deleted_dp"], 1)
        self.assertEqual(report["invariants"]["fts_rows_for_live_orphan_chunks"], 1)
        self.assertEqual(
            report["invariants"]["live_semantic_vectors_for_orphan_chunks"], 1)
        reason_codes = {f["reason_code"] for f in report["findings"]}
        self.assertIn("live_chunks_orphan_dp", reason_codes)
        self.assertIn("fts_rows_orphan_chunk", reason_codes)
        self.assertIn("semantic_vectors_orphan_chunk", reason_codes)
        self.assertEqual(report["exit_hint"], 3)

    def test_k37_orphan_mirrors_flagged_for_missing_parent(self):
        """WHY: 620 of the 3,169 production orphans pointed at a point row
        that no longer exists at all (not merely soft-deleted). The mirror
        gauges must treat a missing parent exactly like a deleted one."""
        conn = self._new()
        _ensure_vcs(conn)
        _insert_rt(conn, 1)
        _insert_chunk(conn, 100, dp_id=999, chunk_text="orphan text", insert_fts=True)
        _insert_vector(conn, 500, chunk_id=100)
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(report["invariants"]["fts_rows_for_live_orphan_chunks"], 1)
        self.assertEqual(
            report["invariants"]["live_semantic_vectors_for_orphan_chunks"], 1)

    def test_k37_mirrors_clean_after_cascade_cleanup(self):
        """WHY: the K-37 remediation (soft-delete the orphan chunk, delete
        its FTS row, soft-delete its live semantic vectors) must bring all
        three gauges back to 0; if a future cascade forgets one layer, this
        test is the shape that catches it."""
        conn = self._new()
        _ensure_vcs(conn)
        _insert_rt(conn, 1)
        _insert_dp(conn, 1, deleted_at="2026-08-11T01:00:00+00:00")
        _insert_chunk(conn, 100, dp_id=1, chunk_text="orphan text", insert_fts=True)
        _insert_vector(conn, 500, chunk_id=100)
        conn.commit()
        before = v.verify(conn, parity="strict")
        self.assertEqual(before["invariants"]["fts_rows_for_live_orphan_chunks"], 1)
        # Simulate the K-37 cascade cleanup exactly as executed on production.
        conn.execute(
            "UPDATE rag_chunks SET deleted_at='2026-11-11T00:00:00', "
            "deleted_by='muse1', deleted_reason='k37_orphan_cascade' WHERE id=100")
        conn.execute("DELETE FROM rag_chunks_fts WHERE rowid=100")
        conn.execute(
            "UPDATE vector_chunks_semantic SET deleted_at='2026-11-11T00:00:00', "
            "deleted_by='muse1', deleted_reason='k37_orphan_cascade' WHERE id=500")
        conn.commit()
        after = v.verify(conn, parity="strict")
        self.assertEqual(
            after["invariants"]["live_chunks_with_missing_or_deleted_dp"], 0)
        self.assertEqual(after["invariants"]["fts_rows_for_live_orphan_chunks"], 0)
        self.assertEqual(
            after["invariants"]["live_semantic_vectors_for_orphan_chunks"], 0)
        reason_codes = {f["reason_code"] for f in after["findings"]}
        self.assertNotIn("fts_rows_orphan_chunk", reason_codes)
        self.assertNotIn("semantic_vectors_orphan_chunk", reason_codes)

    # ---- schema gate ------------------------------------------------------
    def test_missing_fts_table_returns_unknown_unverified(self):
        """WHY: on a DB missing rag_chunks_fts entirely, the verifier cannot
        trust ANY signal (even 'counts look ok' would be a lie). Must bail
        with exit_hint=4 and disposition=unknown_unverified."""
        fd, path = tempfile.mkstemp(suffix=".db", prefix="clm_fts_nots_")
        os.close(fd)
        self._paths.append(path)
        conn = sqlite3.connect(path)
        self._conns.append(conn)
        conn.execute(_RAG_CHUNKS_CREATE)
        conn.execute(_DP_CREATE)
        conn.execute(_RT_CREATE)
        # NOTE: no FTS table.
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(report["exit_hint"], 4)
        dispositions = {f["disposition"] for f in report["findings"]}
        self.assertIn("unknown_unverified", dispositions)

    # ---- duplicate_rowid canary ------------------------------------------
    def test_duplicate_rowid_canary_always_zero_in_practice(self):
        """WHY: FTS5 rowid is the implicit PK, so duplicates should be
        impossible. This canary exists so that IF SQLite behavior ever
        changes (or someone creates a contentless FTS table without rowid
        uniqueness), we fail loud instead of silently indexing twice."""
        conn = self._new()
        _insert_rt(conn, 1)
        _insert_dp(conn, 1)
        _insert_chunk(conn, 100, dp_id=1, chunk_text="alpha")
        conn.commit()
        report = v.verify(conn, parity="strict")
        self.assertEqual(report["identity"]["duplicate_rowid_in_fts"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
