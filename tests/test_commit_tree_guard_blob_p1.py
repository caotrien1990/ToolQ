"""Guard Q3.4 equivalence through the blob entry point (pair T2).

SOT: PLAN Q3 point 4 (guard mapping disk -> blob) + PHA1_VERIFY_ADDENDUM
V-3 + reports/pkg2_research.md section 1. The blob path does not exist
yet (Pha 2); its only available entry point today is
``ingest_file(..., content=...)``, which bypasses ``_visit_file`` -- so
these tests pin which Q3.4 guards actually run when a caller hands
content straight to that entry point, and which do not.

Guards verified to RUN on the blob entry (content policy, code-dump,
secret redaction) are asserted green. The empty and undecodable guards
live ONLY in ``_visit_file`` / ``_read_file`` today; the two tests that
assert the plan contract for them at the blob entry are expected-red
findings against the mechanism (see the report), NOT test bugs: the
plan requires both guards to be KEPT on the blob path.

Temp DBs only; no production DB is touched.
"""
from __future__ import annotations

import importlib.util
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any, cast

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"

ZONE = "Z5"
MAIN = "code"

PROSE = (
    "Alpha main track note. The garden report describes roses, rain, "
    "and the morning watering schedule for the east beds.\n"
)
PY_SOURCE = (
    "#!/usr/bin/env python3\n"
    "import os\n"
    "import sys\n"
    "from typing import Iterable\n"
    "\n"
    "def main():\n"
    "    print(\"hello\")\n"
    "\n"
    "class Foo:\n"
    "    def bar(self):\n"
    "        return 1\n"
)
SECRET_TOKEN = "sk-ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
SECRET_TEXT = (
    "Operations note for the team. The garden report describes roses "
    "and rain.\n"
    f"api_key = {SECRET_TOKEN}\n"
    "More prose follows here for context and length.\n"
)
EVENT_STREAM = "\n".join(
    f"[12:00:0{i}] INFO job started step {i}" for i in range(5)
) + "\n"
UNDECODABLE = b"\x81\x8d\x8f\x90 binary blob \x81"


def load_watcher() -> Any:
    os.environ.setdefault("CLM_VISION_INGEST", "1")
    os.environ.setdefault("CLM_WATCHER_RUN_MAX_SEC", "1800")
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_guard_blob_p1", MODULE_PATH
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


def _rows(conn: sqlite3.Connection, path: str):
    return conn.execute(
        "SELECT id, user_prompt, redacted FROM raw_turns "
        "WHERE source_path=? ORDER BY id",
        (path,),
    ).fetchall()


def _blob(watcher: Any, conn: sqlite3.Connection, path: str,
          content: str) -> int:
    n = watcher.ingest_file(conn, path, ZONE, MAIN, "root",
                            content=content)
    conn.commit()
    return int(n)


# ------------------------------------------------------------ control case
def test_blob_normal_prose_ingests_control(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """Control: ordinary prose through the blob entry ingests exactly
    once, so the guard tests below cannot pass/fail vacuously."""
    src = str(tmp_path / "ok.md")
    assert _blob(watcher, conn, src, PROSE) == 1
    rows = _rows(conn, src)
    assert len(rows) == 1 and rows[0][1] == PROSE


# ------------------------------------------- guards that run on blob entry
def test_blob_code_dump_blocked_like_disk(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """Code-dump (D1, via ingest_content_policy/classifier): a whole
    .py source handed in as blob content is rejected at ingest_file,
    exactly as the same bytes read from disk are."""
    blob_path = str(tmp_path / "dump_blob.py")
    assert _blob(watcher, conn, blob_path, PY_SOURCE) == 0
    assert _rows(conn, blob_path) == []
    rejects = conn.execute(
        "SELECT COUNT(*) FROM filter_events WHERE action='code_dump_reject'"
    ).fetchone()[0]
    assert rejects >= 1

    disk_path = tmp_path / "dump_disk.py"
    disk_path.write_text(PY_SOURCE, encoding="utf-8")
    n = watcher.ingest_file(conn, str(disk_path), ZONE, MAIN, "root")
    conn.commit()
    assert n == 0
    assert _rows(conn, str(disk_path)) == []


def test_blob_secret_is_redacted_like_disk(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """Secret handling is a transform, not a skip: the stored prompt
    carries [REDACTED_SECRET], never the token, and the row is flagged
    redacted -- identically for blob content and disk content."""
    blob_path = str(tmp_path / "secret_blob.md")
    assert _blob(watcher, conn, blob_path, SECRET_TEXT) == 1
    blob_rows = _rows(conn, blob_path)
    assert len(blob_rows) == 1
    assert SECRET_TOKEN not in blob_rows[0][1]
    assert "[REDACTED_SECRET]" in blob_rows[0][1]
    assert blob_rows[0][2] == 1

    disk_path = tmp_path / "secret_disk.md"
    disk_path.write_text(SECRET_TEXT, encoding="utf-8")
    n = watcher.ingest_file(conn, str(disk_path), ZONE, MAIN, "root")
    conn.commit()
    assert n == 1
    disk_rows = _rows(conn, str(disk_path))
    assert len(disk_rows) == 1
    assert disk_rows[0][1] == blob_rows[0][1]  # same persisted content
    assert disk_rows[0][2] == 1


def test_blob_operational_policy_blocked(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """operational_file_reason (ingest_content_policy): an event-stream
    body (>=80% log-shaped lines) handed in as blob content is skipped,
    exactly as on the disk path."""
    src = str(tmp_path / "events.md")
    assert _blob(watcher, conn, src, EVENT_STREAM) == 0
    assert _rows(conn, src) == []


# ------------------------------------- decode guard: primitive equivalence
def test_decode_guard_classifies_blob_bytes_and_disk_file(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """The undecodable guard primitive itself is source-agnostic:
    _decode_text_bytes returns None for the same bytes whether they
    arrive as a blob or are read from a disk file, and the disk entry
    (_read_file on_skip + ingest_file content=None) skips the file."""
    assert watcher._decode_text_bytes(UNDECODABLE) is None
    assert watcher._decode_text_bytes("hello".encode("utf-8")) == "hello"

    bad = tmp_path / "bad.md"
    bad.write_bytes(UNDECODABLE)
    skips: list = []
    assert watcher._read_file(str(bad), on_skip=skips.append) is None
    assert skips == ["undecodable"]
    n = watcher.ingest_file(conn, str(bad), ZONE, MAIN, "root")
    conn.commit()
    assert n == 0
    assert _rows(conn, str(bad)) == []


# ------------------------------- plan-contract gaps at the blob entry point
def test_blob_empty_content_skips_at_ingest_entry(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """Plan Q3.4: empty -> KEPT on the blob path (0-byte blob skips).

    FINDING (expected red): the empty guard exists only as the
    file-size check in _visit_file (_guard_skip_reason). Called
    directly, ingest_file(content="") currently INSERTs an empty
    raw_turn and returns 1. See the package report."""
    src = str(tmp_path / "empty.md")
    assert _blob(watcher, conn, src, "") == 0
    assert _rows(conn, src) == []


def test_blob_undecodable_content_skips_at_ingest_entry(
        watcher: Any, conn: sqlite3.Connection, tmp_path: Path):
    """Plan Q3.4: undecodable -> KEPT on the blob path (blob bytes that
    fail strict decode skip cleanly).

    FINDING (expected red): ingest_file's content parameter is typed
    str -- there is no blob entry point that accepts raw bytes and
    applies the decode guard. Handing it undecodable bytes currently
    raises TypeError instead of a clean skip. A Pha-2 blob caller must
    decode via _decode_text_bytes itself; nothing enforces that."""
    src = str(tmp_path / "blob.bin.md")
    n = watcher.ingest_file(conn, src, ZONE, MAIN, "root",
                            content=cast(str, UNDECODABLE))
    conn.commit()
    assert n == 0
    assert _rows(conn, src) == []
