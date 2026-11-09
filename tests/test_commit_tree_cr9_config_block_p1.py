"""CR-9 (Pha 1 gate): config/secret exclusion-pattern inventory + block test.

SOT: PLAN Q1 CR-9 paragraph + section 6 table (CR-9 PARTIAL, closes at
this Pha 1 gate) and the inventory in CR9_INVENTORY.md (campaign folder).

FINDING (verified by reading the live code + a live probe, 2026-11-09):
there is NO gitignore-based and NO name/pattern-based config block on
the current ingest path.

- ``walk_files`` (bin/clm_folder_watcher.py:324-427) filters only by
  TEXT_EXT_ALLOWLIST (watcher:39-48, ``.json`` included), SKIP_DIRS /
  DEAD_RUN_DIRS, dot-directory pruning, the qsleep-runtime and
  self-log directory filters, ``access.log``, and size caps. It never
  reads any ``.gitignore`` -- the word does not occur in ``bin/``.
- ``ingest_content_policy`` (bin/clm_lib/ingest_content_policy.py:
  10-11, 25-69) knows only exact runtime dirs, one exact Laya log
  file, and event-stream content shape -- no config/secret name rule.
- The one layer that DOES stop a typical config file today is the D1
  code-dump CONTENT classifier: ``ingest_file`` (watcher:1110-1113)
  calls ``_code_dump_filter_reason`` (watcher:258-275), which rejects
  machine-shaped JSON via ``code_classifier.py:516`` (reason "file
  structured ext=json machine-shaped kv"). That block is generic and
  content-dependent, not pattern-based: prose-shaped content at the
  very same config path ingests (see the gap test below). The secret
  patterns are likewise only incidentally covered today -- ``.env`` /
  ``.secret`` extensions are simply absent from TEXT_EXT_ALLOWLIST.

So this file locks three things: (a) the inventoried pattern list,
anchored to each root's own ``.gitignore`` (ToolQ entries re-checked
against this repo's own ``.gitignore`` at the recorded lines); (b) the
matching behaviour of those patterns via a minimal matcher; (c) the
real current-path behaviour through ``watch_folder`` / ``ingest_file``
on a temp root + temp DB -- the sample config file IS blocked, by the
classifier layer named above, while an ordinary file ingests. The
pattern-based block for the future draft path is Pha 2 work; if a
pattern block ever lands on this path, the gap test going red is the
signal to re-file CR-9.

Temp DBs only; no production DB is touched.
"""
from __future__ import annotations

import fnmatch
import importlib.util
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"

ZONE = "Z5"
MAIN = "code"

# ------------------------------------------------------------- inventory
# (root, pattern exactly as written in that root's .gitignore,
#  1-based .gitignore line, kind). Negations are recorded too: they
#  define what is NOT blocked.
CR9_ENTRIES: list[tuple[str, str, int, str]] = [
    # ToolQ -- .gitignore lines 1-4: "Secrets and local configuration"
    ("toolq", ".env", 2, "secret"),
    ("toolq", ".env.*", 3, "secret"),
    ("toolq", "!.env.example", 4, "negation"),
    # ToolQ -- lines 76-82: "Local LTNAI credentials and metadata"
    ("toolq", "/q_agent/state/ltnai.secret", 77, "secret"),
    ("toolq", "/q_agent/state/ltnai.secret.meta.json", 78, "secret"),
    ("toolq", "/q_agent/state/ltnai.qnight.secret", 79, "secret"),
    ("toolq", "/q_agent/state/ltnai.qnight.secret.meta.json", 80, "secret"),
    ("toolq", "/q_agent/state/ltnai.qsleep.secret", 81, "secret"),
    ("toolq", "/q_agent/state/ltnai.qsleep.secret.meta.json", 82, "secret"),
    # ToolQ -- lines 84-90: per-machine q_agent runtime config
    ("toolq", "/q_agent/state/config.json", 88, "config"),
    ("toolq", "/q_agent/state/config.qnight.json", 89, "config"),
    ("toolq", "/q_agent/state/config.qsleep.json", 90, "config"),
    # ToolA (project-orchestrator) -- line 77: the only config/secret
    # pattern in its 133-line .gitignore.
    ("toola", ".orchestrator_lifecycle/*.secret", 77, "secret"),
    # dreye_redesign: .gitignore exists (29 lines) but holds NO
    # config/secret pattern -- zero entries, deliberately.
    # skills (C:\Users\ADMIN\.agents\skills): no .gitignore at the
    # root and not a git root -- cannot be anchored, zero entries.
]

CONFIG_TEXT = (
    '{\n'
    '  "endpoint": "http://127.0.0.1:8088",\n'
    '  "mode": "local",\n'
    '  "workers": 2,\n'
    '  "debug": false\n'
    '}\n'
)
NORMAL_TEXT = (
    "Garden rota notes. The east beds are watered on Mondays and "
    "the rose pruning is due before the rains arrive.\n"
)
PROSE_TEXT = (
    "The q_agent runtime on this workstation keeps a short written "
    "note about how the night runs behaved, why the operator chose "
    "the local settings, and what the morning check should look at "
    "before anything else is changed on the machine.\n"
)


# ------------------------------------------------- minimal pattern match
def _pattern_matches(pattern: str, rel_path: str) -> bool:
    """Match one inventoried pattern against a root-relative path.

    Minimal gitignore semantics for the shapes in the inventory:
    a pattern containing a slash is anchored to the root, a pattern
    without a slash matches the basename at any depth, ``*`` is a
    glob (fnmatch). Directory patterns do not occur in the
    config/secret inventory and are not supported here.
    """
    body = pattern.strip()
    anchored = "/" in body.rstrip("/")
    body = body.lstrip("/")
    rel = rel_path.replace("\\", "/").lstrip("/")
    if anchored:
        return fnmatch.fnmatchcase(rel, body)
    return fnmatch.fnmatchcase(rel.rsplit("/", 1)[-1], body)


def cr9_blocked(root: str, rel_path: str) -> bool:
    """True when the inventory blocks ``rel_path`` under ``root``.

    Entries apply in .gitignore order; the last matching entry wins
    and a negation entry un-blocks (gitignore semantics).
    """
    blocked = False
    for entry_root, pattern, _line, kind in CR9_ENTRIES:
        if entry_root != root:
            continue
        body = pattern[1:] if pattern.startswith("!") else pattern
        if _pattern_matches(body, rel_path):
            blocked = kind != "negation"
    return blocked


# ------------------------------------------------------------ list locks
def test_inventory_shape_and_counts():
    """The list itself: kinds valid, one entry per recorded line,
    ToolQ carries 11 blocking patterns + 1 negation, ToolA 1,
    dreye/skills none (see module docstring for why)."""
    for _root, _pattern, line, kind in CR9_ENTRIES:
        assert kind in ("config", "secret", "negation")
        assert line >= 1
    toolq = [e for e in CR9_ENTRIES if e[0] == "toolq"]
    toolq_blocking = [e for e in toolq if e[3] != "negation"]
    assert len(toolq_blocking) == 11
    assert len([e for e in toolq if e[3] == "negation"]) == 1
    assert len({e[2] for e in toolq}) == len(toolq)  # distinct lines
    assert [e for e in CR9_ENTRIES if e[0] == "toola"] == [
        ("toola", ".orchestrator_lifecycle/*.secret", 77, "secret")
    ]
    assert [e for e in CR9_ENTRIES if e[0] in ("dreye", "skills")] == []


def test_toolq_entries_match_live_gitignore_lines():
    """Every ToolQ entry is re-read from this repo's own .gitignore
    at its recorded line, so the list cannot silently drift from the
    anchored source. (The production tree's .gitignore is identical:
    SHA-256 verified equal to the worktree's on 2026-11-09.)"""
    lines = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    for root, pattern, line, _kind in CR9_ENTRIES:
        if root != "toolq":
            continue
        assert lines[line - 1] == pattern, (line, pattern, lines[line - 1])


# ------------------------------------------------------- pattern behaviour
def test_blocked_examples_match_inventory():
    blocked = [
        ("toolq", ".env"),
        ("toolq", "sub/dir/.env"),
        ("toolq", ".env.local"),
        ("toolq", "deep/.env.production"),
        ("toolq", "q_agent/state/ltnai.secret"),
        ("toolq", "q_agent/state/ltnai.secret.meta.json"),
        ("toolq", "q_agent/state/ltnai.qnight.secret"),
        ("toolq", "q_agent/state/ltnai.qnight.secret.meta.json"),
        ("toolq", "q_agent/state/ltnai.qsleep.secret"),
        ("toolq", "q_agent/state/ltnai.qsleep.secret.meta.json"),
        ("toolq", "q_agent/state/config.json"),
        ("toolq", "q_agent/state/config.qnight.json"),
        ("toolq", "q_agent/state/config.qsleep.json"),
        ("toola", ".orchestrator_lifecycle/api.secret"),
    ]
    for root, rel in blocked:
        assert cr9_blocked(root, rel), (root, rel)


def test_unblocked_examples_do_not_match():
    unblocked = [
        # negation wins over .env.* (gitignore order: line 4 after 3)
        ("toolq", ".env.example"),
        ("toolq", "docs/.env.example"),
        # the PLAN's "config*.json" shorthand is NOT a real pattern:
        # config.local.json matches nothing in the live .gitignore
        ("toolq", "config.local.json"),
        ("toolq", "q_agent/state/config.local.json"),
        # anchored patterns do not float to other directories
        ("toolq", "other/config.json"),
        ("toolq", "q_agent/config.json"),
        ("toolq", "q_agent/state/other.json"),
        ("toolq", "q_agent/state/ltnai.secret.bak"),
        ("toolq", "bin/tool.py"),
        ("toolq", "notes.md"),
        ("toola", ".orchestrator_lifecycle/api.json"),
        ("toola", "other/.orchestrator_lifecycle/api.secret"),
        # roots with an empty inventory block nothing
        ("dreye", "config.json"),
        ("dreye", ".env"),
    ]
    for root, rel in unblocked:
        assert not cr9_blocked(root, rel), (root, rel)


# ------------------------------------------------- real current-path tests
def load_watcher() -> Any:
    os.environ.setdefault("CLM_VISION_INGEST", "1")
    os.environ.setdefault("CLM_WATCHER_RUN_MAX_SEC", "1800")
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_cr9_p1", MODULE_PATH
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def watcher_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # Same fresh-mtime guard handling as test_folder_watcher_regressions:
    # files written and watched in the same tick must not be deferred.
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    watcher = load_watcher()
    db_path = tmp_path / "cr9.db"
    conn = sqlite3.connect(db_path)
    watcher.ensure_schema(conn)
    conn.commit()
    try:
        yield watcher, conn, db_path
    finally:
        conn.close()


def _live_membership(conn: sqlite3.Connection, path: Path | str) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM raw_turns r "
        "JOIN zone_index z ON z.raw_turn_id = r.id AND z.zone = r.zone "
        "WHERE r.source_path = ? AND r.deleted_at IS NULL",
        (str(path),),
    ).fetchone()
    assert row is not None
    return int(row[0])


def test_config_file_blocked_through_real_watch_path(
        watcher_db, tmp_path: Path):
    """Pha 1 gate test, through the REAL path (watch_folder, temp
    root + temp DB, no mocks): the ordinary file ingests; the sample
    config file matching the CR-9 inventory (q_agent/state/
    config.json, .gitignore line 88) does NOT appear in raw_turns /
    zone_index. The blocking layer is pinned by name: the D1
    code-dump classifier (watcher:1110-1113 -> code_classifier),
    which rejects the machine-shaped JSON content and records a
    code_dump_reject filter event -- not .gitignore, not a name rule.
    """
    watcher, conn, db_path = watcher_db
    root = tmp_path / "watched"
    config = root / "q_agent" / "state" / "config.json"
    config.parent.mkdir(parents=True)
    config.write_text(CONFIG_TEXT, encoding="utf-8")
    normal = root / "notes" / "normal.md"
    normal.parent.mkdir(parents=True)
    normal.write_text(NORMAL_TEXT, encoding="utf-8")

    assert cr9_blocked("toolq", "q_agent/state/config.json")
    assert not cr9_blocked("toolq", "notes/normal.md")
    # Pin the actual blocking layer before going through the folder.
    assert watcher._code_dump_filter_reason(
        "A", str(config), CONFIG_TEXT) is not None
    assert watcher._code_dump_filter_reason(
        "A", str(normal), NORMAL_TEXT) is None

    row = (
        str(root), str(db_path), ZONE, MAIN, 1, None,
        "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00+00:00",
    )
    stats = watcher.watch_folder(conn, row, False, main_db_path=db_path)
    assert stats["errors"] == []

    # Control: the ordinary file really ingested (non-vacuous test).
    assert _live_membership(conn, normal) >= 1
    # Gate assertion: the sample config file is absent everywhere.
    assert _live_membership(conn, config) == 0
    assert stats["code_dump_rejected"] >= 1
    rejects = conn.execute(
        "SELECT COUNT(*) FROM filter_events "
        "WHERE action = 'code_dump_reject' AND query = ?",
        (str(config),),
    ).fetchone()
    assert rejects is not None and int(rejects[0]) >= 1


def test_no_name_based_config_block_gap(watcher_db, tmp_path: Path):
    """The CR-9 gap, pinned: the SAME config path with prose-shaped
    content ingests through ingest_file -- today's block is the
    content classifier only, there is no name/pattern block. The
    pattern list locked above is what the Pha 2 draft path must
    enforce. If a pattern block lands on this path later, this test
    going red is the signal to re-file CR-9, not a test bug."""
    watcher, conn, _db_path = watcher_db
    config = tmp_path / "q_agent" / "state" / "config.json"
    assert cr9_blocked("toolq", "q_agent/state/config.json")
    n = watcher.ingest_file(
        conn, str(config), ZONE, MAIN, "root", content=PROSE_TEXT
    )
    conn.commit()
    assert int(n) >= 1
    assert _live_membership(conn, config) >= 1
