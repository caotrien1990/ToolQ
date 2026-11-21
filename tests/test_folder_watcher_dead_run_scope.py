"""Fix-AAE hau kiem: cong DEAD_RUN_DIRS/SKIP_DIRS co dung la "khong bao ve" khong.

Cau hoi: Fix-AAE (filtered_out - khong soft-delete file bi POLICY loai) co ay bo
sot "cong thu 4" la prune thu muc khong?

Tra loi phai la KHONG. Row cua cay dead-run la RAC CO Y (Fix-4 + Fix-6), va
hard_purge_dead_run_derived() dua tren CUNG tap DEAD_RUN_DIRS. Neu ta cho cay
dead-run vao filtered_out thi Fix-4 mat tac dung don rac: row cu se song mai
chi vi file van con tren dia.

Nen bo test nay khoa lai hai chieu:
  * DEAD_RUN_DIRS / SKIP_DIRS  -> KHONG bao ve (row bi don, filtered_kept == 0)
  * doi noi dung file          -> nhan rieng, khong bao gio "source file removed"
"""

from __future__ import annotations

import importlib.util
import os
import sqlite3
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"


def load_watcher():
    """Nap watcher voi vision ON nhung khong test nao goi :8088 (chi .md/.json)."""
    os.environ.setdefault("CLM_VISION_INGEST", "1")
    os.environ.setdefault("CLM_WATCHER_RUN_MAX_SEC", "1800")
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_dead_run_scope_test", MODULE_PATH
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # setattr: pyright khong biet attribute cua module nap dong
    # (reportAttributeAccessIssue) - shazam hook chan moi loi pyright.
    setattr(module, "RUN_MAX_SEC", 1800.0)
    return module


@pytest.fixture(scope="module")
def watcher():
    return load_watcher()


@pytest.fixture
def scope_env(watcher, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Tra ve (watcher, conn, run, live) tren mot DB that co ensure_schema()."""
    monkeypatch.setenv("CLM_SKIP_DEAD_RUN_DIRS", "1")
    db_path = tmp_path / "dead-run-scope.db"
    conn = sqlite3.connect(db_path)
    watcher.ensure_schema(conn)
    conn.commit()

    def run(folder: Path, zone: str) -> dict:
        watcher._RUN_T0 = time.monotonic()
        row = (str(folder), str(db_path), zone, None, 1, None, None, None)
        return watcher.watch_folder(
            conn, row, False, main_db_path=watcher.Path(str(db_path))
        )

    def live(zone: str) -> set[str]:
        return {
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT source_path FROM raw_turns WHERE zone=? "
                "AND source_type='file' AND deleted_at IS NULL",
                (zone,),
            )
        }

    try:
        yield watcher, conn, run, live
    finally:
        conn.close()


def _write(path: Path, text: str) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    # Settle mtime to 1h ago so fresh-mtime guard does not defer the file.
    # Tests for dead-run policy need immediate ingestion, not deferral.
    old = time.time() - 3600
    os.utime(path, (old, old))
    return str(path)


def test_failed_run_rows_are_purged_even_while_the_file_is_still_on_disk(
    tmp_path: Path, scope_env
):
    """Fix-4 phai thang Fix-AAE: row trong _failed_runs la rac co y."""
    watcher, conn, run, live = scope_env
    folder = tmp_path / "c1"
    junk = _write(folder / "_failed_runs" / "run1" / "raw_packet.json", '{"a":1}\n')
    good = _write(folder / "real.md", "noi dung that\n")

    watcher.ingest_file(conn, junk, "C1", None, "c1", content="row rac tu truoc Fix-4")
    conn.commit()
    assert junk in live("C1"), "khong dung duoc row rac de test"

    stats = run(folder, "C1")

    assert good in live("C1"), "file that phai duoc ingest, inserted=%s" % stats["inserted"]
    assert junk not in live("C1"), "row _failed_runs phai bi don du file con tren dia"
    assert stats["deleted"] >= 1, "deleted=%s" % stats["deleted"]
    assert stats.get("filtered_kept") == 0, (
        "khong ai duoc bao ve cay dead-run, filtered_kept=%s"
        % stats.get("filtered_kept")
    )


def test_pycache_rows_are_purged_even_while_the_file_is_still_on_disk(
    tmp_path: Path, scope_env
):
    """SKIP_DIRS (__pycache__) cung khong duoc Fix-AAE bao ve."""
    watcher, conn, run, live = scope_env
    folder = tmp_path / "c2"
    junk = _write(folder / "__pycache__" / "x.json", "{}\n")
    _write(folder / "keep.md", "giu\n")

    watcher.ingest_file(conn, junk, "C2", None, "c2", content="rac build")
    conn.commit()

    stats = run(folder, "C2")

    assert junk not in live("C2"), "row __pycache__ phai bi don"
    assert stats["deleted"] >= 1, "deleted=%s" % stats["deleted"]
    assert stats.get("filtered_kept") == 0, str(stats.get("filtered_kept"))


def test_dead_run_flag_off_ingests_the_tree_and_flag_on_purges_it_again(
    tmp_path: Path, scope_env, monkeypatch: pytest.MonkeyPatch
):
    """Ingress va removal-detect phai dung CUNG mot feature flag.

    Dung file PROSE (.md): mot .json nho bi D1 code-dump filter chan
    (default code c=1 > p=0) nen inserted=0 vi ly do KHAC HAN Fix-4 va test se
    do oan.
    """
    watcher, conn, run, live = scope_env
    folder = tmp_path / "c3"
    kept = _write(
        folder / "_failed" / "keepme.md",
        (
            "Bao cao van hanh\n\nDay la mot doan van xuoi binh thuong de "
            "kiem tra cong prune thu muc, khong phai ma nguon.\n"
        )
        * 8,
    )

    monkeypatch.setenv("CLM_SKIP_DEAD_RUN_DIRS", "0")
    stats = run(folder, "C3")
    assert kept in live("C3"), "tat Fix-4 -> cay _failed phai duoc ingest, inserted=%s reject=%s" % (
        stats["inserted"],
        stats.get("code_dump_rejected"),
    )

    stats = run(folder, "C3")
    assert kept in live("C3"), "tat Fix-4 -> cycle sau khong duoc xoa"
    assert stats["deleted"] == 0, "deleted=%s" % stats["deleted"]

    monkeypatch.setenv("CLM_SKIP_DEAD_RUN_DIRS", "1")
    stats = run(folder, "C3")
    assert kept not in live("C3"), "bat lai Fix-4 -> row do phai bi don"
    assert stats["deleted"] >= 1, "deleted=%s" % stats["deleted"]


def test_content_change_never_reuses_the_source_file_removed_reason(
    tmp_path: Path, scope_env
):
    """replace_file_atomic phai co nhan rieng, neu khong operator doc log se
    tuong file da bien mat khoi dia."""
    watcher, conn, run, live = scope_env
    folder = tmp_path / "c4"
    changed = _write(folder / "doi.md", "dong 1\ndong 2\n" * 60)

    run(folder, "C4")
    _write(folder / "doi.md", "dong 1\nDA SUA\n" * 60)
    run(folder, "C4")

    reasons = {
        r[0]
        for r in conn.execute(
            "SELECT DISTINCT deleted_reason FROM raw_turns "
            "WHERE source_path=? AND deleted_at IS NOT NULL",
            (changed,),
        )
    }
    assert not any("source file removed" in (r or "") for r in reasons), str(reasons)
    assert changed in live("C4"), "file doi noi dung phai con row live"
