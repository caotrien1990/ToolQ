"""Writer refusal remains pending through the night runner and cursor boundary."""
import json
import sqlite3
from types import SimpleNamespace

import pytest

from test_csv_sqlite_writer_admission import _create_db, _insert_point, common, dedup
from test_memory_pipeline_progress import prepare


def test_dedup_nonbusy_sqlite_error_is_not_deferred(tmp_path):
    db = tmp_path / "readonly.db"
    _create_db(db)
    with sqlite3.connect(db) as conn:
        _insert_point(conn, 1, point="same alpha beta gamma")
        _insert_point(conn, 2, point="same alpha beta gamma")
    conn = sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    job = SimpleNamespace(ledger=ledger, log=lambda *a: None)
    try:
        with pytest.raises(sqlite3.OperationalError) as caught:
            dedup.make_process_fn("unused", {"c": [1, 2]}, True, job)(conn, "c")
        assert caught.value.sqlite_errorcode & 0xFF == sqlite3.SQLITE_READONLY
        assert not (ledger / dedup._PROGRESS_FILE).exists()
    finally:
        conn.close()


def test_dedup_deferral_keeps_cursor_and_other_phases_running(monkeypatch, tmp_path, capsys):
    mod, states, calls = prepare(monkeypatch, tmp_path)
    deferred = {"ok": False, "deferred": True, "incomplete": True, "error_name": "WRITER_BUSY",
                "reason": "SQLITE_BUSY", "clusters": 0, "candidates": 0}
    def run(cmd, key, *a, **kw):
        result = dict(deferred) if key == "dedup" else {"ok": True}
        return result, 0, [result]
    monkeypatch.setattr(mod, "_run_phase_with_retry", run)
    assert mod.main() == 75
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert "p2_dedup" not in result["done"]
    assert "qsleep" in result["done"] and "p5_embed" in result["done"]
    assert result["results"]["p2_dedup"]["error_name"] == "WRITER_BUSY"
    assert not any(call.get("candidate_type") == "dedup_merge" for call in calls)
    cursor = tmp_path / "cursor.json"
    original = b'{"before_id":1103794}'
    cursor.write_bytes(original)
    assert common.commit_warehouse_scan({"cursor_path": str(cursor)}, deferred) is False
    assert cursor.read_bytes() == original
