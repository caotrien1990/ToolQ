# -*- coding: utf-8 -*-
# pyright: reportArgumentType=false
"""TQ10: DS-09 propagate raw.ok; DS-10 deferred must not drain."""
from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[1]
QSLEEP = ROOT / "qsleep"
# adjudication_client and its siblings do a bare "import _http_deadline", which
# resolves only from their own package dir: qsleep alone leaves the module unseen.
for _p in (str(QSLEEP / "controller"), str(QSLEEP / "bin"), str(QSLEEP)):
    if _p not in sys.path:
        sys.path.insert(0, _p)


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_ds09_raw_ok_false_does_not_become_true(monkeypatch):
    adj = _load("adj_ds09", "qsleep/controller/adjudication_client.py")
    monkeypatch.setattr(
        adj,
        "_ka_post_json",
        lambda *a, **k: {"ok": False, "error_name": "SERVICE_UNAVAILABLE"},
    )
    out = adj.adjudicate({"n": 1}, {"point": "x"})
    assert out.get("ok") is False
    assert out.get("error_name") == "SERVICE_UNAVAILABLE"
    assert out.get("approved_candidates") == []


def test_ds09_missing_ok_is_false(monkeypatch):
    adj = _load("adj_ds09b", "qsleep/controller/adjudication_client.py")
    monkeypatch.setattr(
        adj,
        "_ka_post_json",
        lambda *a, **k: {"hallucination_risk": "low", "approved_candidates": [1]},
    )
    out = adj.adjudicate({"n": 1}, {"point": "x"})
    assert out.get("ok") is False
    assert out.get("error_name") == "ADJUDICATION_NOT_OK"


def test_ds09_http_error_is_ok_false(monkeypatch):
    adj = _load("adj_ds09c", "qsleep/controller/adjudication_client.py")

    def _boom(*a, **k):
        raise HTTPError("http://x", 503, "down", hdrs=None, fp=None)

    monkeypatch.setattr(adj, "_ka_post_json", _boom)
    out = adj.adjudicate({"n": 1}, {"point": "x"})
    assert out.get("ok") is False
    assert out.get("hallucination_risk") == "unknown"


def test_ds09_http_status_decode():
    adj = _load("adj_ds09d", "qsleep/controller/adjudication_client.py")
    try:
        adj._decode_json_body(b'{"ok":true}', 503)
        raise AssertionError("non-2xx must raise")
    except HTTPError as exc:
        assert exc.code == 503
    parsed = adj._decode_json_body(b'{"ok":true}', 200)
    assert parsed["ok"] is True


def test_ds10_deferred_does_not_drain(tmp_path):
    runner = _load("runner_ds10", "qsleep/bin/clm_qnight_runner.py")
    db = tmp_path / "ds10.db"
    con = sqlite3.connect(db)
    con.executescript(
        """
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY, zone TEXT, source_type TEXT,
            created_at TEXT, deleted_at TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INT, deleted_at TEXT);
        """
    )
    con.execute(
        "INSERT INTO raw_turns(id, zone, source_type, created_at, deleted_at)"
        " VALUES(1,'Z1','session','2026-08-01T00:00:00Z',NULL)"
    )
    con.execute(
        "INSERT INTO raw_turns(id, zone, source_type, created_at, deleted_at)"
        " VALUES(2,'Z1','session','2026-08-01T00:00:00Z',NULL)"
    )
    con.commit()
    con.close()
    sel = runner._select_qsleep_groups(
        str(db),
        processed_raw=set(),
        deferred_raw={2},
        max_groups=0,
        group_size=5,
    )
    assert sel["eligible_raw_total"] == 1
    assert sel["deferred_raw_total"] == 1
    remaining = int(sel["eligible_groups_total"] or 0)
    deferred_count = int(sel["deferred_raw_total"] or 0)
    drained = remaining == 0 and deferred_count == 0
    assert remaining == 1
    assert drained is False

    # Ready row distilled; deferred leftover must still block drained.
    con = sqlite3.connect(db)
    con.execute("INSERT INTO distilled_points(id, raw_turn_id, deleted_at) VALUES(1,1,NULL)")
    con.commit()
    con.close()
    post = runner._select_qsleep_groups(
        str(db),
        processed_raw=set(),
        deferred_raw={2},
        max_groups=0,
        group_size=5,
    )
    remaining = int(post["eligible_groups_total"] or 0)
    deferred_count = int(post["deferred_raw_total"] or 0)
    drained = remaining == 0 and deferred_count == 0
    assert remaining == 0
    assert deferred_count == 1
    assert drained is False
