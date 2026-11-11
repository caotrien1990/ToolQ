"""Sprint 4 — dashboard publisher: phase last-good merge, registry-authoritative
zone names, serialized refresh with dirty flag, diagnostics status.

Plan: museR campaign muse-r-fix-toolq-ui-20261029, PLAN.md Revision 5, Sprint 4
(fixes 1-5). The merge is keyed ONLY on collect()'s real failure signals:
  * zones + recent lists  <- any errors[] entry starting "recent:"
  * distill_coverage      <- new status "unknown" while last-good is "ok"
  * counts block (counts + counts_observed_at + counts_source + exact_live,
    as one unit, original stamp kept) <- every counts value None while
    last-good had >= 1 non-None
Zone counts_status degradation alone never merges (declared stance).
"""
import json
import sqlite3
import threading
import time
from typing import Any

from clm_lib import dashboard_publisher as dp

MAX_BYTES = dp.MAX_BYTES


def make_snap(*, zones=("Z1", "Z2"), errors=(), counts=None, coverage="ok",
              recent_ids=(1,), published_at=1.0,
              counts_observed_at: str | None = "2026-10-29T00:00:00+00:00",
              counts_source="live_count", exact_live=True):
    if counts is None:
        counts = {"raw_turns": 10, "distilled_points": 4, "rag_chunks": 4,
                  "vector_chunks": 3, "vector_chunks_semantic": 3}
    return {
        "counts": dict(counts),
        "writers": [],
        "zones": [{"name": n, "raw_turns_alive": 1, "raw_turns_total": 1,
                   "description": "", "subzones": [], "auto_update": False,
                   "counts_status": "ok"} for n in zones],
        "recent_raw_turns": [{"id": i, "zone": "Z1"} for i in recent_ids],
        "recent_distilled": [{"id": i} for i in recent_ids],
        "errors": list(errors),
        "counts_source": counts_source,
        "counts_observed_at": counts_observed_at,
        "database": "fixture",
        "published_at": published_at,
        "distill_coverage": (
            {"total_raw": 10, "distilled": 4, "pct": 40.0, "by_zone": {},
             "computed_at": "2026-10-29T00:00:00Z", "status": "ok",
             "reason": "distinct_live_raw_lineage", "exact_live": False}
            if coverage == "ok" else
            {"total_raw": None, "distilled": None, "pct": None, "by_zone": {},
             "computed_at": None, "status": "unknown",
             "reason": "coverage_scan_timeout", "exact_live": False}),
        "exact_live": exact_live,
        "duration_s": 0.01,
    }


ALL_NONE_COUNTS = {"raw_turns": None, "distilled_points": None,
                   "rag_chunks": None, "vector_chunks": None,
                   "vector_chunks_semantic": None}


class Stub:
    """Queue-driven collect stub. An Exception instance is raised, a callable
    is invoked (for blocking shapes), anything else is returned as-is."""

    def __init__(self, *items):
        self.items = list(items)
        self.calls = 0
        self.max_concurrent = 0
        self._current = 0
        self._lock = threading.Lock()

    def __call__(self, *a, **k):
        with self._lock:
            self.calls += 1
            self._current += 1
            self.max_concurrent = max(self.max_concurrent, self._current)
            item = self.items.pop(0)
        try:
            if isinstance(item, Exception):
                raise item
            if callable(item):
                return item()
            return item
        finally:
            with self._lock:
                self._current -= 1


def publisher_with(monkeypatch, *items):
    stub = Stub(*items)
    monkeypatch.setattr(dp, "collect", stub)
    return dp.Publisher("unused.db", "unused.json"), stub


# ---------------------------------------------------------------- merge rules

def test_recent_error_merges_zones_and_recent_from_last_good(monkeypatch):
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(zones=("Z1", "Z2"), recent_ids=(1,)),
        make_snap(zones=(), recent_ids=(), errors=("recent:OperationalError",),
                  published_at=2.0),
    )
    pub.refresh()
    pub.refresh()
    read = pub.read("zone_list")
    assert [z["name"] for z in read["zones"]] == ["Z1", "Z2"]
    # the NEW generation's errors are published unchanged (honesty)
    assert read["errors"] == ["recent:OperationalError"]
    browse = pub.read("browse", {})
    assert [r["id"] for r in browse["recent_raw_turns"]] == [1]
    assert [r["id"] for r in browse["recent_distilled"]] == [1]


def test_coverage_unknown_merges_last_good_ok_coverage(monkeypatch):
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(coverage="ok"),
        make_snap(coverage="unknown", published_at=2.0),
    )
    pub.refresh()
    pub.refresh()
    coverage = pub._snapshot["distill_coverage"]
    assert coverage["status"] == "ok"
    assert coverage["computed_at"] == "2026-10-29T00:00:00Z"
    assert coverage["distilled"] == 4


def test_counts_all_none_merges_counts_block_as_unit(monkeypatch):
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(),
        make_snap(counts=ALL_NONE_COUNTS, counts_observed_at=None,
                  counts_source="unknown", exact_live=False,
                  errors=("live_count:TimeoutError",), published_at=2.0),
    )
    pub.refresh()
    pub.refresh()
    snap = pub._snapshot
    assert snap["counts"]["raw_turns"] == 10
    # the block keeps its ORIGINAL stamp/source — never re-stamped fresh
    assert snap["counts_observed_at"] == "2026-10-29T00:00:00+00:00"
    assert snap["counts_source"] == "live_count"
    assert snap["exact_live"] is True


def test_counts_partial_none_does_not_merge(monkeypatch):
    partial = dict(ALL_NONE_COUNTS, raw_turns=11)
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(),
        make_snap(counts=partial, counts_observed_at="2026-10-29T01:00:00+00:00",
                  published_at=2.0),
    )
    pub.refresh()
    pub.refresh()
    snap = pub._snapshot
    # mixed-vintage is a declared stance: partial live values publish as-is
    assert snap["counts"] == partial
    assert snap["counts_observed_at"] == "2026-10-29T01:00:00+00:00"


def test_zone_counts_status_degradation_alone_does_not_merge(monkeypatch):
    gen2 = make_snap(zones=("Z1",), recent_ids=(2,), published_at=2.0)
    gen2["zones"] = [{"name": "Z1", "raw_turns_alive": None,
                      "raw_turns_total": None, "description": "",
                      "subzones": [], "auto_update": False,
                      "counts_status": "unknown_budget"}]
    pub, _ = publisher_with(monkeypatch, make_snap(), gen2)
    pub.refresh()
    pub.refresh()
    read = pub.read("zone_list")
    # PkgC-c A11a: this hand snapshot carries no activity block, so
    # zones_activity_computed is false at read() and read("zone_list")
    # must emit the 4 per-zone activity keys as null (never absent) --
    # the zone itself is still gen2's, unmerged (the point of this test).
    assert read["zones"] == [dict(z, raw_new_in_window=None, points_new_in_window=None,
                                  active_in_window=None, last_activity_at=None)
                             for z in gen2["zones"]]
    assert read["errors"] == []


def test_healthy_generation_replaces_wholesale(monkeypatch):
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(zones=("Z1", "Z2"), recent_ids=(1,)),
        make_snap(zones=("Z3",), recent_ids=(9,),
                  counts=dict(ALL_NONE_COUNTS, raw_turns=99,
                              distilled_points=9, rag_chunks=9,
                              vector_chunks=9, vector_chunks_semantic=9),
                  published_at=2.0),
    )
    pub.refresh()
    pub.refresh()
    read = pub.read("zone_list")
    assert [z["name"] for z in read["zones"]] == ["Z3"]
    assert pub._snapshot["counts"]["raw_turns"] == 99
    assert [r["id"] for r in pub.read("browse", {})["recent_raw_turns"]] == [9]


def test_first_collect_with_errors_publishes_them_without_fake_last_good(monkeypatch):
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(zones=(), recent_ids=(), errors=("recent:OperationalError",)),
    )
    pub.refresh()
    read = pub.read("zone_list")
    assert read["zones"] == []
    assert read["errors"] == ["recent:OperationalError"]


def test_twice_merged_generation_retains_last_good_phases(monkeypatch):
    failing: dict[str, Any] = dict(errors=("recent:OperationalError",), zones=(),
                   recent_ids=(), coverage="unknown", counts=ALL_NONE_COUNTS,
                   counts_observed_at=None, counts_source="unknown",
                   exact_live=False)
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(zones=("Z1", "Z2")),
        make_snap(published_at=2.0, **failing),
        make_snap(published_at=3.0, **failing),
    )
    pub.refresh()
    pub.refresh()
    pub.refresh()  # merges against gen2, which is itself a merge product
    snap = pub._snapshot
    assert [z["name"] for z in snap["zones"]] == ["Z1", "Z2"]
    assert snap["distill_coverage"]["status"] == "ok"
    assert snap["counts"]["raw_turns"] == 10
    assert snap["counts_observed_at"] == "2026-10-29T00:00:00+00:00"
    assert snap["errors"] == ["recent:OperationalError"]


def test_max_bytes_overflow_publishes_full_last_good_with_replaced_errors(monkeypatch):
    gen1 = make_snap(zones=("Z1",), recent_ids=(1,))
    gen1["zones"] = [{"name": "Z1", "blob": "x" * 600_000}]
    gen1["recent_raw_turns"] = [{"id": 1, "blob": "y" * 100}]
    gen2 = make_snap(zones=(), recent_ids=(),
                     errors=("recent:OperationalError",), published_at=2.0)
    gen2["recent_raw_turns"] = [{"id": 2, "blob": "z" * 600_000}]
    assert len(json.dumps(gen1).encode()) <= MAX_BYTES
    pub, _ = publisher_with(monkeypatch, gen1, gen2)
    pub.refresh()
    pub.refresh()
    snap = pub._snapshot
    # merged dict would exceed MAX_BYTES -> full last-good, errors REPLACED
    assert snap["errors"] == ["recent:OperationalError"]
    assert snap["zones"] == gen1["zones"]
    assert snap["recent_raw_turns"] == gen1["recent_raw_turns"]
    assert len(json.dumps({k: v for k, v in snap.items()
                           if k != "_published_mono"}).encode()) <= MAX_BYTES


# ------------------------------------------------------------ refresh mechanics

def test_two_triggers_during_one_collect_queue_exactly_one_recollect(monkeypatch):
    entered = threading.Event()
    release = threading.Event()

    def slow_first():
        entered.set()
        assert release.wait(10)
        return make_snap(published_at=1.0)

    pub, stub = publisher_with(monkeypatch, slow_first,
                               make_snap(published_at=2.0))
    errors = []

    def run():
        try:
            pub.refresh()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    assert entered.wait(10)
    pub.refresh()  # trigger 1 while collect is in flight
    pub.refresh()  # trigger 2
    release.set()
    thread.join(10)
    assert not thread.is_alive()
    assert errors == []
    assert stub.calls == 2
    assert stub.max_concurrent == 1
    assert pub._snapshot["published_at"] == 2.0


def test_trigger_during_final_phase_is_not_lost(monkeypatch):
    pub, stub = publisher_with(monkeypatch, make_snap(published_at=1.0),
                               make_snap(published_at=2.0))
    errors = []

    def run():
        try:
            pub.refresh()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    # fire the trigger the moment the first generation lands (final phase)
    deadline = time.monotonic() + 10
    while pub._snapshot is None and time.monotonic() < deadline:
        time.sleep(0.001)
    pub.refresh()
    thread.join(10)
    assert not thread.is_alive()
    assert errors == []
    assert stub.calls == 2
    assert stub.max_concurrent == 1
    assert pub._snapshot is not None
    assert pub._snapshot["published_at"] == 2.0


def test_concurrent_refreshes_publish_in_collect_order(monkeypatch):
    items = [make_snap(published_at=float(i)) for i in range(1, 6)]
    pub, stub = publisher_with(monkeypatch, *items)
    errors = []

    def run():
        try:
            pub.refresh()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert errors == []
    assert stub.max_concurrent == 1
    # serialized: the last collect to run is the last one published
    assert pub._snapshot["published_at"] == float(stub.calls)


def test_failed_collect_retains_snapshot_and_raises(monkeypatch):
    pub, _ = publisher_with(monkeypatch, make_snap(), OSError("fixture"))
    pub.refresh()
    try:
        pub.refresh()
        raise AssertionError("refresh must propagate the collect failure")
    except OSError:
        pass
    assert pub._snapshot["published_at"] == 1.0


def test_failed_collect_with_queued_trigger_still_drains(monkeypatch):
    entered = threading.Event()
    proceed = threading.Event()

    def failing_first():
        entered.set()
        assert proceed.wait(10)
        raise OSError("fixture")

    pub, stub = publisher_with(monkeypatch, failing_first,
                               make_snap(published_at=2.0))
    errors = []

    def run():
        try:
            pub.refresh()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    assert entered.wait(10)
    pub.refresh()  # queued trigger while the doomed collect is in flight
    proceed.set()
    thread.join(10)
    assert not thread.is_alive()
    # the original caller still sees the failure (today's _run contract)...
    assert len(errors) == 1 and isinstance(errors[0], OSError)
    # ...but the queued trigger drained: its collect ran and published
    assert stub.calls == 2
    assert stub.max_concurrent == 1
    assert pub._snapshot["published_at"] == 2.0


def test_request_refresh_async_triggers_a_collect(monkeypatch):
    pub, stub = publisher_with(monkeypatch, make_snap())
    pub.request_refresh_async()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and pub._snapshot is None:
        time.sleep(0.01)
    assert stub.calls == 1
    assert pub._snapshot is not None


# ------------------------------------------------------------- diagnostics (B6)

def test_diagnostics_status_snapshot_when_published_and_errors_empty(monkeypatch):
    pub, _ = publisher_with(monkeypatch, make_snap())
    pub.refresh()
    assert pub.read("maintenance_diagnostics")["status"] == "snapshot"


def test_diagnostics_status_degraded_when_errors_present(monkeypatch):
    pub, _ = publisher_with(monkeypatch,
                            make_snap(errors=("recent:OperationalError",)))
    pub.refresh()
    assert pub.read("maintenance_diagnostics")["status"] == "degraded"


def test_diagnostics_status_degraded_when_never_published():
    pub = dp.Publisher("unused.db", "unused.json")
    assert pub.read("maintenance_diagnostics")["status"] == "degraded"


# ------------------------------------------- registry-authoritative real collect

def _build_fixture_db(path, *, with_zones_table=True):
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT,
            session_id TEXT, project TEXT, turn_index INTEGER,
            user_prompt TEXT, assistant_response TEXT, status TEXT,
            created_at TEXT, zone TEXT, deleted_at TEXT, source_path TEXT,
            source_type TEXT, source_line_start INTEGER, source_line_end INTEGER);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER,
            subject TEXT, point TEXT, confidence REAL, verify_status TEXT,
            rag_indexed INTEGER, deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY);
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY);
        CREATE TABLE zone_index(zone TEXT, subzone TEXT, raw_turn_id INTEGER);
        """
    )
    if with_zones_table:
        conn.execute("CREATE TABLE zones(name TEXT PRIMARY KEY)")
        conn.execute("INSERT INTO zones(name) VALUES('Z1')")
    conn.executescript(
        """
        INSERT INTO raw_turns(id, zone, deleted_at, user_prompt, assistant_response)
            VALUES(1, 'ZZ', '2026-10-29T00:00:00Z', 'ghost', 'ghost');
        INSERT INTO raw_turns(id, zone, deleted_at, user_prompt, assistant_response)
            VALUES(2, 'Z1', NULL, 'live', 'live');
        INSERT INTO raw_turns(id, zone, deleted_at, user_prompt, assistant_response)
            VALUES(3, 'QQ', NULL, 'turn-only zone', 'turn-only zone');
        """
    )
    conn.commit()
    conn.close()


def test_collect_zone_names_are_registry_only(tmp_path):
    db = tmp_path / "fixture.db"
    _build_fixture_db(db)
    out = dp.collect(db, tmp_path / "no_metrics.json")
    names = [z["name"] for z in out["zones"]]
    # ZZ: tombstoned-turn ghost; QQ: live turns but no registry row
    assert names == ["Z1"]


def test_collect_registry_read_failure_surfaces_recent_error(tmp_path):
    db = tmp_path / "fixture.db"
    _build_fixture_db(db, with_zones_table=False)
    out = dp.collect(db, tmp_path / "no_metrics.json")
    assert any(e.startswith("recent:") for e in out["errors"])


def test_collect_and_read_timing_bounds(tmp_path):
    db = tmp_path / "fixture.db"
    _build_fixture_db(db)
    walls = []
    for _ in range(5):
        started = time.monotonic()
        dp.collect(db, tmp_path / "no_metrics.json")
        walls.append(time.monotonic() - started)
    assert max(walls) <= 1.5
    pub = dp.Publisher(db, tmp_path / "no_metrics.json")
    pub.refresh()
    walls = []
    for _ in range(5):
        started = time.monotonic()
        pub.read("zone_list")
        walls.append(time.monotonic() - started)
    assert max(walls) <= 0.05
