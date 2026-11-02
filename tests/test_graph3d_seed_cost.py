"""WHY: the default graph must not hydrate/sort the entire raw history."""
import sqlite3

from test_ui_graph_sampling import graph  # noqa: F401


def test_seed_hydrates_only_the_selected_turns(graph, tmp_path):
    original = graph.__globals__["connect_readonly"]
    hydrated = []
    def connect():
        conn = original()
        def substr(value, start, length):
            if isinstance(value, str) and value.startswith("raw "):
                hydrated.append(value)
            return value[start - 1:start - 1 + length] if value is not None else None
        conn.create_function("substr", 3, substr)
        return conn
    graph.__globals__["connect_readonly"] = connect
    result = graph({"limit": 60})
    assert result["ok"], result
    assert len(hydrated) <= 20, "LIMIT must precede reading raw prompt bodies"


def test_seed_matches_window_priority_with_sparse_and_empty_zones(graph, tmp_path):
    path = tmp_path / "fixture.db"
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE raw_turns SET deleted_at='deleted' WHERE id=120")
        conn.execute("UPDATE distilled_points SET deleted_at='deleted' WHERE raw_turn_id=119")
        for row in [(1000, None), (1001, ""), (1002, "RAWONLY"), (1003, "NEW")]:
            conn.execute("INSERT INTO raw_turns VALUES(?,'t','s',?,'manual','raw backlog',NULL)", row)
        budget = 20
        nz = conn.execute("SELECT COUNT(DISTINCT COALESCE(zone,'')) FROM raw_turns WHERE COALESCE(deleted_at,'')=''").fetchone()[0]
        per = (budget + nz - 1) // nz
        rows = conn.execute("""
            SELECT id, zone FROM (
              SELECT rt.id, rt.zone, ROW_NUMBER() OVER (
                PARTITION BY COALESCE(rt.zone,'') ORDER BY EXISTS(
                  SELECT 1 FROM distilled_points dp WHERE dp.raw_turn_id=rt.id
                  AND COALESCE(dp.deleted_at,'')='') DESC, rt.id DESC) rn
              FROM raw_turns rt WHERE COALESCE(rt.deleted_at,'')='')
            WHERE rn<=? ORDER BY id DESC
        """, (per,)).fetchall()
    groups = {}
    for rid, zone in rows:
        groups.setdefault(zone or "", []).append(rid)
    expected = []
    while groups and len(expected) < budget:
        for zone in list(groups):
            expected.append(groups[zone].pop(0))
            if not groups[zone]:
                groups.pop(zone)
            if len(expected) == budget:
                break
    result = graph({"limit": 60})
    assert result["ok"], result
    assert [int(n["id"][1:]) for n in result["nodes"] if n["group"] == "raw"] == expected
