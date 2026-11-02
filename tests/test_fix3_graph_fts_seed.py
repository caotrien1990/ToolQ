"""WHY: LIMIT must bound prompt hydration without replacing recency by FTS rank."""
import sqlite3
import pytest
from test_ui_graph_sampling import graph  # noqa: F401


@pytest.mark.parametrize("broad", [False, True])
@pytest.mark.parametrize("zone", ["", "OLD"])
def test_exact_seed_hydrates_only_selected_turns(graph, tmp_path, broad, zone):
    path = tmp_path / "fixture.db"
    if broad:
        with sqlite3.connect(path) as c:
            for i in range(2000, 4200):
                rid = i % 120 + 1
                c.execute("INSERT INTO rag_chunks VALUES(?,?,?,?,NULL)",
                          (i, rid, rid, "needle needle needle"))
                c.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text) VALUES(?,?)",
                          (i, "needle needle needle"))
    with sqlite3.connect(path) as c:
        c.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=120")
        c.execute("UPDATE distilled_points SET deleted_at='gone' WHERE id=119")
        args = ['"needle"'] + ([zone] if zone else []) + [10]
        expected = [r[0] for r in c.execute(
            "SELECT DISTINCT rt.id FROM rag_chunks_fts f "
            "JOIN rag_chunks rc ON rc.id=f.rowid "
            "JOIN raw_turns rt ON rt.id=rc.raw_turn_id "
            "LEFT JOIN distilled_points dp ON dp.id=rc.point_id AND dp.raw_turn_id=rt.id "
            "WHERE rag_chunks_fts MATCH ? AND COALESCE(rt.deleted_at,'')='' "
            "AND COALESCE(rc.deleted_at,'')='' "
            "AND (dp.id IS NULL OR COALESCE(dp.deleted_at,'')='') " +
            ("AND rt.zone=? " if zone else "") +
            "ORDER BY rt.id DESC LIMIT ?", args)]
    hydrated = []
    class Counted(sqlite3.Connection):
        def execute(self, sql, *args):
            sql = sql.replace("substr(COALESCE(rt.user_prompt,''),1,240)",
                              "count_prompt(rt.user_prompt)")
            return super().execute(sql, *args)
    def connect():
        c = sqlite3.connect(path, factory=Counted)
        c.create_function("count_prompt", 1, lambda x: hydrated.append(x) or (x or "")[:240])
        return c
    graph.__globals__["connect_readonly"] = connect
    result = graph({"query": "needle", "zone": zone, "limit": 30})
    assert result["ok"], result
    assert {int(n["id"][1:]) for n in result["nodes"] if n["group"] == "raw"} == set(expected)
    assert len(hydrated) == len(expected), "matching history must not hydrate before LIMIT"


def test_medium_old_term_does_not_walk_unmatched_recent_history(graph, tmp_path):
    """WHY: a fixed small posting cutoff made QNight slower than the original JOIN."""
    path = tmp_path / "fixture.db"
    with sqlite3.connect(path) as c:
        c.executemany("INSERT INTO raw_turns VALUES(?,'t','s','NEW','manual','unmatched',NULL)",
                      [(i,) for i in range(10000, 18000)])
        c.executemany("INSERT INTO rag_chunks_fts(rowid,chunk_text) VALUES(?,'needle')",
                      [(i,) for i in range(2000, 4000)])
    visited = []
    class Counted(sqlite3.Connection):
        def execute(self, sql, *args):
            sql = sql.replace("COALESCE(rt.deleted_at,'')=''", "count_live(rt.id,rt.deleted_at)")
            return super().execute(sql, *args)
    def connect():
        c = sqlite3.connect(path, factory=Counted)
        c.create_function("count_live", 2, lambda rid, deleted: visited.append(rid) or not deleted)
        return c
    graph.__globals__["connect_readonly"] = connect
    result = graph({"query": "needle", "limit": 30})
    assert result["ok"]
    assert visited and len(visited) < 1000, "old medium term must start at its matching IDs"
