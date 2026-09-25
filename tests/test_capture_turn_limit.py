"""Bound capture transaction work before opening the writer connection."""

import pytest

from tests.helpers.filter_events import env, inspect  # noqa: F401


@pytest.mark.parametrize("turn", [{"user_prompt": "x"}, {}, None])
def test_oversized_capture_rejected_before_db_access(env, monkeypatch, turn):
    mod, db, _, opened = env
    limit = getattr(mod, "MAX_CAPTURE_TURNS", 1000)
    before = inspect(db, "SELECT count(*) FROM raw_turns")
    def forbidden():
        pytest.fail("oversized capture opened a writer connection")
    monkeypatch.setattr(mod, "connect", forbidden)
    result = mod.handle_capture({"session_id": "over-limit", "turns": [turn] * (limit + 1)})
    assert result["ok"] is False and result["error_name"] == "TooManyTurns"
    assert result["max_turns"] == limit and result["received_turns"] == limit + 1
    assert inspect(db, "SELECT count(*) FROM raw_turns") == before


def test_exact_limit_captures_every_turn_and_deduplicates_retry(env):
    mod, db, _, _ = env
    limit = getattr(mod, "MAX_CAPTURE_TURNS", 1000)
    body = {"session_id": "limit-boundary", "turns": [
        {"user_prompt": f"capture-{i}", "assistant_response": "answer"}
        for i in range(limit)
    ]}
    result = mod.handle_capture(body)
    assert result["ok"] and result["inserted"] == limit
    assert len(result["inserted_ids"]) == limit
    assert inspect(db, "SELECT count(*) FROM raw_turns WHERE session_id=?", ("limit-boundary",)) == [(limit,)]
    retry = mod.handle_capture(body)
    assert retry["ok"] and retry["inserted"] == 0 and retry["skipped_dup"] == limit


def test_in_limit_mid_batch_error_rolls_back_previous_inserts(env, monkeypatch):
    mod, db, _, _ = env
    body = {"session_id": "capture-rollback", "turns": [
        {"user_prompt": "first"}, {"user_prompt": "second"},
    ]}
    upsert = mod._upsert_zone_index
    calls = []

    def fail_second_write(*args):
        calls.append(args[1])
        if len(calls) == 2:
            raise RuntimeError("injected zone-index failure")
        return upsert(*args)

    monkeypatch.setattr(mod, "_upsert_zone_index", fail_second_write)
    with pytest.raises(RuntimeError, match="injected zone-index failure"):
        mod.handle_capture(body)
    assert len(calls) == 2
    assert inspect(db, "SELECT count(*) FROM raw_turns WHERE session_id=?", ("capture-rollback",)) == [(0,)]


@pytest.mark.parametrize(
    "turn, reason",
    [(None, "not_object"), ([], "not_object"), ({}, "empty_content"),
     ({"user_prompt": " \t", "assistant_response": "\n"}, "empty_content")],
    ids=["null", "array", "empty", "whitespace"],
)
def test_capture_all_invalid_refuses_before_connection(env, monkeypatch, turn, reason):
    mod, db, _, opened = env
    before = inspect(db, "SELECT count(*) FROM raw_turns")

    def forbidden():
        raise AssertionError("invalid-only capture opened a writer connection")

    monkeypatch.setattr(mod, "connect", forbidden)
    result = mod.handle_capture({"session_id": "invalid-only", "turns": [turn]})
    assert result["ok"] is False and result["error_name"] == "InvalidTurns"
    assert result["error"] and result["inserted"] == 0 and result["inserted_ids"] == []
    assert result["skipped_invalid"] == 1
    assert result["invalid"] == [{"index": 0, "reason": reason}]
    assert opened == []
    assert inspect(db, "SELECT count(*) FROM raw_turns") == before


def test_capture_mixed_invalid_reports_original_positions_and_retry(env):
    mod, db, _, _ = env
    body = {"session_id": "mixed", "turns": [
        None, {"user_prompt": "first"}, {}, {"assistant_response": "last"},
    ]}
    for count, duplicates in [(2, 0), (0, 2)]:
        result = mod.handle_capture(body)
        assert result["ok"] is True
        assert result["inserted"] == count and result["skipped_dup"] == duplicates
        assert result["skipped_invalid"] == 2
        assert result["invalid"] == [
            {"index": 0, "reason": "not_object"}, {"index": 2, "reason": "empty_content"},
        ]
    assert inspect(db, "SELECT turn_index FROM raw_turns WHERE session_id='mixed' ORDER BY turn_index") == [(1,), (3,)]


@pytest.mark.parametrize("with_valid", [False, True], ids=["all-invalid", "mixed"])
def test_capture_invalid_details_bounded_without_losing_total(env, with_valid):
    mod, _, _, _ = env
    turns = [None] * 23 + ([{"user_prompt": "valid"}] if with_valid else [])
    result = mod.handle_capture({"session_id": "bounded-invalid", "turns": turns})
    assert result["ok"] is with_valid
    assert result["skipped_invalid"] == 23
    assert result["invalid"] == [{"index": i, "reason": "not_object"} for i in range(20)]
    assert result["inserted"] == int(with_valid)


@pytest.mark.parametrize(
    "value",
    ["bad", None, [], {}, True, False, 1.5, float("inf"), 2**63, -(2**63)-1],
    ids=["text", "null", "array", "object", "true", "false", "fraction", "infinity", "overflow", "underflow"],
)
def test_capture_bad_index_is_reported_without_aborting_valid_turns(env, value):
    mod, db, _, _ = env
    result = mod.handle_capture({"session_id": "bad-index", "turns": [
        {"user_prompt": "first"}, {"user_prompt": "bad", "turn_index": value},
        {"user_prompt": "last"},
    ]})
    assert result["ok"] is True and result["inserted"] == 2
    assert result["skipped_invalid"] == 1
    assert result["invalid"] == [{"index": 1, "reason": "turn_index_not_int"}]
    assert inspect(db, "SELECT turn_index FROM raw_turns WHERE session_id='bad-index' ORDER BY turn_index") == [(0,), (2,)]


@pytest.mark.parametrize("value", [0, -1, 42, "12", -(2**63), 2**63-1])
def test_capture_valid_index_keeps_integer_conversion(env, value):
    mod, db, _, _ = env
    result = mod.handle_capture({"session_id": "valid-index", "turns": [
        {"user_prompt": "valid", "turn_index": value},
    ]})
    assert result["ok"] is True and result["inserted"] == 1
    assert result["skipped_invalid"] == 0 and result["invalid"] == []
    assert inspect(db, "SELECT turn_index FROM raw_turns WHERE session_id='valid-index'") == [(int(value),)]


def test_capture_validates_every_turn_before_opening_connection(env, monkeypatch):
    mod, db, _, _ = env
    validated = []
    connect = mod.connect

    class ObservedTurn(dict):
        def get(self, key, default=None):
            if key == "turn_index":
                validated.append(self["user_prompt"])
            return super().get(key, default)

    def checked_connect():
        assert validated == ["first", "last"], "writer opened before the whole batch was validated"
        return connect()

    monkeypatch.setattr(mod, "connect", checked_connect)
    turns = [ObservedTurn(user_prompt="first"), None, ObservedTurn(user_prompt="last", turn_index="8")]
    result = mod.handle_capture({"session_id": "prepass", "turns": turns})
    assert result["ok"] is True and result["inserted"] == 2
    assert inspect(db, "SELECT turn_index FROM raw_turns WHERE session_id='prepass' ORDER BY turn_index") == [(0,), (8,)]
    assert "turn_index" not in turns[0] and turns[2]["turn_index"] == "8"


def test_routes_docstrings_precede_api_binding():
    import ast
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "bin" / "clm_lib" / "routes_write.py"
    misplaced = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        has_binding = any(
            isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call)
            and isinstance(stmt.value.func, ast.Name) and stmt.value.func.id == "_bind_api_globals"
            for stmt in node.body
        )
        strings = [
            stmt for stmt in node.body
            if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant)
            and isinstance(stmt.value.value, str)
        ]
        if has_binding and strings and node.body[0] is not strings[0]:
            misplaced.append(node.name)
    assert misplaced == [], f"docstring must precede binding: {misplaced}"
