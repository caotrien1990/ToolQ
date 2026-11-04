"""WHY: a rejected consumer becomes retained and must veto its dependencies in the same batch."""
import ntpath

import pytest


def plan(*args, **kwargs):
    from clm_lib.laya_v15_veto import plan_consumer_veto
    return plan_consumer_veto(*args, **kwargs)


def key(path):
    return ntpath.normcase(ntpath.normpath(path))


A, B, C, OUTSIDE = [rf"C:\project\{name}.md" for name in ("a", "b", "c", "live")]


def test_veto_reaches_fixed_point_from_retained_external_consumer():
    result = plan([A, B, C], [(OUTSIDE, A, "worktree"), (A, B, "worktree"),
                            (B, C, "worktree")], coverage_complete=True)
    assert result["remaining"] == []
    assert set(result["deferred"]) == {key(A), key(B), key(C)}
    assert result["authority"] == "dry_run_only"


@pytest.mark.parametrize("origin", ["committed", "adjacent_batch"])
def test_pinned_or_adjacent_consumer_cannot_be_erased_by_current_batch(origin):
    result = plan([A, B], [(A, B, origin)], coverage_complete=True)
    assert result["remaining"] == [key(A)]
    assert result["deferred"][key(B)] == f"{origin}:{key(A)}"


def test_closed_uncommitted_cycle_only_survives_complete_scope_proof():
    edges = [(A, B, "worktree"), (B, A, "worktree")]
    assert plan([A, B], edges, coverage_complete=True)["remaining"] == sorted([key(A), key(B)])
    result = plan([A, B], edges, coverage_complete=False)
    assert result["remaining"] == []
    assert set(result["deferred"].values()) == {"INCOMPLETE_COVERAGE"}


def test_unknown_target_veto_propagates_without_banning_unrelated_candidate():
    result = plan([A, B, C], [(A, B, "worktree")], uncertain=[A], coverage_complete=True)
    assert result["remaining"] == [key(C)]
    assert result["deferred"][key(A)] == "UNRESOLVED_CONSUMER"


def test_windows_aliases_cannot_hide_retained_consumer():
    result = plan([A.upper(), B], [(OUTSIDE, r"c:\project\tmp\..\a.md", "worktree"),
                                 (A.lower(), B.upper(), "worktree")], coverage_complete=True)
    assert result["remaining"] == []


def test_reference_order_does_not_change_receipt():
    edges = [(A, B, "worktree"), (OUTSIDE, A, "worktree"), (B, C, "worktree")]
    assert plan([C, A, B], edges, coverage_complete=True) == plan(
        [A, C, B], list(reversed(edges)), coverage_complete=True)


@pytest.mark.parametrize("path", ["relative.md", r"C:relative.md", r"\rooted.md"])
def test_ambiguous_path_is_loud_not_an_empty_reference_set(path):
    with pytest.raises(ValueError, match="ABSOLUTE_WINDOWS_PATH"):
        plan([path], [], coverage_complete=True)


def test_unc_and_distinct_drive_identities_do_not_collapse():
    first, second = r"\\server\share\a.md", r"D:\project\a.md"
    result = plan([first, second], [(OUTSIDE, first, "worktree")], coverage_complete=True)
    assert result["remaining"] == [key(second)]


def test_unknown_reference_origin_is_loud():
    with pytest.raises(ValueError, match="REFERENCE_ORIGIN"):
        plan([A], [(B, A, "unverified_summary")], coverage_complete=True)
