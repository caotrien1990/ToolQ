"""WHY: fair folder slicing must account for every in-process duration owner."""
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_watcher_all_in_process_budget_uses_are_monotonic():
    tree = ast.parse((ROOT / "bin/clm_folder_watcher.py").read_text(encoding="utf-8-sig"))
    durations = [n for n in ast.walk(tree) if isinstance(n, ast.BinOp) and isinstance(n.op, ast.Sub)
                 and isinstance(n.right, ast.Name) and n.right.id == "_RUN_T0"]
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    owners = []
    for duration in durations:
        parent = parents[duration]
        while not isinstance(parent, ast.FunctionDef):
            parent = parents[parent]
        owners.append(parent.name)
    # Fair folder slicing added main.remaining; every duration still needs a monotonic origin.
    assert sorted(owners) == ["_budget_exhausted", "_vision_describe", "main", "remaining", "watch_folder"]
    assert all(ast.unparse(n.left) == "time.monotonic()" for n in durations)
