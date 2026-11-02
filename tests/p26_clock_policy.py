"""Reviewed clock inventory scanner. No production imports, DB or network access."""
import ast
import hashlib
from collections import Counter
from pathlib import Path

ROOTS = ("bin", "q_agent", "qsleep/bin", "qsleep/controller", "qsleep/ledger",
         "qsleep/schema", "scripts", "benchmark")
WALL = {"time.time", "time.time_ns", "datetime.datetime.now",
        "datetime.datetime.utcnow", "datetime.datetime.today", "datetime.date.today"}


def production_paths(root: Path):
    paths = {p for folder in ROOTS for p in (root / folder).rglob("*.py")}
    paths.add(root / "qsleep/state_io.py")
    return sorted(p for p in paths if p.exists() and not (
        any(part in {"tests", "__pycache__", ".orchestrator_cache"} for part in p.relative_to(root).parts)
        or p.name.startswith("test_") or p.stem.endswith("_test")))


def wall_sites(source):
    tree = ast.parse(source)
    aliases = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for item in node.names:
                if item.name in {"time", "datetime"}:
                    aliases[item.asname or item.name] = item.name
        elif isinstance(node, ast.ImportFrom) and node.module in {"time", "datetime"}:
            for item in node.names:
                aliases[item.asname or item.name] = node.module + "." + item.name
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    rows = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = ast.unparse(node.func)
        head, _, tail = name.partition(".")
        canonical = aliases.get(head, head) + ("." + tail if tail else "")
        if canonical not in WALL:
            continue
        cursor = node
        scope = "<module>"
        owner = None
        chain = []
        while cursor in parents:
            cursor = parents[cursor]
            if isinstance(cursor, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                chain.append(cursor.name)
                if owner is None:
                    owner = cursor
        if chain:
            scope = ".".join(reversed(chain))
        if owner is None:
            owner = node
            while owner in parents and not isinstance(owner, ast.stmt):
                owner = parents[owner]
        # Hash the owning scope, not just the call. Adding a new duration based
        # on an already allowed UTC variable must also require review.
        digest = hashlib.sha256(ast.dump(owner, include_attributes=False).encode()).hexdigest()
        rows.append((scope, canonical, digest, node.lineno))
    return rows


def inventory(root):
    result = []
    for path in production_paths(root):
        grouped = {}
        for scope, clock, digest, line in wall_sites(path.read_text(encoding="utf-8-sig")):
            key = (scope, clock, digest)
            grouped.setdefault(key, []).append(line)
        for (scope, clock, digest), lines in sorted(grouped.items()):
            result.append({"file": path.relative_to(root).as_posix(), "scope": scope,
                           "clock": clock, "scope_sha256": digest,
                           "count": len(lines), "lines": sorted(lines)})
    return result


def signatures(entries):
    return Counter((r["file"], r["scope"], r["clock"], r["scope_sha256"], r["count"])
                   for r in entries)
