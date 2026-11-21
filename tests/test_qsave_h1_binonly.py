# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""H1 - bin-only subprocess repro matrix (QSAVE; plan S0(A)/S10(A)/(B)).

Five legs (valid / corrupt / missing / exec-failure / missing-loader-file) x
three handlers (status :3131, save :3257, SET :3447), each in a child whose
sys.path matches production (stdlib + DLLs + bin/ only), real-bind path
(import clm_librarian_api + _bind_api_globals), forward stubbed in-process -
no live :8092 I/O, fixture HOME only, never the real HOME, never /qagent_save
against the live server.

Pre-fix (QSAVE_H1_PHASE=pre, S0): 4 loader legs RED - ModuleNotFoundError
escapes ALL THREE handlers on each (the qsleep import is the FIRST statement
inside _read_provider_marker's try at :3217, before any file read - so even
the corrupt leg never reaches its corrupt bytes pre-fix). exec-failure is
the GUARD-VERIFICATION leg: unmarked RuntimeError escapes (not a flip leg).

Post-fix (QSAVE_H1_PHASE=post, S10): loader legs GREEN through the M1 seam
(missing-loader-file save/SET = designed packet via widened tuples, S1(C));
exec-failure save/SET escape MARKED (_qsave_exec_phase True). The status
handler's post-fix exec-failure / missing-loader-file outcome is the S3
bulkhead degraded-200 (S3(A) wraps :3135/:3136 in except Exception - the
more specific rule for status; recorded in the Stage-3 record).

Child protocol: one JSON line on stdout; exit 2 = HARNESS failure (bind
RuntimeError, tripwire, filter breach) - never a leg outcome.

Copy-scope deviation (recorded in Stage-3 record): the SOT tree is ~50 GB
of data/models/logs; the copy is the CODE-RELEVANT subset (all root files
except *.db*/wal/shm/*.pt/safetensors, all dirs except an explicit data
exclusion list), each copied file SHA-256-verified against SOT; the
deliberate fixture qsleep/state_io.py is the only file allowed to differ.
"""
import hashlib
import json
import os
import secrets
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
VENV_PY = ROOT / ".venv" / "Scripts" / "python.exe"
PHASE = os.environ.get("QSAVE_H1_PHASE", "post")
LEGS = ("valid", "corrupt", "missing", "exec-failure", "missing-loader-file")

MARKERS = {"backend": "api", "model": "stub-model"}
DORMANT_CFG = {"model": "stub-model", "base_url": "http://127.0.0.1:8092"}
SECRET_META = {"fingerprint": "fixture-fp"}
CORRUPT = b"{ this is not JSON \xff"

EXEC_FIXTURE = (
    '"""H1 deliberate fixture: exec fails at module load (exec-failure leg)."""\n'
    'raise RuntimeError("qsave-h1-exec-failure-fixture")\n'
)

# Data/cache dirs excluded from the copy (recorded deviation; none is on the
# loader path parents[2]/qsleep/state_io.py nor on the clm_lib import chain).
EXCLUDE_DIRS = {
    ".git", ".venv", ".venv_bge_m3", ".codex", ".orchestrator_cache",
    ".pytest_cache", ".runtime", "backups", "_orchestrator_backups",
    "Trash Bin", "laya", "logs", "chroma", "dto", "node_modules",
    "__pycache__", "archive", "_archive", "_cleanup_20260820",
    "benchmark", "benchmark_reports", "bench_p6", "metrics", "staging",
    "locks", "toolq.egg-info", "toolQ_UI", "FIX", "docs",
}
EXCLUDE_SUFFIXES = {".pyc", ".pt", ".safetensors", ".db", ".db-wal", ".db-shm",
                    ".log", ".jsonl"}


def _sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def _excluded(rel: Path) -> bool:
    if set(rel.parts) & EXCLUDE_DIRS:
        return True
    # qsleep data dirs (ledger/queue/runs hold GBs of jsonl; lease_manager.py
    # in ledger is code but is loaded via the file loader, not package import).
    if rel.parts[:2] == ("qsleep", "queue") or rel.parts[:2] == ("qsleep", "runs"):
        return True
    if rel.parts[:2] == ("qsleep", "ledger") and rel.suffix != ".py":
        return True
    if rel.suffix in EXCLUDE_SUFFIXES:
        return True
    # Live server lock files are held open by :8082 (PermissionError on copy);
    # they are not on the loader/import path. uv.lock is dependency metadata -> kept.
    if rel.name in ("librarian.db.writer.lock", "spawn.lock"):
        return True
    # sparse_index*.db and similar data files at any depth
    return rel.name.startswith(("sparse_index", "ckpt_"))


def _sot_files():
    # os.walk with top-down pruning: excluded data/cache dirs (.venv, chroma,
    # .git, qsleep/queue|runs, ...) are never descended into. rglob("*") would
    # walk the whole ~50 GB tree before filtering - measured minutes per leg.
    out = []
    for dirpath, dirnames, filenames in os.walk(ROOT):
        rel_dir = Path(dirpath).relative_to(ROOT)
        dirnames[:] = [d for d in dirnames if not _excluded(rel_dir / d)]
        for name in filenames:
            rel = rel_dir / name
            if not _excluded(rel):
                out.append(Path(dirpath) / name)
    return sorted(out)


def _build_copy(tmp_path: Path, leg: str):
    """Copy the code-relevant SOT subset; per-file SHA-256 verification;
    install the named fixture at the loader's qsleep/state_io.py path."""
    copy = tmp_path / "copy"
    files = _sot_files()
    for src in files:
        rel = src.relative_to(ROOT)
        dst = copy / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    for src in files:
        rel = src.relative_to(ROOT)
        assert _sha(copy / rel) == _sha(src), f"copy hash mismatch: {rel}"
    # The deliberate fixture (the ONLY file allowed to differ / be removed).
    fixture = copy / "qsleep" / "state_io.py"
    if leg == "missing-loader-file":
        fixture.unlink()
    elif leg == "exec-failure":
        fixture.write_text(EXEC_FIXTURE, encoding="utf-8")
    else:
        assert _sha(fixture) == _sha(ROOT / "qsleep" / "state_io.py")
    # Extra-file check (guardrail 1, A390): NO files beyond the copied SOT
    # subset + the named fixture replacement (same path, never an extra path).
    allowed = {p.relative_to(ROOT) for p in files}
    copied = {p.relative_to(copy) for p in copy.rglob("*") if p.is_file()}
    extra = copied - allowed
    assert not extra, f"extra files in copy (A390): {sorted(map(str, extra))[:10]}"
    return copy


def _fixture_home(tmp_path: Path, leg: str) -> Path:
    home = tmp_path / "home"
    led = home / "qsleep" / "ledger"
    state = home / "q_agent" / "state"
    led.mkdir(parents=True)
    state.mkdir(parents=True)
    if leg in ("valid", "exec-failure", "missing-loader-file"):
        (led / "qnight_backend.json").write_text(json.dumps(MARKERS), encoding="utf-8")
        (led / "qgen_backend.json").write_text(json.dumps(MARKERS), encoding="utf-8")
        (state / "config.qsleep.json").write_text(json.dumps(DORMANT_CFG), encoding="utf-8")
        (state / "ltnai.qsleep.secret.meta.json").write_text(json.dumps(SECRET_META), encoding="utf-8")
    elif leg == "corrupt":
        (led / "qnight_backend.json").write_bytes(CORRUPT)
        (state / "config.qsleep.json").write_bytes(CORRUPT)
    # missing: nothing written.
    return home


def _run_child(tmp_path: Path, leg: str):
    copy = _build_copy(tmp_path, leg)
    home = _fixture_home(tmp_path, leg)
    token = secrets.token_urlsafe(32)
    env = {k: v for k, v in os.environ.items()
           if k not in ("PYTHONPATH", "CLM_LIBRARIAN_DB")}
    env.update({
        "PYTHONIOENCODING": "utf-8",
        "CLAUDE_MEM_HOME": str(home),
        "CLM_QAGENT_CONTROL_ENABLED": "1",
        "CLM_QAGENT_CONTROL_TOKEN": token,
        "QSAVE_H1_SOT_ROOT": str(ROOT),
    })
    bootstrap = Path(__file__).resolve().parent / "qsave_h1_bootstrap.py"
    proc = subprocess.run(
        [str(VENV_PY), str(bootstrap), "--leg", leg, "--phase", PHASE,
         "--home", str(home), "--copy", str(copy)],
        cwd=str(copy / "bin"), env=env, capture_output=True, text=True, timeout=120)
    assert proc.returncode != 2, f"HARNESS failure ({leg}): {proc.stdout[-800:]} {proc.stderr[-800:]}"
    assert proc.returncode == 0, f"child crash ({leg}) rc={proc.returncode}: {proc.stderr[-1500:]}"
    out = json.loads(proc.stdout.strip().splitlines()[-1])
    return {r["handler"]: r for r in out["results"]}, out


def _is_mnf(r):
    return r["outcome"] == "escaped" and r["exc_type"] == "ModuleNotFoundError" \
        and "qsleep" in r["exc_msg"]


@pytest.mark.parametrize("leg", LEGS)
def test_h1_leg(tmp_path, leg):
    results, out = _run_child(tmp_path, leg)
    st, sv, se = results["status"], results["save"], results["set"]
    assert out["effective_home"].startswith(str(tmp_path))
    if PHASE not in ("pre", "post"):
        pytest.fail(f"QSAVE_H1_PHASE must be pre|post, got {PHASE!r} (harness setup, not a leg)")

    if PHASE == "pre":
        if leg in ("valid", "corrupt", "missing", "missing-loader-file"):
            # RED x4: the qsleep import (:3217 / :3110) is the first statement
            # in the try, BEFORE any file read - ModuleNotFoundError escapes
            # all three handlers on every loader leg, corrupt bytes included.
            assert _is_mnf(st) and _is_mnf(sv) and _is_mnf(se), results
        elif leg == "exec-failure":
            # GUARD-VERIFICATION: the unmarked exception escapes (no marker yet).
            # Bin-only child: pre-fix `from qsleep.state_io import` cannot resolve
            # `qsleep` on the filtered sys.path (positive control above), so the
            # escape is ModuleNotFoundError at package resolution - the state_io.py
            # exec fixture is reachable ONLY post-fix via the file loader
            # (`_state_io()` -> `_load_qsleep_module`). Plan S1(C) criterion is
            # "unmarked exception escapes", not a specific exc_type/message
            # (draft over-specified RuntimeError); post-fix assertions stay strict.
            for r in (st, sv, se):
                assert r["outcome"] == "escaped", r
                assert r["marked"] is False, r
        return

    # ---- post-fix (S10) ----
    if leg == "valid":
        assert st["outcome"] == "returned" and st["packet"].get("ok") is True, st
        # Bulkhead-masking detector (S1(C), draft 4.1(b)): dormant keys PRESENT,
        # dormant_state_unknown ABSENT.
        assert st["packet"].get("has_dormant_saved_config") is True, st
        assert st["packet"].get("dormant_unreadable") is False, st
        assert "dormant_state_unknown" not in st["packet"], st
        assert sv["outcome"] == "returned" and sv["packet"].get("ok") is True, sv
        assert se["outcome"] == "returned" and se["packet"].get("ok") is True, se
    elif leg == "missing":
        assert st["outcome"] == "returned" and st["packet"].get("ok") is True, st
        assert st["packet"].get("has_dormant_saved_config") is False, st
        assert st["packet"].get("dormant_unreadable") is False, st
        # Missing markers: reader FN -> {} (D-4), publish proceeds -> ok:true.
        assert sv["outcome"] == "returned" and sv["packet"].get("ok") is True, sv
        assert se["outcome"] == "returned" and se["packet"].get("ok") is True, se
    elif leg == "corrupt":
        assert st["outcome"] == "returned" and st["packet"].get("ok") is True, st
        assert st["packet"].get("dormant_unreadable") is True, st
        assert st["packet"].get("has_dormant_saved_config") is True, st
        # Corrupt marker read raises ValueError -> designed packet (S1(C)
        # "missing-marker leg" closing sentence reads as this corrupt leg).
        for r in (sv, se):
            assert r["outcome"] == "returned", r
            assert r["packet"].get("error_name") == "PROVIDER_MARKER_ERROR", r
    elif leg == "missing-loader-file":
        # Existence-check ImportError is UNMARKED (resolution-phase, not
        # exec-phase) -> designed packet on save/SET via the widened tuples;
        # status: ImportError escapes _dormant_provider_state into :3136 and
        # the S3 bulkhead absorbs it -> degraded-200, dormant keys absent.
        assert st["outcome"] == "returned" and st["packet"].get("ok") is True, st
        assert st["packet"].get("dormant_state_unknown") is True, st
        assert "has_dormant_saved_config" not in st["packet"], st
        assert "dormant_unreadable" not in st["packet"], st
        for r in (sv, se):
            assert r["outcome"] == "returned", r
            assert r["packet"].get("error_name") == "PROVIDER_MARKER_ERROR", r
    elif leg == "exec-failure":
        # save/SET: same exception escapes, now MARKED (canonical N4-T1).
        for r in (sv, se):
            assert r["outcome"] == "escaped", r
            assert r["exc_type"] == "RuntimeError", r
            assert "qsave-h1-exec-failure-fixture" in r["exc_msg"], r
            assert r["marked"] is True, r
        # status: S3 bulkhead absorbs even the marked exception (S3(A) is the
        # more specific rule for status; recorded in the Stage-3 record).
        assert st["outcome"] == "returned" and st["packet"].get("ok") is True, st
        assert st["packet"].get("dormant_state_unknown") is True, st
        assert "has_dormant_saved_config" not in st["packet"], st
