# -*- coding: utf-8 -*-
"""DRA-07: write evidence manifest with disk vs loaded hashes kept as separate keys.

Usage:
    python scripts/write_evidence_manifest.py [--out PATH] [--root PATH] [file ...]

Does not write qnight_state.json. Does not git add/commit.
Does not sample live :8082 unless CLM_SAMPLE_LOADED=1 (HTTP only, no kill/restart).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

TOOLQ_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT = TOOLQ_ROOT / "metrics" / "EVIDENCE_MANIFEST.json"
RUNTIME_API_REL = Path("bin") / "clm_librarian_api.py"

DEFAULT_SOURCES = [
    Path("bin") / "clm_lib" / "routes_write.py",
    Path("bin") / "clm_lib" / "routes_read.py",
    Path("bin") / "clm_lib" / "interactive_hold.py",
    Path("bin") / "clm_lib" / "runlock.py",
    Path("bin") / "clm_lib" / "store.py",
    Path("q_agent") / "jobs.py",
    Path("qsleep") / "controller" / "kick_qsleep.py",
    Path("qsleep") / "controller" / "queue_builder.py",
    Path("qsleep") / "ledger" / "lease_manager.py",
    Path("qsleep") / "controller" / "qwake.py",
    Path("qsleep") / "bin" / "clm_qnight_runner.py",
    Path("toolQ_UI") / "Qwen_html_20260819_council.html",
]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def file_record(path: Path, root: Path) -> dict:
    stat = path.stat()
    try:
        rel = str(path.resolve().relative_to(root.resolve())).replace("\\", "/")
    except ValueError:
        rel = str(path.resolve())
    return {
        "path": rel,
        "sha256_disk": sha256_file(path),
        "bytes": int(stat.st_size),
        "mtime": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).isoformat(),
    }


def git_state_hash(root: Path):
    """Optional dirty-tree hash. Never fail the manifest if git errors."""
    try:
        head = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        if head.returncode != 0:
            return None
        porcelain = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        diff = subprocess.run(
            ["git", "diff", "HEAD"],
            cwd=str(root),
            capture_output=True,
            timeout=30,
            check=False,
        )
        if porcelain.returncode != 0 or diff.returncode != 0:
            return None
        blob = (head.stdout.strip() + "\n" + porcelain.stdout + "\n").encode("utf-8")
        blob += diff.stdout or b""
        return hashlib.sha256(blob).hexdigest()
    except Exception:
        return None


def sample_loaded_hash():
    """Default not_sampled. Optional HTTP-only probe; never read process memory."""
    if os.environ.get("CLM_SAMPLE_LOADED") != "1":
        return "not_sampled"
    try:
        import urllib.request

        req = urllib.request.Request("http://127.0.0.1:8082/health", method="GET")
        with urllib.request.urlopen(req, timeout=2) as resp:
            body = resp.read(4096)
        try:
            data = json.loads(body.decode("utf-8", errors="replace"))
        except Exception:
            return "not_sampled"
        if not isinstance(data, dict):
            return "not_sampled"
        for key in ("sha256", "loaded_hash", "source_hash", "file_hash", "source_sha256", "runtime_source_sha256"):
            val = data.get(key)
            if isinstance(val, str) and val:
                return val
        return "not_sampled"
    except Exception:
        return "not_sampled"


def build_manifest(root: Path, sources):
    files = []
    for rel in sources:
        path = rel if rel.is_absolute() else (root / rel)
        if not path.exists() or not path.is_file():
            files.append(
                {
                    "path": str(rel).replace("\\", "/"),
                    "sha256_disk": None,
                    "bytes": None,
                    "mtime": None,
                    "missing": True,
                }
            )
            continue
        files.append(file_record(path, root))
    api = root / RUNTIME_API_REL
    runtime_disk = sha256_file(api) if api.is_file() else None
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "root": str(root),
        "files": files,
        "state_hash": git_state_hash(root),
        "runtime_api_disk_hash": runtime_disk,
        "runtime_api_loaded_hash": sample_loaded_hash(),
    }


def write_manifest(out: Path, manifest: dict) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Write DRA-07 evidence manifest")
    parser.add_argument("--root", default=str(TOOLQ_ROOT))
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    parser.add_argument("files", nargs="*", help="source files relative to --root")
    args = parser.parse_args(argv)
    root = Path(args.root)
    sources = [Path(item) for item in args.files] if args.files else list(DEFAULT_SOURCES)
    manifest = build_manifest(root, sources)
    write_manifest(Path(args.out), manifest)
    print(str(Path(args.out)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())