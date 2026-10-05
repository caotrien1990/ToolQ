"""Explicitly opted-in VRAM profiling for a caller-owned GGUF server.

The module is inert on import and the CLI does nothing unless --benchmark is
passed with an executable, model, local port, and a new output path. The old
module called profile() at import-as-script and drove the SHARED
start_llama.bat / stop_llama.bat, so merely running the file killed whatever
llama-server the machine was already serving and overwrote
config/vram_profile.json.

Quy trinh (algorithm unchanged):
1. For each tier in ctx_tiers, for each NGL step, start the CALLER-SUPPLIED
   server on the caller-supplied port and wait for /v1/models.
2. Read nvidia-smi --query-gpu=memory.used,memory.total for used/total MiB.
3. used > total * VRAM_THRESHOLD marks the tier unstable and stops its NGL
   steps; an unhealthy server stops them too, a higher NGL cannot help.
4. Write the result ONCE to the caller's --output, never to PROFILE_PATH.

Stdlib only. Starts nothing of its own.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import socket
import subprocess
import time
from io import StringIO
from pathlib import Path
from typing import Iterable

CTX_TIERS = [2048, 8192, 16384, 32768, 65536]
MAX_NGL = 99
NGL_STEP = 33
VRAM_THRESHOLD = 0.90
PROFILE_PATH = Path(__file__).resolve().parents[1] / "config" / "vram_profile.json"


def read_nvidia_smi() -> dict[str, int]:
    """Return {'used_mib': int, 'total_mib': int} from nvidia-smi."""
    result = subprocess.run(
        ["nvidia-smi", "--query-gpu=memory.used,memory.total", "--format=csv"],
        capture_output=True, text=True, check=True, timeout=15,
    )
    reader = csv.reader(StringIO(result.stdout.strip()))
    next(reader)
    row = next(reader)
    used_str = row[0].strip().replace(" MiB", "")
    total_str = row[1].strip().replace(" MiB", "")
    return {"used_mib": int(used_str), "total_mib": int(total_str)}


def port_is_available(port: int) -> bool:
    """Return whether the requested loopback port can be bound right now."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def start_server(executable: Path, model: Path, ctx: int, ngl: int, port: int) -> subprocess.Popen:
    """Launch only the explicitly supplied server executable; never a shared script."""
    return subprocess.Popen(
        [str(executable), "--model", str(model), "--ctx-size", str(ctx),
         "--n-gpu-layers", str(ngl), "--host", "127.0.0.1", "--port", str(port)],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0,
    )


def stop_owned_server(proc: subprocess.Popen) -> None:
    """Stop only the process handle created by this profiling invocation."""
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def wait_healthy(port: int, timeout: int = 60, *, proc: subprocess.Popen | None = None) -> bool:
    """Wait until the owned server's /v1/models endpoint returns 200."""
    import sys as _sys
    from pathlib import Path as _DeadlinePath

    here = str(_DeadlinePath(__file__).resolve().parent)
    if here not in _sys.path:
        _sys.path.insert(0, here)
    from _http_deadline import urlopen_deadline

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            return False
        try:
            probe_deadline = min(deadline, time.monotonic() + 5.0)
            with urlopen_deadline(f"http://127.0.0.1:{port}/v1/models", probe_deadline) as response:
                if response.status == 200 and (proc is None or proc.poll() is None):
                    return True
        except Exception:
            pass
        time.sleep(min(2.0, max(0.0, deadline - time.monotonic())))
    return False


def _validate_benchmark_inputs(executable: Path, model: Path, port: int, output: Path) -> None:
    if not executable.is_file():
        raise FileNotFoundError(f"server executable does not exist: {executable}")
    if not model.is_file():
        raise FileNotFoundError(f"model does not exist: {model}")
    if not 1 <= port <= 65535:
        raise ValueError("port must be between 1 and 65535")
    if output.resolve() == PROFILE_PATH.resolve():
        raise ValueError("--output must not overwrite the canonical vram profile")


def profile(*, executable: Path, model: Path, port: int, output: Path,
            ctx_tiers: Iterable[int] = CTX_TIERS,
            ngl_values: Iterable[int] = range(0, MAX_NGL + 1, NGL_STEP)) -> dict[str, object]:
    """Run an explicit benchmark and write its result once to an exclusive output."""
    _validate_benchmark_inputs(executable, model, port, output)
    if not port_is_available(port):
        raise RuntimeError(f"refusing occupied port: {port}")

    # Reserve the caller-selected result before any owned process can start.
    with output.open("x", encoding="utf-8") as output_file:
        results: list[dict[str, int | bool]] = []
        best_stable = {"ctx": 0, "ngl": 0}
        tiers = list(ctx_tiers)
        ngls = list(ngl_values)

        for ctx in tiers:
            for ngl in ngls:
                if not port_is_available(port):
                    raise RuntimeError(f"refusing occupied port: {port}")
                print(f"[measure_vram] profiling ctx={ctx} ngl={ngl} ...")
                proc = start_server(executable, model, ctx, ngl, port)
                healthy = False
                unstable = False
                try:
                    healthy = proc.poll() is None and wait_healthy(port, proc=proc)
                    healthy = healthy and proc.poll() is None
                    if not healthy:
                        print(f"[measure_vram] FAIL — server not healthy ctx={ctx} ngl={ngl}")
                        break  # a higher NGL on this tier cannot work either

                    mem = read_nvidia_smi()
                    unstable = mem["used_mib"] > mem["total_mib"] * VRAM_THRESHOLD
                    results.append({
                        "ctx": ctx,
                        "ngl": ngl,
                        "used_mib": mem["used_mib"],
                        "total_mib": mem["total_mib"],
                        "unstable": unstable,
                    })
                finally:
                    stop_owned_server(proc)

                if unstable:
                    print(f"[measure_vram] UNSTABLE ctx={ctx} ngl={ngl}")
                    break  # stop higher NGL for this tier
                best_stable = {"ctx": ctx, "ngl": ngl}

        profile_data = {
            "tiers": tiers,
            "results": results,
            "max_stable_tier": best_stable["ctx"],
            "recommended_default_tier": _recommend_default(best_stable["ctx"]),
            "recommended_ngl": best_stable["ngl"],
        }
        json.dump(profile_data, output_file, indent=2)
        output_file.write("\n")

    print(f"[measure_vram] profile written to {output}")
    return profile_data


def _recommend_default(max_stable: int) -> int:
    """Return conservative default: one tier below max stable, floor 2048."""
    for tier in reversed(CTX_TIERS):
        if tier < max_stable:
            return tier
    return 2048


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Explicit, isolated GGUF VRAM benchmark")
    parser.add_argument("--benchmark", action="store_true",
                        help="Run the benchmark; without this flag the command is inert")
    parser.add_argument("--executable", type=Path, help="Owned server executable to launch")
    parser.add_argument("--model", type=Path, help="Model file for the owned server")
    parser.add_argument("--port", type=int, help="Unused loopback port reserved for the owned server")
    parser.add_argument("--output", type=Path, help="New, caller-selected result path")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not args.benchmark:
        return 0
    if None in (args.executable, args.model, args.port, args.output):
        raise ValueError("--benchmark requires --executable, --model, --port, and --output")
    profile(executable=args.executable.expanduser(), model=args.model.expanduser(),
            port=args.port, output=args.output.expanduser())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
