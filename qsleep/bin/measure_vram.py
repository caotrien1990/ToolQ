"""
measure_vram.py — VRAM profiling for GGUF model serving tiers.

Quy trình:
1. Duyệt qua từng tier trong CTX_TIERS, với mỗi mức NGL từ 0 đến MAX_NGL
   (step=NGL_STEP), gọi start_llama.bat. Chờ health check.
2. Đọc nvidia-smi --query-gpu=memory.used,memory.total --format=csv
   để lấy VRAM used / total (MiB).
3. Nếu VRAM used > total * THRESHOLD -> đánh dấu tier này unstable, dừng
   NGL steps cho tier đó.
4. Ghi kết quả vào config/vram_profile.json.

Stdlib only. KHONG tự chạy; chỉ code.
"""

import csv
import json
import os
import subprocess
import sys
import time
from io import StringIO

# ---------- constants ----------
CTX_TIERS = [2048, 8192, 16384, 32768, 65536]
MAX_NGL = 99
NGL_STEP = 33  # 0, 33, 66, 99
VRAM_THRESHOLD = 0.90  # 90% = unstable
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PROFILE_PATH = os.path.join(BASE_DIR, "..", "config", "vram_profile.json")
START_SCRIPT = os.path.join(BASE_DIR, "start_llama.bat")
STOP_SCRIPT = os.path.join(BASE_DIR, "stop_llama.bat")


def read_nvidia_smi() -> dict:
    """Return {'used_mib': int, 'total_mib': int} from nvidia-smi."""
    result = subprocess.run(
        ["nvidia-smi", "--query-gpu=memory.used,memory.total", "--format=csv"],
        capture_output=True, text=True, check=True,
    )
    reader = csv.reader(StringIO(result.stdout.strip()))
    next(reader)  # header
    row = next(reader)  # first GPU
    used_str = row[0].strip().replace(" MiB", "")
    total_str = row[1].strip().replace(" MiB", "")
    return {"used_mib": int(used_str), "total_mib": int(total_str)}


def start_server(ctx: int, ngl: int, port: int = 8088) -> subprocess.Popen:
    """Launch llama-server via start_llama.bat. Return Popen handle."""
    env = os.environ.copy()
    env.update({"CTX": str(ctx), "NGL": str(ngl), "PORT": str(port)})
    proc = subprocess.Popen(
        [START_SCRIPT], env=env, shell=True,
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0,
    )
    return proc


def stop_server():
    """Stop llama-server via stop_llama.bat."""
    subprocess.run([STOP_SCRIPT], shell=True, capture_output=True)


def wait_healthy(port: int, timeout: int = 60) -> bool:
    """Wait until /v1/models returns 200. Status-only; no body read."""
    import sys as _sys
    import urllib.request
    from pathlib import Path as _DeadlinePath
    _here = str(_DeadlinePath(__file__).resolve().parent)
    if _here not in _sys.path:
        _sys.path.insert(0, _here)
    from _http_deadline import urlopen_deadline
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            probe_deadline = min(deadline, time.monotonic() + 5.0)
            with urlopen_deadline(
                f"http://127.0.0.1:{port}/v1/models", probe_deadline
            ) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(min(2.0, max(0.0, deadline - time.monotonic())))
    return False


def profile():
    results = []
    best_stable = {"ctx": 0, "ngl": 0}

    for ctx in CTX_TIERS:
        for ngl in range(0, MAX_NGL + 1, NGL_STEP):
            print(f"[measure_vram] profiling ctx={ctx} ngl={ngl} ...")
            proc = start_server(ctx, ngl)
            healthy = wait_healthy(8088)

            if not healthy:
                print(f"[measure_vram] FAIL — server not healthy ctx={ctx} ngl={ngl}")
                stop_server()
                break  # higher NGL won't work either

            mem = read_nvidia_smi()
            unstable = mem["used_mib"] > mem["total_mib"] * VRAM_THRESHOLD

            entry = {
                "ctx": ctx,
                "ngl": ngl,
                "used_mib": mem["used_mib"],
                "total_mib": mem["total_mib"],
                "unstable": unstable,
            }
            results.append(entry)

            stop_server()

            if unstable:
                print(f"[measure_vram] UNSTABLE ctx={ctx} ngl={ngl}")
                break  # stop higher NGL for this tier

            best_stable = {"ctx": ctx, "ngl": ngl}

    # build profile
    profile_data = {
        "tiers": CTX_TIERS,
        "results": results,
        "max_stable_tier": best_stable["ctx"],
        "recommended_default_tier": _recommend_default(best_stable["ctx"]),
        "recommended_ngl": best_stable["ngl"],
    }

    os.makedirs(os.path.dirname(PROFILE_PATH), exist_ok=True)
    with open(PROFILE_PATH, "w") as f:
        json.dump(profile_data, f, indent=2)

    print(f"[measure_vram] profile written to {PROFILE_PATH}")


def _recommend_default(max_stable: int) -> int:
    """Return conservative default: one tier below max stable, floor 2048."""
    for t in reversed(CTX_TIERS):
        if t < max_stable:
            return t
    return 2048


if __name__ == "__main__":
    profile()
