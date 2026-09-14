"""EVAL00(e) preparation only. Default prints runbook; never loads a model."""
from __future__ import annotations

import argparse
import json


def runbook():
    return {
        "status": "OPEN", "reason": "cho Anh mo cua so", "measurement_executed": False,
        "expected_processes": ["llama-server serving Qwen3.6-35B-A3B", "BGE-M3 server", "local reranker/sparse worker"],
        "preconditions": ["Anh explicitly opens RAM window", "all three models demonstrably loaded under representative load",
                          "retain P5 identity, no restart/kill/model load by measurement harness", "no SQL or COUNT"],
        "sample_commands": [
            "Get-CimInstance Win32_OperatingSystem | Select-Object TotalVisibleMemorySize,FreePhysicalMemory",
            "Get-CimInstance Win32_Process | Where-Object { $_.Name -match 'python|llama' } | Select-Object ProcessId,ParentProcessId,CreationDate,CommandLine,WorkingSetSize",
            "nvidia-smi --query-gpu=timestamp,memory.total,memory.used,memory.free --format=csv,noheader,nounits"],
        "sampling": {"interval_seconds": 5, "samples": 60, "window_seconds": 300},
        "thresholds": {"status": "PROPOSED_NOT_APPROVED", "min_free_ram_gib": 4,
                       "min_free_ram_fraction": 0.15, "require_no_oom": True,
                       "require_all_models_loaded": True, "require_no_sustained_paging_pressure": True},
        "acceptance": "Confirm thresholds before measurement; all samples must meet approved headroom, readiness and paging criteria.",
        "evidence": ["timestamped RAM/GPU samples", "PID+creation time+model provenance", "minimum free headroom", "load workload and policy"],
        "cold_cache_f": "OPEN: new SQLite connection or temporary file is not OS-cold evidence",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    print(json.dumps(runbook(), indent=2))