"""Direct QRemer test: bypass gate checks, run one cluster."""

import json
import sys
from pathlib import Path

BUILD = Path("D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/qsleep/controller")
SKILLS = Path("D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/qsleep/skills")
ROOT = Path("D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/qsleep")

# Add controller to path
sys.path.insert(0, str(BUILD))
sys.path.insert(0, str(ROOT / "ledger"))
sys.path.insert(0, str(ROOT / "schema"))

from cluster_runner import run_cluster_scope
from loop_orchestrator import loop_until_clean

# Step 1: Fetch cluster from Q backend
query = "hermes agent profile - memory management - session persistence"
ledger_dir = str(ROOT / "ledger")
runs_dir = str(ROOT / "runs")

print("=== STEP 1: Fetch cluster report ===")
scope = run_cluster_scope(query, ledger_dir, runs_dir, agent_id="comc")
cluster_id = scope["cluster_id"]
run_id = scope["run_id"]
run_dir = Path(scope["artifacts_dir"]).parent
artifacts_dir = Path(scope["artifacts_dir"])

print(f"cluster_id: {cluster_id}")
print(f"run_id: {run_id}")
print(f"run_dir: {run_dir}")

# Write machine_report.json in run_dir (loop_orchestrator needs it)
machine_report = scope["machine_report"]
(run_dir / "machine_report.json").write_text(
    json.dumps(machine_report, ensure_ascii=False, indent=2),
    encoding="utf-8",
)

# Copy raw_packet.json from artifacts/ to run_dir/
rp_src = artifacts_dir / "raw_packet.json"
rp_dst = run_dir / "raw_packet.json"
if rp_src.exists() and not rp_dst.exists():
    rp_dst.write_text(rp_src.read_text(encoding="utf-8"), encoding="utf-8")

# Print coverage info
cov = machine_report.get("coverage", {})
print(f"\nCoverage: raw={cov.get('raw_count')} distilled={cov.get('distilled_point_count')} rag={cov.get('rag_chunk_count')}")

# Print raw_packet structure
objects = scope["objects"]
for key in ("raw_turns", "distilled_points", "rag_chunks"):
    items = objects.get(key, [])
    print(f"\n{key}: {len(items)} items")
    if items:
        sample = items[0]
        print(f"  keys: {list(sample.keys())}")

# Step 2: Run loop_orchestrator (QRemer -> QDreamer1 -> QDreamer2)
print("\n=== STEP 2: Loop until clean ===")
print(f"skill_dir: {SKILLS}")
print(f"max_versions: 2 (1 round fail-safe)")

meta = loop_until_clean(str(run_dir), str(SKILLS), max_versions=2)

print(f"\n=== RESULT ===")
print(f"status: {meta.get('status')}")
print(f"cluster_id: {meta.get('cluster_id')}")
print(f"loop_count: {meta.get('loop_count')}")
print(f"stopped_reason: {meta.get('stopped_reason')}")
print(f"final_candidate: {meta.get('final_candidate')}")
print(f"latest_candidate: {meta.get('latest_candidate')}")
print(f"latest_audit: {meta.get('latest_audit')}")

# Read candidate output
candidate_path = meta.get("final_candidate") or meta.get("latest_candidate")
if candidate_path and Path(candidate_path).exists():
    candidate = json.loads(Path(candidate_path).read_text(encoding="utf-8"))
    print(f"\n=== CANDIDATE ({Path(candidate_path).name}) ===")
    print(json.dumps(candidate, ensure_ascii=False, indent=2)[:3000])

audit_path = meta.get("latest_audit")
if audit_path and Path(audit_path).exists():
    audit = json.loads(Path(audit_path).read_text(encoding="utf-8"))
    print(f"\n=== AUDIT ({Path(audit_path).name}) ===")
    print(json.dumps(audit, ensure_ascii=False, indent=2)[:2000])

print("\n=== DONE ===")
