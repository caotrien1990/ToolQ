import os
import sys
from pathlib import Path

# STT-8: prefer CLAUDE_MEM_HOME; else infer ToolQ root from this file (bin/<f> -> root)
# instead of silently defaulting to the legacy C-root Path.home()/.claude-mem.
_env_home = os.environ.get("CLAUDE_MEM_HOME")
if _env_home:
    home = Path(_env_home)
else:
    home = Path(__file__).resolve().parent.parent
    print(f"WARNING: CLAUDE_MEM_HOME not set; using script-derived root {home}", file=sys.stderr)
p = home / "staging" / "q-hardening" / "phase2_phase3_verify" / "reports" / "COMC1_BATCH_B_FIX_VERIFY.md"
os.makedirs(os.path.dirname(p), exist_ok=True)
lines = []
lines.append("# COMC1 Batch B Fix Verify Report")