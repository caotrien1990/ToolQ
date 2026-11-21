"""WHY: asynchronous controls need execution tests beyond string contract assertions."""
import subprocess
from pathlib import Path


def test_provider_ui_runs_against_delayed_and_failing_http():
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        ["node", str(root / "tests/ui_provider_control.test.cjs"),
         str(root / "toolQ_UI/Qwen_html_20260819_council.html")],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
