"""Guard-ordering sentinel: verify resolve_backend() rejects cloud BEFORE _read_pipeline_config() probes :8088.

Run: python -m pytest tests/test_guard_ordering_sentinel.py -v

All 4 cases must show network_probes == 0 (guard fires before config reads).
"""
import json, os, sys, types, tempfile, shutil
from pathlib import Path
from unittest.mock import patch, MagicMock
import pytest

# -- paths --
ROOT = Path(__file__).resolve().parent.parent
BIN  = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

import clm_lib.backend_guard as bg

# -- fixtures --
@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """Remove cloud env vars that might leak between tests."""
    for k in list(os.environ):
        if k.startswith("CLM_") or k.startswith("QSLEEP_"):
            monkeypatch.delenv(k, raising=False)

@pytest.fixture
def tmp_ledger(tmp_path):
    """Provide a clean temp ledger dir (no cloud flag)."""
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    return ledger

# -- helpers --
def _call_resolve_distill_env(tmp_ledger, monkeypatch, env_overrides=None):
    """Call _resolve_distill_env with a controlled ledger and config path.
    Returns (probe_count_dict, read_count_dict).
    """
    # Patch ledger_dir to use our tmp_ledger
    monkeypatch.setattr(bg, "ledger_dir", lambda **kw: tmp_ledger)

    # Patch _resolve_local_model_provenance to count probes
    probe_count = {"n": 0}
    def _counting_probe():
        probe_count["n"] += 1
        raise RuntimeError("SHOULD NOT REACH: network probe fired before guard")

    # Patch _read_pipeline_config to count calls (should NOT be called for cloud-reject cases)
    read_count = {"n": 0}
    def _counting_read(target, persist_migration=False):
        read_count["n"] += 1
        return {"backend": "local", "model": "audit-model", "thinking": "off"}

    # Import the target function
    sys.path.insert(0, str(ROOT / "qsleep" / "bin"))
    import clm_qnight_runner as qnr

    monkeypatch.setattr(qnr, "LEDGER", tmp_ledger)
    monkeypatch.setattr(qnr, "_read_pipeline_config", _counting_read)
    monkeypatch.setattr(qnr, "_resolve_local_model_provenance", _counting_probe)

    if env_overrides:
        for k, v in env_overrides.items():
            monkeypatch.setenv(k, v)

    return probe_count, read_count

# -- tests --

def test_local_control_no_probe(tmp_ledger, monkeypatch):
    """Case 1: Local control -- no cloud flag, no cloud signals.
    Guard passes (local), config reads proceed normally.
    Network probes to :8088 must be 0 (guard did not need to reject).
    """
    probe_count, read_count = _call_resolve_distill_env(tmp_ledger, monkeypatch)

    import clm_qnight_runner as qnr
    env, backend, model = qnr._resolve_distill_env()

    assert backend == "local"
    assert probe_count["n"] == 0, f"Network probe fired {probe_count['n']}x -- should be 0"
    assert read_count["n"] == 2, f"Config reads: expected 2, got {read_count['n']}"


def test_cloud_flag_reject_before_probe(tmp_ledger, monkeypatch):
    """Case 2: Cloud flag SET -- guard raises CloudNotAllowed BEFORE config reads.
    Network probes to :8088 must be 0.
    """
    # Create cloud flag file
    (tmp_ledger / "qbackend_cloud.flag").write_text("")

    probe_count, read_count = _call_resolve_distill_env(tmp_ledger, monkeypatch)

    import clm_qnight_runner as qnr
    with pytest.raises(bg.CloudNotAllowedForPipeline):
        qnr._resolve_distill_env()

    assert probe_count["n"] == 0, f"Network probe fired {probe_count['n']}x -- guard should reject BEFORE probes"
    assert read_count["n"] == 0, f"Config reads: expected 0, got {read_count['n']} -- guard should reject BEFORE config reads"


def test_ledger_api_reject_before_probe(tmp_ledger, monkeypatch):
    """Case 3: Ledger backend = 'api' (cloud) -- guard rejects BEFORE config reads.
    Network probes to :8088 must be 0.
    """
    # Write ledger file with cloud backend
    (tmp_ledger / "qnight_backend.json").write_text(json.dumps({"backend": "api", "model": "claude-opus"}))

    probe_count, read_count = _call_resolve_distill_env(tmp_ledger, monkeypatch)

    import clm_qnight_runner as qnr
    with pytest.raises(bg.CloudNotAllowedForPipeline):
        qnr._resolve_distill_env()

    assert probe_count["n"] == 0, f"Network probe fired {probe_count['n']}x -- guard should reject BEFORE probes"
    assert read_count["n"] == 0, f"Config reads: expected 0, got {read_count['n']} -- guard should reject BEFORE config reads"


def test_cloud_model_url_reject_before_probe(tmp_ledger, monkeypatch):
    """Case 4: Env URL points to :8090 (cloud gateway) -- guard rejects BEFORE config reads.
    Network probes to :8088 must be 0.
    """
    env_overrides = {"QSLEEP_MODEL_URL": "http://10.0.0.1:8090/v1/chat/completions"}
    probe_count, read_count = _call_resolve_distill_env(tmp_ledger, monkeypatch, env_overrides)

    import clm_qnight_runner as qnr
    with pytest.raises(bg.CloudNotAllowedForPipeline):
        qnr._resolve_distill_env()

    assert probe_count["n"] == 0, f"Network probe fired {probe_count['n']}x -- guard should reject BEFORE probes"
    assert read_count["n"] == 0, f"Config reads: expected 0, got {read_count['n']} -- guard should reject BEFORE config reads"
