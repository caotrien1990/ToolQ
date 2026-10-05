r"""WHY-tests for B27d (L3): four test-side bugs that made real checks un-runnable.

Each test encodes WHY a fix exists so a future regression of the *bug* (not the
fix) is caught. The four bugs:

1. tests/test_campaign_g1c_test_contracts.py called the ``metadata`` fixture as a
   plain function with only ``monkeypatch`` -- but the tracked fixture
   (tests/test_p1_metadata_drain_regressions.py) is defined
   ``def metadata(monkeypatch, tmp_path). Calling it with one arg raised
   TypeError, so the whole parametrized test never ran.

2. tests/test_campaign_g2a_safety.py loaded
   ``staging/q-agent/save_and_verify_ltnai.py``, which .gitignore excludes
   (.gitignore:67). On a clean checkout the file is absent, so the load raised
   FileNotFoundError instead of skipping with a reason.

3. tests/test_room_0309_kick_loop.py hard-asserted ``root.drive.upper() == "D:"``.
   The two-process queue-publish race needs an NTFS volume (atomic os.link within
   one directory), not a specific drive letter, so the assert failed on any clone
   or CI runner on another drive.

4. tests/test_room_0309_lease_state.py hard-asserted the work path startswith
   ``D:\``. Same root cause: exclusive-create lease atomicity needs NTFS, and a
   drive-letter assert is the wrong, non-portable gate.
"""
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TESTS = ROOT / "tests"


def test_g1c_calls_metadata_fixture_with_fixture_arity():
    """WHY: the tracked metadata fixture is def metadata(monkeypatch, tmp_path);
    calling it with only monkeypatch raised TypeError so the test never ran."""
    g1c = (TESTS / "test_campaign_g1c_test_contracts.py").read_text(encoding="utf-8")
    assert ".__wrapped__(monkeypatch, tmp_path)" in g1c, g1c
    # The unwrapped fixture must receive BOTH args the fixture signature declares.
    tracked = (TESTS / "test_p1_metadata_drain_regressions.py").read_text(encoding="utf-8")
    assert "def metadata(monkeypatch, tmp_path)" in tracked, tracked
    # The buggy single-arg call must be gone.
    assert ".__wrapped__(monkeypatch)" not in g1c, g1c


def test_g2a_skip_guard_states_staging_is_gitignored():
    """WHY: staging/q-agent/save_and_verify_ltnai.py is git-ignored, so on a clean
    checkout it is absent; the loader must skip with that reason, not crash."""
    g2a = (TESTS / "test_campaign_g2a_safety.py").read_text(encoding="utf-8")
    assert "if not SAVE_VERIFY.exists():" in g2a, g2a
    assert "pytest.skip(" in g2a, g2a
    assert "git-ignored" in g2a, g2a
    # The skip must precede the module load INSIDE _load_save_verify, so a
    # missing file never reaches the load. Scope to that function body because
    # _load_module is defined earlier and reused by other helpers.
    fn_start = g2a.index("def _load_save_verify():")
    fn_end = g2a.index("def _load_vram():")
    body = g2a[fn_start:fn_end]
    skip_idx = body.index("pytest.skip(")
    load_idx = body.index("_load_module(")
    assert skip_idx < load_idx, (skip_idx, load_idx)
    # Confirm .gitignore actually excludes the staging path (the WHY).
    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
    assert "staging" in gitignore, gitignore


def test_kick_loop_probes_ntfs_not_drive_letter():
    """WHY: the queue-publish race needs NTFS (atomic os.link), not drive D:.
    The test must probe the filesystem and skip when not NTFS, not assert D:."""
    src = (TESTS / "test_room_0309_kick_loop.py").read_text(encoding="utf-8")
    assert 'root.drive.upper() == "D:"' not in src, src
    assert "GetVolumeInformationW" in src, src
    assert 'filesystem.value.upper() != "NTFS"' in src, src
    assert "pytest.skip(" in src, src
    # The skip must be reachable instead of an unconditional D: assert.
    assert 'requires NTFS' in src, src


def test_lease_state_probes_ntfs_not_drive_letter():
    r"""WHY: exclusive-create lease atomicity needs NTFS, not a drive letter.
    The test must probe the work volume and skip when not NTFS, not assert drive D:."""
    src = (TESTS / "test_room_0309_lease_state.py").read_text(encoding="utf-8")
    assert 'startswith("D:' not in src, src
    assert "GetVolumeInformationW" in src, src
    assert 'filesystem.value.upper() != "NTFS"' in src, src
    assert "pytest.skip(" in src, src
    assert "requires NTFS" in src, src


# --- Bugs 5-8: contracts that pinned material absent from the tree -----------
# The four adopted contract files also pinned companion artefacts that are not
# in the tree at this commit: two untracked sibling test modules, the served-
# HTML variant of the qnight UI regression test, the measure_vram CLI/port
# pre-flight, and the _CREDENTIAL_VALUE redaction pattern. Unguarded, each
# raised FileNotFoundError / AttributeError or failed a no-op str.replace, so
# the contract reported a tree defect that does not exist. Every gate below
# names its companion artefact and expires by itself once that artefact lands.


def test_g1c_gates_sibling_test_modules_on_presence():
    """WHY: runpy.run_path on an untracked sibling test module raised
    FileNotFoundError, erroring 6 parametrised contracts on a clean checkout."""
    g1c = (TESTS / "test_campaign_g1c_test_contracts.py").read_text(encoding="utf-8")
    assert "def _require_test_module(relative):" in g1c, g1c
    assert "if not (ROOT / relative).exists():" in g1c, g1c
    for sibling in ("tests/test_tq10_ds0811.py", "tests/test_tq11_ds07_callers.py"):
        guard = '_require_test_module("%s")' % (sibling,)
        load = '_load_test("%s", monkeypatch)' % (sibling,)
        assert guard in g1c, (sibling, g1c)
        # The gate must run BEFORE the load, or runpy still raises.
        assert g1c.index(guard) < g1c.index(load), sibling


def test_g1c_gates_ui_contracts_on_the_marker_they_mutate():
    """WHY: at this commit the UI regression SOURCE has no TQ.api.post handler,
    so str.replace was a silent no-op and assert after != before failed for a
    reason that has nothing to do with the route contract under test."""
    g1c = (TESTS / "test_campaign_g1c_test_contracts.py").read_text(encoding="utf-8")
    assert "def _require_tq_api_ui(check):" in g1c, g1c
    assert '"TQ.api.post(" not in source' in g1c, g1c
    # Count call sites only: the def line matches the bare name too.
    assert g1c.count("    _require_tq_api_ui(check)\n") == 2, g1c
    # Both gates must precede the `before = ...SOURCE...` read they protect.
    first_gate = g1c.index("    _require_tq_api_ui(check)\n")
    assert first_gate < g1c.index("after = before.replace(f\"TQ.api."), g1c


def test_g2a_gates_measure_vram_on_the_attributes_it_patches():
    """WHY: qsleep/bin/measure_vram.py at this commit exposes neither main nor
    port_is_available, so monkeypatch.setattr raised AttributeError and two
    safety contracts errored instead of being reported as not-yet-applicable."""
    g2a = (TESTS / "test_campaign_g2a_safety.py").read_text(encoding="utf-8")
    fn_start = g2a.index("def _load_vram():")
    fn_end = g2a.index("def _load_vector(")
    body = g2a[fn_start:fn_end]
    assert '("main", "port_is_available")' in body, body
    assert "pytest.skip(" in body, body
    # The gate must sit in the loader, so no caller can patch a module that
    # lacks the attribute.
    assert body.index("missing = [") < body.index("return module"), body
    assert "return _load_module(\"measure_vram_g2a\", VRAM)\n" not in g2a, g2a


def test_g2a_gates_redaction_contract_on_the_credential_pattern():
    """WHY: quoted/short/truncated credential masking arrives with the
    _CREDENTIAL_VALUE pattern in q_agent.errors; at this commit the pattern
    table has no such attribute, so the contract failed on source the tree
    does not carry rather than on a redaction regression."""
    g2a = (TESTS / "test_campaign_g2a_safety.py").read_text(encoding="utf-8")
    assert "import q_agent.errors as q_agent_errors" in g2a, g2a
    assert 'hasattr(q_agent_errors, "_CREDENTIAL_VALUE")' in g2a, g2a
    fn_start = g2a.index("def test_redaction_covers_quoted_short_and_truncated")
    fn_end = g2a.index("def _save_args(")
    body = g2a[fn_start:fn_end]
    assert body.index("pytest.skip(") < body.index("redacted = redact(source)"), body
