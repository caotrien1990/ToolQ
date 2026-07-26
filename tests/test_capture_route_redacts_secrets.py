"""Q2_REDACT regression: every HTTP ingest path must redact before storing.

The /capture route used to read user_prompt / assistant_response verbatim and hardcode
`redacted = 0`, while clm_librarian_capture.redact() did the real work. A secret posted to
/capture was therefore stored in the clear and then embedded into searchable memory by
distill. This locks in that the route reuses the SAME redaction routine (not a second
implementation) and that the stored flag reflects reality.

No real credential appears here - the fixtures are obvious fakes.
"""
import importlib.util
import re
import sys
from pathlib import Path

HOME = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HOME / "bin"))

_spec = importlib.util.spec_from_file_location(
    "clm_librarian_capture", HOME / "bin" / "clm_librarian_capture.py")
capture = importlib.util.module_from_spec(_spec)
# Register before exec: the module defines @dataclass types and dataclasses resolves
# cls.__module__ through sys.modules.
sys.modules[_spec.name] = capture
_spec.loader.exec_module(capture)

ROUTES = HOME / "bin" / "clm_lib" / "routes_write.py"
FAKE_SECRETS = [
    "sk-FAKE0000000000000000000000000000000000000000000000",
    "Authorization: Bearer FAKE.token.value.not.real.0000000000",
    "password=hunter2-not-a-real-password",
]


def test_redaction_helper_is_shared_not_reimplemented():
    """The route must import capture's redact, so both paths cannot drift apart."""
    source = ROUTES.read_text(encoding="utf-8")
    assert "from clm_librarian_capture import redact as _redact_secrets" in source, (
        "routes_write.py must reuse clm_librarian_capture.redact, not define its own"
    )
    assert not re.search(r"^\s*def\s+_redact_secrets\b", source, re.M), (
        "a second local redaction implementation would drift from capture's"
    )


def test_capture_route_redacts_and_sets_the_flag():
    """Both prompt and response go through redact, and `redacted` is derived, not 0."""
    source = ROUTES.read_text(encoding="utf-8")
    assert "up, up_redacted = _redact_secrets(" in source
    assert "ar, ar_redacted = _redact_secrets(" in source
    assert "redacted_flag = 1 if (up_redacted or ar_redacted) else 0" in source, (
        "the stored redacted flag must reflect the actual redaction result"
    )


def test_every_ingest_path_redacts():
    """/capture is not the only writer: file and chunk ingest must redact too."""
    source = ROUTES.read_text(encoding="utf-8")
    # 2 in /capture + at least one file-content path + at least two chunk paths
    assert source.count("_redact_secrets(") >= 5, (
        f"only {source.count('_redact_secrets(')} redaction call sites found; an ingest "
        "path is storing text unredacted"
    )


def test_redact_actually_removes_known_secret_shapes():
    """Behavioural check on the shared helper itself, not just its call sites."""
    for fake in FAKE_SECRETS:
        text = f"here is a credential: {fake} -- end"
        cleaned, was_redacted = capture.redact(text)
        assert was_redacted is True, f"redact() did not flag: {fake[:14]}..."
        assert fake not in cleaned, f"secret survived redaction: {fake[:14]}..."


def test_redact_leaves_ordinary_text_alone():
    """A redactor that rewrites everything is as useless as one that rewrites nothing."""
    plain = "Fix the distill load path so it filters rt.deleted_at on every branch."
    cleaned, was_redacted = capture.redact(plain)
    assert cleaned == plain
    assert was_redacted is False
