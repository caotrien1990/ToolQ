"""Q4_ENTROPY_LAYER regression: deny-list alone leaks unknown token shapes.

The Q-2 SECRET_PATTERNS list in clm_librarian_capture.py is a regex deny-list.
Any vendor token whose shape isn't enumerated slips through unredacted. Q-4
adds a SECOND layer (not a replacement): runs of >=20 chars with Shannon
entropy > 3.5 bits/char that sit within 40 chars of a credential-ish word
(key|token|secret|bearer|authorization|password|api) are redacted and the
matched pattern name ("entropy_high" or the pattern id) is reported, never
the matched value.

No real credential appears here - the fixtures are obvious fakes.
"""
from __future__ import annotations

import importlib.util
import math
import re
import sys
from pathlib import Path


# This checkout, never a fixed live path: a clone gate must import the clone.
HOME = Path(__file__).resolve().parents[1]
BIN = HOME / "bin"
sys.path.insert(0, str(BIN))


def _load_capture():
    spec = importlib.util.spec_from_file_location(
        "clm_librarian_capture_q4", BIN / "clm_librarian_capture.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


capture = _load_capture()


# ---------------------------------------------------------------------------
# (a) Entropy layer catches a Bearer/JWT-like token near a credential word
#     even when NO explicit pattern matches.
# ---------------------------------------------------------------------------

def test_entropy_layer_redacts_high_entropy_run_near_credential_word():
    # 24 char fake "JWT-like" run with high entropy, sitting 5 chars after
    # the word "token" so it falls inside the 40-char proximity window.
    # Crucially: no "sk-" prefix, no "Bearer" prefix, no "eyJ" JWT header,
    # so none of SECRET_PATTERNS would match. The deny-list would have
    # stored this in the clear before Q-4.
    fake_token = "Qm7vF2xK9pL3nT8wR5yA1cZ4"  # 24 chars, base62, high entropy
    assert len(fake_token) >= capture.ENTROPY_MIN_LEN
    assert capture._shannon_entropy(fake_token) > capture.ENTROPY_MIN_BITS

    text = f"my token is {fake_token} end"
    cleaned, was_redacted = capture.redact(text)

    assert was_redacted is True, "entropy layer must flag this run"
    assert fake_token not in cleaned, (
        f"high-entropy run leaked past entropy layer: {cleaned!r}"
    )
    assert "[REDACTED_SECRET]" in cleaned, (
        f"expected [REDACTED_SECRET] marker, got: {cleaned!r}"
    )


def test_entropy_layer_redacts_unknown_vendor_token_shape():
    # A made-up shape: VND-xxxx-xxxx... with no leading vendor keyword
    # that SECRET_PATTERNS knows about, but right after "api_key".
    fake = "VND" + "9aB2cD3eF4gH5iJ6kL7mN8pQ"  # 27 chars, base62
    text = f"config api_key={fake} more text"
    cleaned, was_redacted = capture.redact(text)
    # The api_key=... pattern in SECRET_PATTERNS already matches here, so
    # redaction happens. The point of THIS test is that the entropy layer
    # ALSO would have caught it if the patterns above were missing. We
    # confirm by constructing a variant where the value sits >40 chars
    # from any cred word (so no regex matches), but a SEPARATE cred word
    # sits >40 chars after it, triggering the entropy pass.
    far_text = (
        "lorem ipsum " * 3
        + fake
        + " " * 5
        + "bearer fake"
    )
    cleaned2, changed2 = capture.redact(far_text)
    # The first fake sits >40 chars from the trailing "api_key" so the
    # deny-list regex `api_key=...` does NOT match (no `=` adjacent).
    # The entropy layer must catch it on its own.
    assert changed2 is True
    assert fake not in cleaned2, (
        f"entropy layer missed an unknown vendor shape: {cleaned2!r}"
    )


# ---------------------------------------------------------------------------
# (b) False-positive guard: high-entropy-looking text that is NOT near a
#     credential word must NOT be redacted.
# ---------------------------------------------------------------------------

def test_entropy_layer_does_not_redact_high_entropy_run_far_from_cred_word():
    # Same kind of high-entropy run, but placed far from any credential word.
    fake_blob = "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8S9t0"  # 40 chars
    assert capture._shannon_entropy(fake_blob) > capture.ENTROPY_MIN_BITS
    # Place it > ENTROPY_PROXIMITY chars from any cred word. We achieve
    # that by using a long filler of normal prose.
    filler = ("Lorem ipsum dolor sit amet consectetur adipiscing elit. "
              "Sed do eiusmod tempor incididunt ut labore et dolore magna. ")
    text = filler + fake_blob + filler
    cleaned, was_redacted = capture.redact(text)
    assert was_redacted is False, (
        f"entropy layer over-redacted benign text: {cleaned!r}"
    )
    assert cleaned == text


def test_entropy_layer_does_not_redact_base64_image_blob_without_cred_word():
    # base64 image blob: high entropy, no cred word nearby. The user's
    # brief explicitly calls this case out: "a base64 image blob NOT near
    # a cred word" must NOT be over-redacted.
    blob = (
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk"
        "YAAAAAYAAjCB0C8AAAAASUVORK5CYII="
    )
    text = f"image data follows: {blob} and that was the picture."
    cleaned, was_redacted = capture.redact(text)
    assert was_redacted is False
    assert cleaned == text


def test_entropy_layer_threshold_is_real():
    # Sanity: 3.5 bits/char threshold actually discriminates. A 30-char
    # run of "aaaaaaaa..." has 0 entropy; 30 chars of mixed alnum has
    # > 4 bits. Verify the helper is wired correctly so the tests above
    # are not vacuous.
    assert capture._shannon_entropy("a" * 30) == 0.0
    mixed = "aB3xZ9pL2qR7mK4nT8wY5vA1cF6"  # 28 chars, mixed case+digit
    assert capture._shannon_entropy(mixed) > 3.5


# ---------------------------------------------------------------------------
# (c) The audit log records the matched pattern name, not the value.
# ---------------------------------------------------------------------------

def test_redact_with_patterns_reports_entropy_pattern_id():
    fake_token = "Qm7vF2xK9pL3nT8wR5yA1cZ4"
    text = f"my token is {fake_token} end"
    cleaned, changed, matched = capture.redact_with_patterns(text)
    assert changed is True
    assert "entropy_high" in matched, (
        f"expected 'entropy_high' in matched names, got: {matched!r}"
    )
    # The value MUST NOT appear in the matched list.
    assert fake_token not in matched
    assert fake_token not in cleaned


def test_redact_with_patterns_reports_known_pattern_id():
    text = "Authorization: Bearer FAKE.not.a.real.token.value.0000000"
    cleaned, changed, matched = capture.redact_with_patterns(text)
    assert changed is True
    # No entropy layer should fire here: the value is matched by a
    # SECRET_PATTERNS rule first and replaced before the entropy pass.
    # Matched names should include the pattern id but NOT the value.
    assert matched, "expected at least one pattern name recorded"
    for name in matched:
        assert "FAKE" not in name
        assert "." not in name or name == "entropy_high", (
            f"pattern name looks like it contains a value fragment: {name!r}"
        )


def test_redact_with_patterns_records_nothing_for_clean_text():
    text = "Plain text with no secrets at all, just some words."
    cleaned, changed, matched = capture.redact_with_patterns(text)
    assert changed is False
    assert matched == []
    assert cleaned == text


# ---------------------------------------------------------------------------
# Contract: patterns above are untouched. This guards the
# "do not remove the patterns" constraint.
# ---------------------------------------------------------------------------

def test_existing_secret_patterns_still_match():
    # sk-or-v1 prefix - the original Q-2 case.
    text = "key= sk-or-v1-ABCDEFGHIJKLMNOPQRSTUVWXYZ123456 done"
    cleaned, changed = capture.redact(text)
    assert changed is True
    assert "sk-or-v1-ABCDEFGHIJKLMNOPQRSTUVWXYZ123456" not in cleaned
    # Authorization: Bearer form.
    text2 = "Authorization: Bearer FAKE.token.value.not.real.0000000000"
    cleaned2, changed2 = capture.redact(text2)
    assert changed2 is True
    assert "FAKE.token.value" not in cleaned2
