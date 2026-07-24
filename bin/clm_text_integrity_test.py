#!/usr/bin/env python3
"""Tests for Q text integrity helpers."""

from __future__ import annotations

import unittest

from clm_text_integrity import (
    audit_envelope,
    duplicate_findings,
    integrity_findings,
    looks_like_mojibake,
    low_signal_findings,
    validate_text_integrity,
    vector_integrity_eligible,
)


class TextIntegrityTest(unittest.TestCase):
    def test_vietnamese_path_command_roundtrip_is_ok(self) -> None:
        text = "chưa chính xác D:\\0. TRIEN\\file.ps1 PowerShell ConvertTo-Json -Depth 20"
        result = validate_text_integrity(text)
        self.assertTrue(result.ok, result.issues)

    def test_mojibake_is_detected(self) -> None:
        text = "chÆ°a chÃ­nh xÃ¡c"
        result = validate_text_integrity(text)
        self.assertFalse(result.ok)
        self.assertIn("mojibake_suspected", result.issues)
        self.assertTrue(looks_like_mojibake(text))

    def test_obvious_mojibake_patterns_still_detected(self) -> None:
        # STT-45/STT-12: classic UTF-8-as-Latin1 garble must still trip.
        for text in ("chÃ­nh", "chÆ°a", "xÃ¡c", "chÃƒÂ­nh", "chÃ†Â°a"):
            with self.subTest(text=text):
                self.assertTrue(looks_like_mojibake(text), text)

    def test_replacement_char_is_mojibake(self) -> None:
        self.assertTrue(looks_like_mojibake("bad � byte"))

    def test_valid_latin1ish_words_are_not_false_positives(self) -> None:
        # STT-45/STT-12: accented Latin lead chars followed by ASCII letters are
        # legitimate (not mojibake) and must NOT be flagged.
        for text in ("Æther", "Ægir", "Ägir", "Ångström", "Æon", "naïve café", "Über Ångström"):
            with self.subTest(text=text):
                self.assertFalse(looks_like_mojibake(text), text)
                self.assertTrue(validate_text_integrity(text).ok, text)

    def test_clean_vietnamese_is_not_flagged(self) -> None:
        self.assertFalse(looks_like_mojibake("đồng ý, chính xác, chưa ổn định"))

    def test_lone_surrogate_fails_roundtrip_but_valid_emoji_passes(self) -> None:
        # STT-14: a lone surrogate cannot be encoded as normal UTF-8 and must
        # be quarantined, while valid non-BMP Unicode such as emoji is fine.
        bad = validate_text_integrity("bad lone surrogate \ud800")
        self.assertFalse(bad.ok)
        self.assertIn("utf8_roundtrip_failed", bad.issues)
        self.assertIn("base64_roundtrip_failed", bad.issues)

        good = validate_text_integrity("valid emoji 😀 and tiếng Việt")
        self.assertTrue(good.ok, good.issues)

    def test_corruption_becomes_structured_quarantine_finding(self) -> None:
        findings = integrity_findings("chÆ°a chÃ­nh xÃ¡c", field="assistant_response", object_id=7)
        self.assertEqual(findings[0].finding_type, "encoding_integrity")
        self.assertEqual(findings[0].disposition, "quarantine")
        self.assertEqual(findings[0].object_id, 7)
        eligible, vector_findings = vector_integrity_eligible("bad � byte")
        self.assertFalse(eligible)
        self.assertTrue(vector_findings)

    def test_duplicate_detection_keeps_exact_and_near_duplicates_visible(self) -> None:
        base = "This is a sufficiently detailed memory record about preserving source evidence exactly."
        findings = duplicate_findings([(1, base), (2, base), (3, base + " Please review.")], near_threshold=0.85)
        reasons = {finding.reason_code for finding in findings}
        self.assertIn("exact_duplicate", reasons)
        self.assertIn("near_duplicate", reasons)
        self.assertTrue(all(finding.disposition == "keep_and_flag" for finding in findings))

    def test_low_signal_detection_is_explicit_quarantine(self) -> None:
        findings = low_signal_findings("TODO", field="chunk_text", object_id=9)
        self.assertEqual(findings[0].reason_code, "placeholder_text")
        self.assertEqual(findings[0].disposition, "quarantine")
        self.assertEqual(low_signal_findings("A detailed and useful memory with enough context to remain eligible."), [])

    def test_audit_envelope_has_stable_required_fields(self) -> None:
        finding = low_signal_findings("N/A")[0]
        envelope = audit_envelope(
            "integrity_audit",
            {"ok": True},
            generated_at="2026-07-13T00:00:00+00:00",
            findings=[finding],
        )
        self.assertEqual(envelope["report_type"], "integrity_audit")
        self.assertEqual(envelope["schema_version"], "1.0")
        self.assertEqual(envelope["summary"]["quarantine_count"], 1)
        self.assertEqual(envelope["report"], {"ok": True})


if __name__ == "__main__":
    unittest.main()
