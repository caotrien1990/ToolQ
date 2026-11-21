# -*- coding: utf-8 -*-
"""Acceptance for the cloud/local contract (Anh 2026-08-27, PLAN V17 task -1.6).

Contract: cloud serves ONLY ask / pre_search / query. Every pipeline phase must
stay on local Qwen :8088, and a pipeline context that resolves to cloud must be
REFUSED with exactly CLOUD_NOT_ALLOWED_FOR_PIPELINE -- never a silent fallback.

Three POSITIVE cases (each must be refused) mirror the three flip mechanisms the
V16 acceptance missed:
  (a) V1 -- qbackend_cloud.flag raised
  (b) V5 -- qsleep_backend.json AND qnight_backend.json = {"backend": "api"}
  (c) V7 -- QSLEEP_MODEL_URL pointed at the :8090 gateway
Plus the mandatory NEGATIVE CONTROL: an allowlisted context with a cloud
backend must PASS, so the guard is proven not to refuse legitimate cloud work.

Every case injects its own ledger directory via tmp_path, so the real
qsleep/ledger state is never mutated by the suite.
"""

import json
import os
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "bin"))

from clm_lib.backend_guard import (  # noqa: E402
    CLOUD_ALLOWED_CONTEXTS,
    ERROR_NAME,
    GEN_GATEWAY_URL,
    LOCAL_QWEN_URL,
    CloudNotAllowedForPipeline,
    normalize_backend,
    read_ledger_backend,
    require_local,
    resolve_backend,
    url_is_cloud,
)

PIPELINE_PHASES = ("distill", "embed", "adjudicate")


def write_ledger(ledger: Path, target: str, backend: str, model: str = "") -> None:
    ledger.mkdir(parents=True, exist_ok=True)
    name = {"qnight": "qnight_backend.json", "qsleep": "qsleep_backend.json",
            "qgen": "qgen_backend.json"}[target]
    body = {"backend": backend}
    if model:
        body["model"] = model
    (ledger / name).write_text(json.dumps(body), encoding="utf-8")


class LedgerCase(unittest.TestCase):
    def setUp(self):
        import tempfile
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = Path(self._tmp.name) / "ledger"
        self.ledger.mkdir(parents=True, exist_ok=True)
        for tgt in ("qnight", "qsleep", "qgen"):
            write_ledger(self.ledger, tgt, "local")

    def tearDown(self):
        self._tmp.cleanup()

    def assertRefused(self, ctx, **kw):
        kw.setdefault("env", {})
        kw.setdefault("ledger", self.ledger)
        with self.assertRaises(CloudNotAllowedForPipeline) as cm:
            resolve_backend(ctx, **kw)
        exc = cm.exception
        self.assertEqual(exc.error_name, "CLOUD_NOT_ALLOWED_FOR_PIPELINE")
        self.assertEqual(exc.as_dict()["error_name"], ERROR_NAME)
        self.assertEqual(exc.call_context, ctx)
        self.assertTrue(exc.signals, "refusal must name the flip mechanism it saw")
        return exc


class TestBaseline(LedgerCase):
    def test_all_three_ledgers_local_and_no_flag_is_the_clean_state(self):
        for tgt in ("qnight", "qsleep", "qgen"):
            self.assertEqual(read_ledger_backend(tgt, ledger=self.ledger)[0], "local")
        self.assertFalse((self.ledger / "qbackend_cloud.flag").exists())

    def test_pipeline_phases_resolve_local_on_clean_state(self):
        for phase in PIPELINE_PHASES:
            d = resolve_backend(phase, target="qnight", env={}, ledger=self.ledger)
            self.assertEqual(d["backend"], "local")
            self.assertEqual(d["url"], LOCAL_QWEN_URL)
            self.assertFalse(d["cloud"])
            self.assertEqual(d["headers"], {})
            self.assertEqual(d["cloud_signals"], [])

    def test_call_context_is_mandatory(self):
        with self.assertRaises(ValueError):
            resolve_backend("", target="qnight", env={}, ledger=self.ledger)


class TestCaseA_CloudFlag(LedgerCase):
    """(a) V1 -- qbackend_cloud.flag raised."""

    def test_flag_refuses_every_pipeline_phase(self):
        (self.ledger / "qbackend_cloud.flag").write_text("1", encoding="utf-8")
        for phase in PIPELINE_PHASES:
            exc = self.assertRefused(phase, target="qnight")
            self.assertTrue(any(s.startswith("V1:") for s in exc.signals), exc.signals)

    def test_flag_removed_restores_local(self):
        f = self.ledger / "qbackend_cloud.flag"
        f.write_text("1", encoding="utf-8")
        self.assertRefused("distill", target="qnight")
        f.unlink()
        self.assertEqual(
            resolve_backend("distill", target="qnight", env={}, ledger=self.ledger)["backend"],
            "local")


class TestCaseB_LedgerPersist(LedgerCase):
    """(b) V5 -- the mechanism V16's single-case acceptance would have passed blind."""

    def test_qsleep_and_qnight_api_refuses_every_pipeline_phase(self):
        write_ledger(self.ledger, "qsleep", "api")
        write_ledger(self.ledger, "qnight", "api")
        for target in ("qnight", "qsleep"):
            for phase in PIPELINE_PHASES:
                exc = self.assertRefused(phase, target=target)
                self.assertTrue(any(s.startswith("V5:") for s in exc.signals), exc.signals)

    def test_cli_backend_is_cloud_too(self):
        write_ledger(self.ledger, "qnight", "cli")
        exc = self.assertRefused("embed", target="qnight")
        self.assertTrue(any("cli" in s for s in exc.signals), exc.signals)

    def test_no_flag_needed_this_is_the_v16_blind_spot(self):
        write_ledger(self.ledger, "qsleep", "api")
        self.assertFalse((self.ledger / "qbackend_cloud.flag").exists())
        self.assertRefused("adjudicate", target="qsleep")

    def test_restoring_local_restores_local(self):
        write_ledger(self.ledger, "qnight", "api")
        self.assertRefused("distill", target="qnight")
        write_ledger(self.ledger, "qnight", "local")
        self.assertEqual(
            resolve_backend("distill", target="qnight", env={}, ledger=self.ledger)["url"],
            LOCAL_QWEN_URL)


class TestCaseC_EnvUrlOverride(LedgerCase):
    """(c) V7 -- QSLEEP_MODEL_URL pointed at the gateway."""

    def test_env_url_refuses_every_pipeline_phase(self):
        env = {"QSLEEP_MODEL_URL": GEN_GATEWAY_URL}
        for phase in PIPELINE_PHASES:
            exc = self.assertRefused(phase, target="qnight", env=env)
            self.assertTrue(any(s.startswith("V7:") for s in exc.signals), exc.signals)

    def test_every_url_env_name_is_covered(self):
        for name in ("QSLEEP_MODEL_URL", "QNIGHT_MODEL_URL", "QGEN_MODEL_URL"):
            self.assertRefused("distill", target="qnight", env={name: GEN_GATEWAY_URL})

    def test_url_override_argument_is_covered(self):
        exc = self.assertRefused("embed", target="qnight", url_override=GEN_GATEWAY_URL)
        self.assertIn("V7:url_override", exc.signals)

    def test_local_url_in_env_is_not_a_cloud_signal(self):
        d = resolve_backend("distill", target="qnight",
                            env={"QSLEEP_MODEL_URL": LOCAL_QWEN_URL}, ledger=self.ledger)
        self.assertEqual(d["url"], LOCAL_QWEN_URL)
        self.assertFalse(d["cloud"])


class TestOtherFlipMechanisms(LedgerCase):
    def test_v2_post_mode_cloud(self):
        exc = self.assertRefused("distill", target="qgen", backend_override="cloud")
        self.assertTrue(any(s.startswith("V2/V3/V4:") for s in exc.signals), exc.signals)

    def test_v3_env_qbackend(self):
        exc = self.assertRefused("embed", target="qnight", env={"QBACKEND": "cloud"})
        self.assertTrue(any(s.startswith("V3:") for s in exc.signals), exc.signals)

    def test_v4_hardcoded_header_backend(self):
        self.assertRefused("adjudicate", target="qgen", backend_override="api")

    def test_qsleep_bin_style_backend_env(self):
        for name in ("QNIGHT_BACKEND", "QSLEEP_BACKEND", "QGEN_BACKEND"):
            self.assertRefused("distill", target="qnight", env={name: "api"})


class TestNegativeControl(LedgerCase):
    """MANDATORY: the guard must not refuse legitimate cloud work."""

    def test_allowlisted_contexts_pass_with_cloud_ledger(self):
        write_ledger(self.ledger, "qgen", "api", model="deepseek-v4-flash")
        for ctx in sorted(CLOUD_ALLOWED_CONTEXTS):
            d = resolve_backend(ctx, target="qgen", env={}, ledger=self.ledger)
            self.assertTrue(d["cloud"], ctx)
            self.assertEqual(d["url"], GEN_GATEWAY_URL)
            self.assertEqual(d["headers"]["X-QGen-Backend"], "api")
            self.assertEqual(d["headers"]["X-QGen-Target"], "qgen")
            self.assertEqual(d["headers"]["X-QGen-Model"], "deepseek-v4-flash")
            self.assertEqual(d["headers"]["X-QGen-Reasoning"], "1")

    def test_allowlisted_contexts_pass_with_flag_raised(self):
        (self.ledger / "qbackend_cloud.flag").write_text("1", encoding="utf-8")
        for ctx in sorted(CLOUD_ALLOWED_CONTEXTS):
            self.assertTrue(resolve_backend(ctx, target="qgen", env={}, ledger=self.ledger)["cloud"])

    def test_allowlist_is_exactly_the_three_endpoints(self):
        self.assertEqual(set(CLOUD_ALLOWED_CONTEXTS), {"ask", "pre_search", "query"})

    def test_allowlisted_context_still_local_on_clean_state(self):
        d = resolve_backend("ask", target="qgen", env={}, ledger=self.ledger)
        self.assertFalse(d["cloud"])
        self.assertEqual(d["url"], LOCAL_QWEN_URL)

    def test_context_matching_is_case_and_space_insensitive(self):
        write_ledger(self.ledger, "qgen", "api")
        self.assertTrue(resolve_backend("  ASK ", target="qgen", env={}, ledger=self.ledger)["cloud"])


class TestHelpers(unittest.TestCase):
    def test_normalize_backend_spellings(self):
        self.assertEqual(normalize_backend("cloud"), "api")
        self.assertEqual(normalize_backend("LTNAI"), "api")
        self.assertEqual(normalize_backend("commandcode"), "cli")
        self.assertEqual(normalize_backend("qwen"), "local")
        self.assertEqual(normalize_backend(" Local "), "local")
        self.assertEqual(normalize_backend(None), "")

    def test_url_is_cloud(self):
        self.assertTrue(url_is_cloud(GEN_GATEWAY_URL))
        self.assertFalse(url_is_cloud(LOCAL_QWEN_URL))
        self.assertFalse(url_is_cloud(""))

    def test_unknown_target_has_no_ledger(self):
        self.assertEqual(read_ledger_backend("nope"), ("", ""))

    def test_missing_ledger_dir_is_not_a_cloud_signal(self):
        d = resolve_backend("distill", target="qnight", env={},
                            ledger=Path(os.devnull) / "absent")
        self.assertEqual(d["backend"], "local")


class TestRequireLocal(LedgerCase):
    def test_require_local_passes_on_clean_state(self):
        self.assertEqual(require_local("distill", target="qnight", env={},
                                       ledger=self.ledger)["url"], LOCAL_QWEN_URL)

    def test_require_local_refuses_cloud_even_for_allowlisted_context(self):
        write_ledger(self.ledger, "qgen", "api")
        with self.assertRaises(CloudNotAllowedForPipeline):
            require_local("ask", target="qgen", env={}, ledger=self.ledger)


class TestExplicitLocalConflict(LedgerCase):
    def test_normalized_local_conflicts_only_in_cloud_allowed_contexts(self):
        from clm_lib.backend_guard import BackendConflictError

        for ctx in CLOUD_ALLOWED_CONTEXTS:
            with self.subTest(ctx=ctx):
                with self.assertRaises(BackendConflictError) as cm:
                    resolve_backend(ctx, backend_override=" Qwen ", env={"QBACKEND": "cli"}, ledger=self.ledger)
                self.assertEqual(cm.exception.signals, ["V3:QBACKEND=cli"])
                clean = resolve_backend(ctx, backend_override=" Qwen ", env={}, ledger=self.ledger)
                self.assertFalse(clean["cloud"])
                for backend in ("api", "cli"):
                    allowed = resolve_backend(ctx, backend_override=backend, env={"QBACKEND": "cli"}, ledger=self.ledger)
                    self.assertEqual(allowed["backend"], backend)
        exc = self.assertRefused("distill", backend_override="local", env={"QBACKEND": "cli"})
        self.assertEqual(exc.error_name, "CLOUD_NOT_ALLOWED_FOR_PIPELINE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
