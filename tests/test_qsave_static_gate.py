# -*- coding: utf-8 -*-
"""QSAVE S2 - M2 static gate (plan FINAL S2, draft 4.2/11.3).

Disk walk bin/**/*.py with ast.parse (NEVER git grep). Every scan-(ii)
dynamic-import / exec site must be dispositioned in ENUMERATION below.
Entries are keyed by file + enclosing scope + statement description +
per-key ordinal; the line number is ADVISORY only (v6 N1-N2).

D9-G sealed update: after S1 lands, the executor appends the accessor
literal site (qsleep/state_io.py inside the _qsave_state_io accessor)
to ENUMERATION - order: fix -> post-fix read/grep -> enumeration update
-> gate run. A gate run between fix and update is NOT a failure (D9-G).

Collection-time M8 guard (11.3, evaluated at import/collection time):
the three provider-used state_io function bodies contain no runlock
reference and no file-location load call family, resolved THROUGH
IMPORT BINDINGS (aliased / bare-name / dotted / ImportFrom forms).
"""
import ast
import json
import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
BIN = REPO / "bin"
HTML = REPO / "toolQ_UI" / "Qwen_html_20260819_council.html"
LISTING = REPO / "tests" / "qsave_manual_audit_listing.md"

DYN = {"__import__", "import_module"}
SPEC = {"spec_from_file_location", "module_from_spec", "exec_module"}

ENUMERATION = [
    {
        "file": "bin/clm_folder_watcher.py",
        "scope": "_read_pdf_text",
        "statement": "import_module('pypdf')",
        "ordinal": 1,
        "line_advisory": 495,
        "disposition": "scope-rule",
        "reason": "optional third-party PDF lib pypdf; guarded import inside function; folder-watcher reachability via non-Python launchers NOT established (C U-9, flagged not asserted)"
    },
    {
        "file": "bin/clm_folder_watcher.py",
        "scope": "_render",
        "statement": "import_module('pymupdf')",
        "ordinal": 1,
        "line_advisory": 511,
        "disposition": "scope-rule",
        "reason": "optional third-party PDF lib pymupdf; guarded import inside function; same C U-9 flag"
    },
    {
        "file": "bin/clm_guardrail_pipeline_e2e_test.py",
        "scope": "load_orch",
        "statement": "spec_from_file_location('clm_e2e')",
        "ordinal": 1,
        "line_advisory": 41,
        "disposition": "scope-rule",
        "reason": "test-only file-location loader (5 test-file loader units); not a production import path"
    },
    {
        "file": "bin/clm_guardrail_pipeline_e2e_test.py",
        "scope": "load_orch",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 44,
        "disposition": "scope-rule",
        "reason": "test-only file-location loader (5 test-file loader units); not a production import path"
    },
    {
        "file": "bin/clm_guardrail_pipeline_e2e_test.py",
        "scope": "load_orch",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 45,
        "disposition": "scope-rule",
        "reason": "test-only file-location loader (5 test-file loader units); not a production import path"
    },
    {
        "file": "bin/clm_guardrail_recommendation_test.py",
        "scope": "<module>",
        "statement": "spec_from_file_location('grc')",
        "ordinal": 1,
        "line_advisory": 19,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_guardrail_recommendation_test.py",
        "scope": "<module>",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 20,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_guardrail_recommendation_test.py",
        "scope": "<module>",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 21,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_guardrail_review_packet_test.py",
        "scope": "<module>",
        "statement": "spec_from_file_location('grp')",
        "ordinal": 1,
        "line_advisory": 21,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_guardrail_review_packet_test.py",
        "scope": "<module>",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 22,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_guardrail_review_packet_test.py",
        "scope": "<module>",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 23,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_laya_v15_gold.py",
        "scope": "configure_background",
        "statement": "import_module('psutil')",
        "ordinal": 1,
        "line_advisory": 83,
        "disposition": "scope-rule",
        "reason": "optional ML deps psutil/torch; guarded function-local imports; standalone-script reachability not established"
    },
    {
        "file": "bin/clm_laya_v15_gold.py",
        "scope": "configure_background",
        "statement": "import_module('torch')",
        "ordinal": 1,
        "line_advisory": 86,
        "disposition": "scope-rule",
        "reason": "optional ML deps psutil/torch; guarded function-local imports; standalone-script reachability not established"
    },
    {
        "file": "bin/clm_lib/laya_v15.py",
        "scope": "__init__",
        "statement": "import_module('torch')",
        "ordinal": 1,
        "line_advisory": 131,
        "disposition": "scope-rule",
        "reason": "optional ML deps torch/transformers/safetensors.torch + pinned-common file loader; guarded constructor-local"
    },
    {
        "file": "bin/clm_lib/laya_v15.py",
        "scope": "__init__",
        "statement": "import_module('transformers')",
        "ordinal": 1,
        "line_advisory": 132,
        "disposition": "scope-rule",
        "reason": "optional ML deps torch/transformers/safetensors.torch + pinned-common file loader; guarded constructor-local"
    },
    {
        "file": "bin/clm_lib/laya_v15.py",
        "scope": "__init__",
        "statement": "import_module('safetensors.torch')",
        "ordinal": 1,
        "line_advisory": 133,
        "disposition": "scope-rule",
        "reason": "optional ML deps torch/transformers/safetensors.torch + pinned-common file loader; guarded constructor-local"
    },
    {
        "file": "bin/clm_lib/laya_v15.py",
        "scope": "__init__",
        "statement": "spec_from_file_location('_toolq_pinned_v15_common')",
        "ordinal": 1,
        "line_advisory": 134,
        "disposition": "scope-rule",
        "reason": "optional ML deps torch/transformers/safetensors.torch + pinned-common file loader; guarded constructor-local"
    },
    {
        "file": "bin/clm_lib/laya_v15.py",
        "scope": "__init__",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 137,
        "disposition": "scope-rule",
        "reason": "optional ML deps torch/transformers/safetensors.torch + pinned-common file loader; guarded constructor-local"
    },
    {
        "file": "bin/clm_lib/laya_v15.py",
        "scope": "__init__",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 138,
        "disposition": "scope-rule",
        "reason": "optional ML deps torch/transformers/safetensors.torch + pinned-common file loader; guarded constructor-local"
    },
    {
        "file": "bin/clm_lib/retrieval_deadline_worker.py",
        "scope": "<module>",
        "statement": "spec_from_file_location('clm_librarian_api')",
        "ordinal": 1,
        "line_advisory": 17,
        "disposition": "scope-rule",
        "reason": "subprocess-isolated read worker; loads clm_librarian_api by file location by design (bin-only); YES by subprocess reachability"
    },
    {
        "file": "bin/clm_lib/retrieval_deadline_worker.py",
        "scope": "<module>",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 20,
        "disposition": "scope-rule",
        "reason": "subprocess-isolated read worker; loads clm_librarian_api by file location by design (bin-only); YES by subprocess reachability"
    },
    {
        "file": "bin/clm_lib/retrieval_deadline_worker.py",
        "scope": "<module>",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 22,
        "disposition": "scope-rule",
        "reason": "subprocess-isolated read worker; loads clm_librarian_api by file location by design (bin-only); YES by subprocess reachability"
    },
    {
        "file": "bin/clm_lib/retrieval_deadline_worker.py",
        "scope": "main",
        "statement": "spec_from_file_location('deadline_routes')",
        "ordinal": 1,
        "line_advisory": 65,
        "disposition": "scope-rule",
        "reason": "same worker; deadline_routes file-location load per request; subprocess isolation"
    },
    {
        "file": "bin/clm_lib/retrieval_deadline_worker.py",
        "scope": "main",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 68,
        "disposition": "scope-rule",
        "reason": "same worker; deadline_routes file-location load per request; subprocess isolation"
    },
    {
        "file": "bin/clm_lib/retrieval_deadline_worker.py",
        "scope": "main",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 70,
        "disposition": "scope-rule",
        "reason": "same worker; deadline_routes file-location load per request; subprocess isolation"
    },
    {
        "file": "bin/clm_lib/routes_read.py",
        "scope": "_load_state_io",
        "statement": "spec_from_file_location('_qn_state_io')",
        "ordinal": 1,
        "line_advisory": 4005,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 40-42 (C 6.4): cached state_io file loader; provider-used functions runlock-free per M8 collection guard"
    },
    {
        "file": "bin/clm_lib/routes_read.py",
        "scope": "_load_state_io",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 4008,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 40-42 (C 6.4): cached state_io file loader; provider-used functions runlock-free per M8 collection guard"
    },
    {
        "file": "bin/clm_lib/routes_read.py",
        "scope": "_load_state_io",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 4010,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 40-42 (C 6.4): cached state_io file loader; provider-used functions runlock-free per M8 collection guard"
    },
    {
        "file": "bin/clm_lib/routes_write.py",
        "scope": "_load_qsleep_module",
        "statement": "spec_from_file_location()",
        "ordinal": 1,
        "line_advisory": 2024,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 43-45 (C 6.4): M1 loader seam - the fix target; existence check + exec-phase marking land in S1"
    },
    {
        "file": "bin/clm_lib/routes_write.py",
        "scope": "_load_qsleep_module",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 2027,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 43-45 (C 6.4): M1 loader seam - the fix target; existence check + exec-phase marking land in S1"
    },
    {
        "file": "bin/clm_lib/routes_write.py",
        "scope": "_load_qsleep_module",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 2030,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 43-45 (C 6.4): M1 loader seam - the fix target; existence check + exec-phase marking land in S1"
    },
    {
        "file": "bin/clm_lib/runlock.py",
        "scope": "_birth_probe",
        "statement": "spec_from_file_location('_runlock_process_identity')",
        "ordinal": 1,
        "line_advisory": 271,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 46-48 (C 6.4): package import :266 + except ImportError :267 + file-location load :269-277 incl qsleep os.path.join literal :273"
    },
    {
        "file": "bin/clm_lib/runlock.py",
        "scope": "_birth_probe",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 276,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 46-48 (C 6.4): package import :266 + except ImportError :267 + file-location load :269-277 incl qsleep os.path.join literal :273"
    },
    {
        "file": "bin/clm_lib/runlock.py",
        "scope": "_birth_probe",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 277,
        "disposition": "allowlist",
        "reason": "seed allowlist unit rows 46-48 (C 6.4): package import :266 + except ImportError :267 + file-location load :269-277 incl qsleep os.path.join literal :273"
    },
    {
        "file": "bin/clm_lib/semantic_ann.py",
        "scope": "_build_index",
        "statement": "import_module('usearch.index')",
        "ordinal": 1,
        "line_advisory": 96,
        "disposition": "scope-rule",
        "reason": "optional usearch.index; guarded function-local import"
    },
    {
        "file": "bin/clm_librarian_api.py",
        "scope": "finite_float",
        "statement": "__import__('math')",
        "ordinal": 1,
        "line_advisory": 3101,
        "disposition": "carve-out",
        "reason": "__import__(\"math\") stdlib statically resolvable literal - pinned carve-out (plan pin :3061, live :3101, +40 advisory drift)"
    },
    {
        "file": "bin/clm_librarian_ingest_path_test.py",
        "scope": "<module>",
        "statement": "spec_from_file_location('clm_librarian_api_under_test')",
        "ordinal": 1,
        "line_advisory": 27,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_librarian_ingest_path_test.py",
        "scope": "<module>",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 28,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_librarian_ingest_path_test.py",
        "scope": "<module>",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 32,
        "disposition": "scope-rule",
        "reason": "test-only module-level file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_low_only_regression_test.py",
        "scope": "load_mode_manager",
        "statement": "spec_from_file_location('mode_manager_low_only')",
        "ordinal": 1,
        "line_advisory": 13,
        "disposition": "scope-rule",
        "reason": "test-only file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_low_only_regression_test.py",
        "scope": "load_mode_manager",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 16,
        "disposition": "scope-rule",
        "reason": "test-only file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_low_only_regression_test.py",
        "scope": "load_mode_manager",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 17,
        "disposition": "scope-rule",
        "reason": "test-only file-location loader; not a production import path"
    },
    {
        "file": "bin/clm_qnight_ui_regression_test.py",
        "scope": "served_html",
        "statement": "exec()",
        "ordinal": 1,
        "line_advisory": 24,
        "disposition": "scope-rule",
        "reason": "test-only exec(compile(ast.Module(...))) site; enumerated as its own unit; not import machinery"
    },
    {
        "file": "bin/clm_semantic_embed.py",
        "scope": "_load_qnight_common",
        "statement": "spec_from_file_location('clm_qnight_common')",
        "ordinal": 1,
        "line_advisory": 1727,
        "disposition": "scope-rule",
        "reason": "qnight-common file-location loader; YES in-process reachability; cached loader"
    },
    {
        "file": "bin/clm_semantic_embed.py",
        "scope": "_load_qnight_common",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 1730,
        "disposition": "scope-rule",
        "reason": "qnight-common file-location loader; YES in-process reachability; cached loader"
    },
    {
        "file": "bin/clm_semantic_embed.py",
        "scope": "_load_qnight_common",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 1731,
        "disposition": "scope-rule",
        "reason": "qnight-common file-location loader; YES in-process reachability; cached loader"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "<module>",
        "statement": "spec_from_file_location('_toolq_error_format')",
        "ordinal": 1,
        "line_advisory": 31,
        "disposition": "scope-rule",
        "reason": "error_format shared-formatter file loader at module top; Shape-B from-import :29; YES in-process reachability"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "<module>",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 34,
        "disposition": "scope-rule",
        "reason": "error_format shared-formatter file loader at module top; Shape-B from-import :29; YES in-process reachability"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "<module>",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 35,
        "disposition": "scope-rule",
        "reason": "error_format shared-formatter file loader at module top; Shape-B from-import :29; YES in-process reachability"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "_owner_alive",
        "statement": "spec_from_file_location('_mode_manager_runlock')",
        "ordinal": 1,
        "line_advisory": 107,
        "disposition": "scope-rule",
        "reason": "runlock file-location loader inside function; bin-only constraint family"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "_owner_alive",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 110,
        "disposition": "scope-rule",
        "reason": "runlock file-location loader inside function; bin-only constraint family"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "_owner_alive",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 111,
        "disposition": "scope-rule",
        "reason": "runlock file-location loader inside function; bin-only constraint family"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "_lease_expired",
        "statement": "spec_from_file_location('_mode_lease_manager')",
        "ordinal": 1,
        "line_advisory": 427,
        "disposition": "scope-rule",
        "reason": "lease_manager file-location loader inside function; bare-name calls :427/:430"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "_lease_expired",
        "statement": "module_from_spec()",
        "ordinal": 1,
        "line_advisory": 430,
        "disposition": "scope-rule",
        "reason": "lease_manager file-location loader inside function; bare-name calls :427/:430"
    },
    {
        "file": "bin/mode_manager.py",
        "scope": "_lease_expired",
        "statement": "exec_module()",
        "ordinal": 1,
        "line_advisory": 431,
        "disposition": "scope-rule",
        "reason": "lease_manager file-location loader inside function; bare-name calls :427/:430"
    },
    {
        "file": "bin/clm_lib/routes_write.py",
        "scope": "_state_io",
        "statement": "_load_qsleep_module('qsleep/state_io.py')",
        "ordinal": 1,
        "line_advisory": 2145,
        "disposition": "allowlist",
        "reason": "D9-G post-S1 accessor; cached file loader, path-independent; the single M8 seam for the three provider state_io functions"
    }
]

# Post-S1 accessor member (D9-G): set True by the sealed enumeration update.
ACCESSOR_LANDED = True


class _Scanner(ast.NodeVisitor):
    """Alias-aware scan; mirrors the census machinery (census-s2.json)."""

    def __init__(self, rel):
        self.rel = rel
        self.stack = []
        self.bindings = {}
        self.sites = []

    def visit(self, node):
        self.stack.append(node)
        super().visit(node)
        self.stack.pop()

    def generic_visit(self, node):
        for child in ast.iter_child_nodes(node):
            self.visit(child)

    def scope(self):
        for a in reversed(self.stack):
            if isinstance(a, (ast.FunctionDef, ast.AsyncFunctionDef)):
                return a.name
            if isinstance(a, ast.ClassDef):
                return "class " + a.name
        return "<module>"

    def visit_Import(self, node):
        for a in node.names:
            self.bindings[a.asname or a.name.split(".")[0]] = a.name
        self.generic_visit(node)

    def visit_ImportFrom(self, node):
        mod = node.module or ""
        for a in node.names:
            self.bindings[a.asname or a.name] = mod + "." + a.name
        self.generic_visit(node)

    def visit_Assign(self, node):
        if isinstance(node.value, ast.Attribute):
            base = node.value
            root = base
            while isinstance(root, ast.Attribute):
                root = root.value
            if isinstance(root, ast.Name) and root.id in self.bindings:
                parts = []
                cur = base
                while isinstance(cur, ast.Attribute):
                    parts.append(cur.attr)
                    cur = cur.value
                full = self.bindings[root.id] + "." + ".".join(reversed(parts))
                for t in node.targets:
                    if isinstance(t, ast.Name):
                        self.bindings[t.id] = full
        self.generic_visit(node)

    def visit_Call(self, node):
        fn = node.func
        resolved = None
        if isinstance(fn, ast.Name):
            resolved = self.bindings.get(fn.id, fn.id)
        elif isinstance(fn, ast.Attribute):
            parts = []
            cur = fn
            while isinstance(cur, ast.Attribute):
                parts.append(cur.attr)
                cur = cur.value
            if isinstance(cur, ast.Name):
                resolved = self.bindings.get(cur.id, cur.id) + "." + ".".join(reversed(parts))
        leaf = resolved.split(".")[-1] if resolved else ""
        if leaf in DYN or leaf in SPEC or (isinstance(fn, ast.Name) and fn.id == "exec"):
            arg0 = None
            if node.args and isinstance(node.args[0], ast.Constant):
                arg0 = node.args[0].value
            stmt = leaf + ("(" + repr(arg0) + ")" if arg0 is not None else "()")
            self.sites.append((self.rel, self.scope(), stmt, node.lineno))
        self.generic_visit(node)


def _walk_sites():
    files = sorted(BIN.rglob("*.py"))
    sites = []
    for f in files:
        rel = f.relative_to(REPO).as_posix()
        tree = ast.parse(f.read_text(encoding="utf-8-sig"))
        sc = _Scanner(rel)
        sc.visit(tree)
        sites.extend(sc.sites)
    return files, sites


def _keyed(sites):
    seen = {}
    out = []
    for rel, scope, stmt, line in sites:
        k = (rel, scope, stmt)
        seen[k] = seen.get(k, 0) + 1
        out.append((rel, scope, stmt, seen[k], line))
    return out


# ---------------------------------------------------------------------------
# Collection-time M8 guard (11.3) - runs BEFORE any test executes.
# ---------------------------------------------------------------------------
def _m8_guard():
    src = (REPO / "qsleep" / "state_io.py").read_text(encoding="utf-8-sig")
    tree = ast.parse(src)
    targets = {"_open_json_reader", "atomic_write_json", "read_json"}
    bindings = {}
    for node in tree.body:
        if isinstance(node, ast.Import):
            for a in node.names:
                bindings[a.asname or a.name.split(".")[0]] = a.name
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            for a in node.names:
                bindings[a.asname or a.name] = mod + "." + a.name
    checked = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in targets:
            checked.add(node.name)
            for n in ast.walk(node):
                # (a) Import/ImportFrom naming runlock
                if isinstance(n, ast.Import):
                    assert not any("runlock" in a.name for a in n.names), (node.name, n.lineno, "import runlock")
                if isinstance(n, ast.ImportFrom):
                    assert "runlock" not in (n.module or ""), (node.name, n.lineno, "from runlock")
                # (b) attribute access .runlock  (c) Name runlock
                if isinstance(n, ast.Attribute):
                    assert n.attr != "runlock", (node.name, n.lineno, ".runlock")
                if isinstance(n, ast.Name):
                    assert n.id != "runlock", (node.name, n.lineno, "Name runlock")
                # (d) ANY spec/exec call family, resolved through import bindings
                if isinstance(n, ast.Call):
                    fn = n.func
                    resolved = None
                    if isinstance(fn, ast.Name):
                        resolved = bindings.get(fn.id, fn.id)
                    elif isinstance(fn, ast.Attribute):
                        parts = []
                        cur = fn
                        while isinstance(cur, ast.Attribute):
                            parts.append(cur.attr)
                            cur = cur.value
                        if isinstance(cur, ast.Name):
                            resolved = bindings.get(cur.id, cur.id) + "." + ".".join(reversed(parts))
                    leaf = resolved.split(".")[-1] if resolved else ""
                    assert leaf not in {"spec_from_file_location", "exec_module", "module_from_spec",
                                        "import_module", "__import__"}, (node.name, n.lineno, "dyn-load " + leaf)
    assert checked == targets, "M8 guard: missing function bodies: %s" % (targets - checked)


_m8_guard()


# ---------------------------------------------------------------------------
# Gate tests
# ---------------------------------------------------------------------------
def test_every_scan_site_dispositioned():
    files, sites = _walk_sites()
    assert len(files) >= 149, "disk walk shrank: %d files" % len(files)
    keyed = _keyed(sites)
    enum_keys = {(e["file"], e["scope"], e["statement"], e["ordinal"]) for e in ENUMERATION}
    live_keys = {(rel, scope, stmt, ordinal) for rel, scope, stmt, ordinal, _ in keyed}
    if not ACCESSOR_LANDED:
        # Pre-S1: exact reconciliation (55 sites incl. math carve-out + exec site).
        assert live_keys == enum_keys, (
            "undispositioned: %s / stale: %s" % (sorted(live_keys - enum_keys), sorted(enum_keys - live_keys)))
    else:
        # Post-S1 (D9-G update applied): enumeration is a superset; the three
        # routes_write function-local qsleep imports are gone from live sites.
        assert live_keys <= enum_keys, "undispositioned: %s" % sorted(live_keys - enum_keys)


def test_static_qsleep_import_census():
    hits = []
    for f in sorted(BIN.rglob("*.py")):
        rel = f.relative_to(REPO).as_posix()
        tree = ast.parse(f.read_text(encoding="utf-8-sig"))
        for node in ast.walk(tree):
            mods = []
            if isinstance(node, ast.Import):
                mods = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                mods = [node.module or ""]
            else:
                continue
            for m in mods:
                if m.startswith("qsleep") or m.startswith("q_agent"):
                    hits.append((rel, node.lineno))
    allow = {
        ("bin/clm_lib/qnight_accounting.py", 8),
        ("bin/clm_lib/qnight_accounting.py", 59),
        ("bin/clm_lib/qnight_history.py", 8),
        ("bin/clm_lib/runlock.py", 266),
    }
    if not ACCESSOR_LANDED:
        allow |= {("bin/clm_lib/routes_write.py", 3110),
                  ("bin/clm_lib/routes_write.py", 3217),
                  ("bin/clm_lib/routes_write.py", 3364)}
    # lines are advisory: match by file + count instead of exact line
    from collections import Counter
    live = Counter(rel for rel, _ in hits)
    expected = Counter(rel for rel, _ in allow)
    assert live == expected, "static qsleep import census drift: %s vs %s" % (dict(live), dict(expected))
    assert not any(rel.startswith("q_agent") for rel, _ in hits)


def test_html_send_census():
    text = HTML.read_text(encoding="utf-8-sig")
    lines = [i + 1 for i, ln in enumerate(text.splitlines()) if "providerControl.send(" in ln]
    assert len(lines) == 3, "providerControl.send callers: %s" % lines
    sends = [ln for ln in text.splitlines() if "providerControl.send(" in ln]
    assert "'/qagent_save'" in sends[0]
    assert "'/qagent_probe'" in sends[1]
    assert "'/qnight_backend'" in sends[2]


def test_manual_audit_listing_signoff():
    assert LISTING.is_file(), "manual-audit listing missing"
    text = LISTING.read_text(encoding="utf-8-sig")
    assert text.strip(), "manual-audit listing empty"
    m = re.search(r"^Reviewed-by:\s+(\S+)\s+(\d{4}-\d{2}-\d{2})\s+variants:\s*none\s*$",
                  text, re.MULTILINE)
    assert m, "sign-off line missing/invalid (need: Reviewed-by: <name> <YYYY-MM-DD> variants: none)"
    assert m.group(1) != "PENDING", "sign-off still PENDING"


def test_pyproject_and_conftest_unchanged():
    pp = (REPO / "pyproject.toml").read_text(encoding="utf-8-sig")
    assert 'pythonpath = [".", "bin"]' in pp
    cf = (REPO / "tests" / "conftest.py").read_text(encoding="utf-8-sig").splitlines()
    window = "\n".join(cf[10:13])
    assert "bin" in window