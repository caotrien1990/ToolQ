# pyright: reportArgumentType=false
# Justification: exactly ONE pre-existing error at HEAD (c8c9e1e lineage):
# line 377 returns `subprocess.CompletedProcess(cmd, returncode, stdout, stderr)`
# with `cmd` built as a list whose elements are widened to `str | bytes`, which
# no longer matches the constructor's `str | Sequence[str] | bytes | ...`
# overload union under strict generic inference. Runtime behaviour is correct
# (list-of-str argv accepted by subprocess.run elsewhere in this module). Same
# file-level pattern as commit c8c9e1e (bin/clm_lib/routes_read.py): disable
# ONLY this rule for THIS file; other modules remain fully type-checked.
"""
Phase 4 Loop Orchestrator — QRemer -> QDreamer1 <-> QDreamer2

Pattern inline Hermes: subprocess run, skill_body + task, doc file JSON output.
"""
import hashlib
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

_build_dir = Path(__file__).parent.resolve()
if str(_build_dir) not in sys.path:
    sys.path.insert(0, str(_build_dir))

from stop_conditions import check as check_stop
from qsleep_attempt_trace import trace_stage, trace_headers  # noqa: E402
from artifact_schemas import (
    _expand_grounded_ids,
    _grounding_keys,
    validate_audit,
    validate_candidate,
)

HERMES_BASE = ['hermes', 'chat', '-p', 'qsleep', '-Q', '-t', 'file']

# I1 phân luồng (2026-08-14, Anh): interactive gate mà /query|/ask chạm (xem
# clm_qnight_common.interactive_gate_active). Trước MỖI LLM call của distill, nếu
# gate còn hiệu lực thì distill NHƯỜNG — không gửi request tới Qwen :8088 -> CPU +
# Qwen rảnh cho interactive. Granularity per-call (~1 item) thay vì per-group.
# ONE gate reader: clm_lib.interactive_hold. Under kick_qsleep bin was reached only
# because queue_builder is imported later, and interactive_hold imported psutil at the
# top (PATH python has none), so a raw parser took over here: `until: Infinity` read
# as a live hold and parked distill forever, and it bypassed conftest's gate remap.
# bin is APPENDED, so no module that already resolves changes; ImportError fails loud.
_QBACKEND_BIN = Path(__file__).resolve().parents[2] / "bin"
if str(_QBACKEND_BIN) not in sys.path:
    sys.path.append(str(_QBACKEND_BIN))
from clm_lib.error_format import err_type_and_tail


def _interactive_hold():
    if str(_QBACKEND_BIN) not in sys.path:
        sys.path.append(str(_QBACKEND_BIN))
    from clm_lib import interactive_hold
    return interactive_hold


class InteractiveYieldDeferred(RuntimeError):
    """The phase yielded its budget; no content fault or model attempt occurred."""


def _yield_to_interactive(run_dir, phase, max_wait=900.0):
    """Bound reader/grace waiting by the same budget as the ensuing model call."""
    ih = _interactive_hold()
    grace = ih.background_grace_seconds()
    if not ih.active(ih.GATE_PATH) and not ih.recently_released(ih.GATE_PATH, grace_s=grace):
        return 0.0
    waited = 0.0
    started = time.monotonic()
    try:
        try:
            _log_event(run_dir, 'interactive_yield', phase=phase, grace_s=grace)
        except OSError:
            import logging
            logging.getLogger(__name__).warning("interactive_yield_log_failed", exc_info=True)
        if max_wait <= 0:
            raise InteractiveYieldDeferred('interactive phase budget exhausted')
        waited = float(ih.wait_clear(path=ih.GATE_PATH, grace_s=grace,
                                     max_wait=float(max_wait)) or 0.0)
        if ih.active(ih.GATE_PATH) or ih.recently_released(ih.GATE_PATH, grace_s=grace):
            raise InteractiveYieldDeferred('interactive phase budget exhausted')
        return max(waited, time.monotonic() - started)
    finally:
        try:
            _log_event(run_dir, 'interactive_yield_done', phase=phase, grace_s=grace,
                       waited_s=max(waited, time.monotonic() - started))
        except OSError:
            import logging
            logging.getLogger(__name__).warning("interactive_yield_log_failed", exc_info=True)


def _hidden_process_flags():
    """Hide Windows children without DETACHED_PROCESS, which breaks PIPE handles."""
    return getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0


def _display_now() -> datetime:
    """Local wall-clock time used only by the operation-tab log display."""
    return datetime.now().astimezone()


def _display_clock() -> str:
    return _display_now().strftime('%H:%M:%S')
# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _load_skill(skill_dir: Path, filename: str) -> str:
    path = skill_dir / filename
    return path.read_text(encoding='utf-8')


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding='utf-8'))


def _write_json(path: Path, data: dict) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')


def _write_json_atomic(path: Path, data: dict) -> None:
    """Write a JSON artifact atomically so readers never see partial content."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name('.%s.%s.%s.tmp' % (path.name, os.getpid(), id(data)))
    try:
        tmp.write_text(
            json.dumps(data, ensure_ascii=False, indent=2),
            encoding='utf-8',
        )
        os.replace(str(tmp), str(path))
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass

_AUDIT_POLICY_ID = 'qsleep-audit-policy:det+sem-v2:fail-and-coverage-strict'


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _audit_policy_hash() -> str:
    return hashlib.sha256(_AUDIT_POLICY_ID.encode('utf-8')).hexdigest()


def _norm_ver(value) -> str:
    text = str(value or '').strip().lower()
    if text.startswith('v'):
        text = text[1:]
    return text.lstrip('0') or '0'


def _versions_aligned(marker: dict, candidate: Path, audit_obj: dict) -> bool:
    marker_ver = _norm_ver(marker.get('version'))
    stem = candidate.stem
    cand_ver = _norm_ver(stem.rsplit('.v', 1)[-1] if '.v' in stem else '')
    audit_cand = _norm_ver(audit_obj.get('candidate_version'))
    audit_ver = _norm_ver(audit_obj.get('audit_version'))
    return bool(marker_ver) and marker_ver == cand_ver == audit_cand and (
        not audit_obj.get('audit_version') or audit_ver == cand_ver
    )


def _hashes_bound(marker: dict, candidate: Path, run_dir: Path) -> bool:
    expected_cand = marker.get('candidate_hash')
    expected_src = marker.get('source_hash')
    expected_pol = marker.get('policy_hash')
    if not expected_cand or not expected_src or not expected_pol:
        return False
    if expected_cand != _sha256_file(candidate):
        return False
    raw = run_dir / 'raw_packet.json'
    source_path = raw if raw.is_file() else candidate
    if expected_src != _sha256_file(source_path):
        return False
    return expected_pol == _audit_policy_hash()


def _log_event(run_dir: Path, event: str, **fields) -> None:
    try:
        _led = run_dir.resolve().parent.parent / 'ledger'
        bits = [f'event={event}']
        bits.extend(f'{k}={str(v)[:160]}' for k, v in fields.items())
        with open(_led / 'qsleep.log', 'a', encoding='utf-8') as _f:
            _f.write('[%s] %s%s' % (
                _display_clock(), ' '.join(bits), chr(10)))
    except Exception:
        pass


def _phase_log_path(run_dir: Path, phase: str) -> Path:
    stamp = datetime.utcnow().strftime('%Y%m%dT%H%M%S%fZ')
    safe_phase = ''.join(ch if ch.isalnum() or ch in ('-', '_') else '_' for ch in phase)
    return run_dir / f'{safe_phase}_{stamp}.log'


def _truncate_middle(text: str, limit: int = 500_000) -> str:
    if len(text) <= limit:
        return text
    half = max(0, (limit - 120) // 2)
    return (
        text[:half]
        + '\n\n... [truncated middle; original_chars=%d] ...\n\n' % len(text)
        + text[-half:]
    )


def _write_phase_log(run_dir: Path, phase: str, timeout: int,
                     returncode: object = 'timeout',
                     stdout: object = '', stderr: object = '') -> str:
    stdout = stdout.decode('utf-8', 'replace') if isinstance(stdout, bytes) else str(stdout or '')
    stderr = stderr.decode('utf-8', 'replace') if isinstance(stderr, bytes) else str(stderr or '')
    body = [
        'PHASE=%s' % phase,
        'TIMEOUT_SEC=%s' % timeout,
        'EXIT_CODE=%s' % returncode,
        'TIMESTAMP_UTC=%s' % (datetime.utcnow().isoformat() + 'Z'),
        '',
        '--- STDOUT ---',
        stdout,
        '',
        '--- STDERR ---',
        stderr,
        '',
    ]
    path = _phase_log_path(run_dir, phase)
    try:
        path.write_text(_truncate_middle('\n'.join(body)), encoding='utf-8')
        return str(path)
    except Exception as exc:
        _log_event(run_dir, 'phase_log_write_failed', phase=phase, error=err_type_and_tail(exc, 240))
        return '<phase_log_write_failed:%s>' % err_type_and_tail(exc, 160)


class BackendCapacityError(RuntimeError):
    """The model server rejected the prompt for CAPACITY (n_ctx), not data.

    QNIGHT_QREMER400 (2026-11-26): an out-of-band llama-server relaunch shrank
    per-slot n_ctx to 2048; every multi-raw qremer prompt then earned a
    deterministic HTTP 400 exceed_context_size_error. Retrying the identical
    payload cannot fix a capacity wall, so this fault is raised once, named
    distinctly, and classified as a backend fault - never json_corrupt.
    """


# Per-process /props cache: one capacity probe per base URL per TTL window.
_PROPS_CACHE = {}
_PROPS_CACHE_TTL_SEC = 300.0
# Reserve room for the reply so prompt + completion fit the slot context.
_API_PREFLIGHT_RESERVE_TOKENS = 512


def _api_base_url(model_url: str) -> str:
    from urllib.parse import urlsplit
    parts = urlsplit(model_url)
    if not parts.scheme or not parts.netloc:
        return ''
    return '%s://%s' % (parts.scheme, parts.netloc)


def _api_capacity_props(model_url: str, run_dir: Path, phase: str):
    """GET {base}/props -> (n_ctx, total_slots) or None (fail-open).

    A missing/unreachable /props must not block distill: the preflight is an
    optimization over the old blind path, not a new dependency.
    """
    import urllib.request
    base = _api_base_url(model_url)
    if not base:
        return None
    now = time.monotonic()
    cached = _PROPS_CACHE.get(base)
    if cached and now - cached[0] < _PROPS_CACHE_TTL_SEC:
        return cached[1]
    try:
        with urllib.request.urlopen(base + '/props', timeout=10) as resp:
            props = json.loads(resp.read(1024 * 1024).decode('utf-8'))
        gen = props.get('default_generation_settings') or {}
        n_ctx = int(gen.get('n_ctx') or 0)
        slots = int(props.get('total_slots') or 0)
        if n_ctx <= 0:
            return None
        value = (n_ctx, slots)
        _PROPS_CACHE[base] = (now, value)
        return value
    except Exception as exc:
        _log_event(run_dir, 'api_props_unavailable', phase=phase,
                   error=err_type_and_tail(exc, 160))
        return None


def _capacity_error_body(body_text: str) -> bool:
    """True when a 400 body names the context-capacity fault (server SOT)."""
    if not body_text:
        return False
    try:
        err = (json.loads(body_text) or {}).get('error') or {}
    except (ValueError, AttributeError):
        err = {}
    if str(err.get('type') or '') == 'exceed_context_size_error':
        return True
    return 'exceeds the available context size' in body_text

def _classify_phase_error(exc: BaseException) -> str:
    if isinstance(exc, InteractiveYieldDeferred):
        return 'interactive_deferred'
    if isinstance(exc, BackendCapacityError):
        return 'api_context_exceeded'
    if isinstance(exc, subprocess.TimeoutExpired):
        return 'hermes_timeout'
    # The API path raises TimeoutError('HTTP_REQUEST_DEADLINE') / URLError, whose
    # text names no fault; the TYPE does (FIX_TOOLQ_1809 #44).
    from _http_deadline import transient_transport_kind
    kind = transient_transport_kind(exc)
    if kind:
        return 'api_' + kind
    msg = str(exc)
    if 'exceed_context_size_error' in msg or 'api_context_exceeded' in msg:
        return 'api_context_exceeded'
    if 'hermes_timeout' in msg:
        return 'hermes_timeout'
    if 'hermes_crash' in msg:
        return 'hermes_crash'
    if 'hermes_oserror' in msg:
        return 'hermes_oserror'
    if 'hermes_exit_' in msg:
        return 'hermes_exit'
    return 'json_corrupt'


# A transport fault says nothing about the raw group, so check_stop's DATA
# thresholds must not relabel it: at loop_count == max_versions a proxy timeout
# was recorded as 'max_versions' and later quarantined as a bad group.
_TRANSIENT_PHASE_REASONS = frozenset(
    ('hermes_timeout', 'api_timeout', 'api_connection', 'api_unavailable',
     'interactive_deferred', 'api_context_exceeded'))


def _stop_on_phase_error(run_dir: Path, state: dict, exc: BaseException) -> dict:
    """The ONE place a phase exception becomes a stop and picks its reason."""
    reason = _classify_phase_error(exc)
    # Resource scheduling says nothing about the candidate's JSON or evidence.
    # Capacity is the backend's fault, not the candidate's JSON (fix 3).
    if reason not in ('interactive_deferred', 'api_context_exceeded'):
        state['json_error_count'] += 1
    _update_meta(run_dir, last_error=str(exc), last_error_reason=reason)
    if reason not in _TRANSIENT_PHASE_REASONS:
        s = check_stop(state)
        if s['should_stop']:
            _update_meta(run_dir, status='stopped',
                         stopped_reason=s['reason'],
                         bail_out=s['bail_out'])
            return _load_meta(run_dir)
    # bail graceful thay vi crash: ghi dung reason + dung
    _update_meta(run_dir, status='stopped',
                 stopped_reason=reason, bail_out=True)
    return _load_meta(run_dir)


def _next_version(stem: str) -> str:
    """candidate.v001 -> v002"""
    parts = stem.rsplit('.v', 1)
    ver = int(parts[-1])
    return f'v{ver + 1:03d}'


def _persist_grounded_ids(run_dir: Path, grounded: list) -> None:
    """Persist the authoritative grounding set to grounded_ids.json for audit
    transparency. raw_packet.json omits vector_chunk_ids, so an auditor checking
    source_ids against raw_packet alone sees FALSE 'ungrounded' leaks; this file
    is the exact set validate_candidate + QDreamer1 ground against. Best-effort:
    idempotent, never blocks distill, silently skips a read-only FS."""
    if not grounded:
        return
    try:
        out = run_dir / 'grounded_ids.json'
        existing = _read_json(out) if out.exists() else None
        if isinstance(existing, dict) and existing.get('grounded_ids') == grounded:
            return
        _write_json(out, {
            'grounded_ids': grounded,
            'count': len(grounded),
            'sources': ['raw_ids', 'distilled_point_ids', 'rag_chunk_ids',
                        'vector_chunk_ids'],
            'note': ('Authoritative grounding set enforced by validate_candidate '
                     'and QDreamer1. Audit source_ids against THIS file - '
                     'raw_packet.json omits vector_chunk_ids.'),
            'written_at': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
        })
    except Exception:
        pass


def _get_grounded_ids(run_dir: Path) -> list:
    """Doc machine_report.json, gom raw_ids + distilled_point_ids +
    rag_chunk_ids + vector_chunk_ids thanh list str. Persist ra grounded_ids.json
    de auditor tai lap dung phep grounding (raw_packet.json thieu vector_chunk_ids)."""
    report_path = run_dir / 'machine_report.json'
    if not report_path.exists():
        return []
    report = _read_json(report_path)
    keys = ('raw_ids', 'distilled_point_ids', 'rag_chunk_ids', 'vector_chunk_ids')
    ids: set = set()
    for key in keys:
        items = report.get(key, []) if isinstance(report, dict) else []
        for item in items:
            if isinstance(item, dict):
                v = item.get('id') or item.get('_id')
                if v is not None:
                    ids.add(str(v))
            else:
                ids.add(str(item))
    resolved = sorted(filter(None, ids))
    _persist_grounded_ids(run_dir, resolved)
    return resolved

_DEFAULT_API_CONTEXT_TOKENS = 3000
_DEFAULT_FRONT_TIER_CONTEXT_MULTIPLIER = 3


def _positive_int_env(name: str, default: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def _api_prompt_with_context(prompt: str, task: dict, run_dir: Path,
                             char_budget_override: int | None = None) -> str:
    """Inline bounded QSleep artifacts for API models, which cannot read local paths."""
    base_tokens = _positive_int_env('QSLEEP_API_CONTEXT_BASE_TOKENS',
                                    _DEFAULT_API_CONTEXT_TOKENS)
    multiplier = _positive_int_env('QSLEEP_FRONT_TIER_CONTEXT_MULTIPLIER',
                                   _DEFAULT_FRONT_TIER_CONTEXT_MULTIPLIER)
    char_budget = base_tokens * multiplier * 4
    if char_budget_override is not None:
        # fix 2 preflight: fit the ACTUAL server n_ctx, not the assumed one.
        char_budget = max(0, int(char_budget_override))
    parts = []
    artifact_fields = (
        ('RAW_PACKET', 'raw_packet_path'),
        ('CURRENT_CANDIDATE', 'candidate_path'),
        ('CURRENT_CANDIDATE', 'current_candidate_path'),
        ('CURRENT_AUDIT', 'audit_path'),
    )
    root = run_dir.resolve()
    seen = set()
    for label, field in artifact_fields:
        raw_path = task.get(field)
        if not raw_path:
            continue
        path = Path(str(raw_path)).resolve()
        try:
            allowed = os.path.commonpath((str(root), str(path))) == str(root)
        except ValueError:
            allowed = False
        if not allowed or path in seen or not path.is_file():
            continue
        seen.add(path)
        text = path.read_text(encoding='utf-8')
        parts.append('=== %s CONTENT ===\n%s' % (label, text))
    if not parts:
        return prompt
    context = '\n\n'.join(parts)
    context = _truncate_middle(context, char_budget)
    return prompt + '\n\n=== INLINE QSleep CONTEXT (front-tier x%d; max_tokens=%d) ===\n%s' % (
        multiplier, base_tokens * multiplier, context)


@trace_stage(lambda args: "model." + args["phase"],
             endpoint=lambda args: os.environ.get("QSLEEP_MODEL_URL", "http://127.0.0.1:8090/v1/chat/completions"))
def _run_api_model(prompt: str, run_dir: Path, timeout: int, phase: str):
    """Run API-selected model through the OpenAI-compatible qgen gateway."""
    import urllib.request
    import urllib.error
    model = (os.environ.get('QSLEEP_AUDIT_MODEL' if phase == 'qdreamer1'
                            else 'QSLEEP_DISTILL_MODEL', '').strip())
    task = _extract_task_from_prompt(prompt)
    output_file = str(task.get('output_file') or ('%s.json' % phase))
    api_prompt = _api_prompt_with_context(prompt, task, run_dir)
    payload = {'model': model, 'messages': [{'role': 'user', 'content': api_prompt}],
               'temperature': 0.0, 'max_tokens': _positive_int_env('QSLEEP_API_MAX_TOKENS', 16384)}
    # I2 (2026-08-14): khi trỏ thẳng Qwen local :8088 (thinking model) qua api backend,
    # điều khiển thinking để khối <think> không nuốt hết token budget -> reply rỗng. Chỉ
    # thêm khi QSLEEP_API_NO_THINK=1 (không đụng path qgen :8090/cloud vốn không hiểu field).
    # P6 (Anh 2026-08-14): THEO PHASE — audit qdreamer1 BẬT thinking (reasoning là quality
    # gate của QSleep); distill qremer/qdreamer2 TẮT thinking (chống <think> nuốt token).
    # qdreamer1 cần max_tokens đủ lớn cho think+JSON (QSLEEP_API_MAX_TOKENS mặc 8192).
    if os.environ.get('QSLEEP_API_NO_THINK', '').strip() == '1':
        _think = (phase == 'qdreamer1')
        payload['chat_template_kwargs'] = {'enable_thinking': _think}
    # Watchdog-style retry: a slow/failing proxy call is retried with backoff rather
    # than failing the whole cluster on the first timeout. Each attempt keeps the
    # generous per-call deadline; QSLEEP_API_ATTEMPTS bounds the total.
    import time as _time
    from _http_deadline import read_bounded, urlopen_deadline
    _url = os.environ.get('QSLEEP_MODEL_URL', 'http://127.0.0.1:8090/v1/chat/completions')
    _hdr = {'Content-Type': 'application/json', 'X-QGen-Backend': 'api',
            'X-QGen-Target': 'qsleep', 'X-QGen-Model': model}
    _to = max(60, min(int(timeout), 1800))
    _attempts = _positive_int_env('QSLEEP_API_ATTEMPTS', 3)
    # QNIGHT_QREMER400 fix 2: preflight the ACTUAL server capacity (/props)
    # instead of trusting the 32768-ctx assumption. Shrink inline context to
    # fit; if the base prompt alone cannot fit, fail once with a distinct
    # capacity error - never blind-retry a deterministic 400. Fail-open when
    # /props is unreachable (the preflight is an optimization, not a gate).
    _cap = _api_capacity_props(_url, run_dir, phase)
    if _cap:
        _n_ctx = _cap[0]
        _est_tokens = len(api_prompt) // 3 + 1
        if _est_tokens + _API_PREFLIGHT_RESERVE_TOKENS > _n_ctx:
            _room_chars = (_n_ctx - _API_PREFLIGHT_RESERVE_TOKENS) * 3 - len(prompt)
            if _room_chars <= 0:
                raise BackendCapacityError(
                    'api_context_exceeded: base prompt ~%d tokens exceeds n_ctx=%d'
                    % (len(prompt) // 3 + 1, _n_ctx))
            api_prompt = _api_prompt_with_context(prompt, task, run_dir,
                                                  char_budget_override=_room_chars)
            payload['messages'] = [{'role': 'user', 'content': api_prompt}]
            _log_event(run_dir, 'api_context_preflight_shrink', phase=phase,
                       n_ctx=_n_ctx, est_tokens_before=_est_tokens,
                       est_tokens_after=len(api_prompt) // 3 + 1,
                       prompt_chars=len(api_prompt))
    reply = None
    deadline = _time.monotonic() + float(_to)
    for _att in range(_attempts):
        remaining = deadline - _time.monotonic()
        if remaining <= 0:
            raise TimeoutError('HTTP_REQUEST_DEADLINE')
        req = urllib.request.Request(_url, data=json.dumps(payload).encode('utf-8'),
                                     headers={**_hdr, **trace_headers(attempt=_att + 1)}, method='POST')
        try:
            with urlopen_deadline(req, deadline) as resp:
                raw = read_bounded(resp, deadline, 8 * 1024 * 1024, 'API_RESPONSE_INVALID')
                reply = json.loads(raw.decode('utf-8'))['choices'][0]['message']['content']
            break
        except Exception as _api_exc:
            # QNIGHT_QREMER400 fix 3: never discard the 400 body - it names the
            # fault (exceed_context_size_error) that str(HTTPError) hides.
            _body_tail = ''
            if isinstance(_api_exc, urllib.error.HTTPError):
                try:
                    _body_tail = _api_exc.read(2048).decode('utf-8', 'replace')
                except Exception:
                    _body_tail = ''
            _log_event(run_dir, 'api_retry', phase=phase, attempt=_att + 1,
                       error=err_type_and_tail(_api_exc, 160),
                       **({'error_body': _body_tail[:400]} if _body_tail else {}))
            if _capacity_error_body(_body_tail):
                # A capacity wall is deterministic: retrying the identical
                # payload can never succeed. Raise once, named distinctly.
                raise BackendCapacityError(
                    'api_context_exceeded: %s' % _body_tail[:240]) from _api_exc
            if _att >= _attempts - 1:
                raise
            sleep_for = min(12.0, 3.0 * (_att + 1), max(0.0, deadline - _time.monotonic()))
            if sleep_for <= 0:
                raise TimeoutError('HTTP_REQUEST_DEADLINE')
            _time.sleep(sleep_for)
    if reply is None:
        raise RuntimeError('api_no_reply')
    data = _extract_json_object(reply)
    ok, errs = (validate_audit(data) if phase == 'qdreamer1'
                else validate_candidate(data, [str(x) for x in (task.get('grounded_ids') or [])]
                                        or _get_grounded_ids(run_dir)))
    if not ok:
        raise RuntimeError('api_schema_invalid: %s' % '; '.join(errs)[:240])
    _write_json(run_dir / output_file, data)
    _log_event(run_dir, 'api_done', phase=phase, model=model, output=output_file,
               prompt_chars=len(api_prompt), context_multiplier=_positive_int_env(
                   'QSLEEP_FRONT_TIER_CONTEXT_MULTIPLIER',
                   _DEFAULT_FRONT_TIER_CONTEXT_MULTIPLIER))
    return subprocess.CompletedProcess(['api', phase], 0, reply[:2000], '')

def _run_hermes(prompt: str, run_dir: Path, timeout: int = 900, phase: str = 'hermes'):
    """Goi Hermes inline KHONG qua -s registry. Hermes ghi file bang file tool."""
    timeout = int(os.environ.get(
        f'QSLEEP_{phase.upper()}_TIMEOUT_SEC',
        os.environ.get('QSLEEP_HERMES_TIMEOUT_SEC', str(timeout)),
    ))
    # Reader yield consumes this phase's budget; it cannot extend the model deadline.
    waited = _yield_to_interactive(run_dir, phase, max_wait=max(0, timeout))
    timeout = int(timeout - waited)
    if timeout <= 0:
        raise InteractiveYieldDeferred('interactive phase budget exhausted')
    distill_backend = os.environ.get('QSLEEP_DISTILL_BACKEND', '').strip().lower()
    if distill_backend == 'api':
        return _run_api_model(prompt, run_dir, timeout, phase)
    # R31-01: local/hermes/empty use the same HTTP 3-phase path as api.
    # Do not paper over by flipping config; keep HERMES_BASE unused on this path.
    if distill_backend in ('local', 'hermes', ''):
        return _run_api_model(prompt, run_dir, timeout, phase)
    # DS-01: pinned local/hermes policy must not fall through to CLI/ultra.
    if distill_backend not in ('local', 'hermes', ''):
        if _cli_enabled(phase):
            try:
                return _run_hermes_cli(prompt, run_dir, timeout, phase)
            except Exception as cli_exc:
                if os.environ.get('QSLEEP_DISTILL_NO_FALLBACK', '').strip() == '1':
                    raise
                _log_event(run_dir, 'cli_fallback', phase=phase, error=err_type_and_tail(cli_exc, 240))
        # C-B ULTRA: env-flag opt-in -> council worker; loi -> fallback Qwen/Hermes
        if _ultra_enabled(phase):
            try:
                return _run_hermes_ultra(prompt, run_dir, timeout, phase)
            except Exception as ultra_exc:
                if os.environ.get('QSLEEP_ULTRA_NO_FALLBACK', '').strip() == '1':
                    raise
                _log_event(run_dir, 'ultra_fallback', phase=phase,
                           error=err_type_and_tail(ultra_exc, 240))
    cmd = HERMES_BASE + ['-q', prompt]
    _log_event(run_dir, 'hermes_start', phase=phase, timeout=timeout,
               prompt_chars=len(prompt))
    proc = None
    stdout, stderr = '', ''
    try:
        proc = subprocess.Popen(
            cmd, cwd=str(run_dir),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, encoding='utf-8',
            creationflags=_hidden_process_flags(),
        )
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        if proc is not None:
            try:
                subprocess.run(['taskkill', '/F', '/T', '/PID', str(proc.pid)],
                               capture_output=True, text=True, timeout=15)
            except Exception as kill_exc:
                _log_event(run_dir, 'hermes_kill_tree_failed', phase=phase,
                           pid=proc.pid, error=err_type_and_tail(kill_exc, 240))
            try:
                stdout, stderr = proc.communicate(timeout=5)
            except Exception:
                stdout, stderr = '', ''
        log_path = _write_phase_log(
            run_dir, phase, timeout, 'timeout', stdout or '', stderr or '')
        _log_event(run_dir, 'hermes_timeout', phase=phase, timeout=timeout,
                   log=log_path, stdout=(stdout or '')[-240:],
                   stderr=(stderr or '')[-240:])
        raise RuntimeError('hermes_timeout: phase=%s log=%s' % (phase, log_path))
    except OSError as exc:
        if proc is not None:
            try:
                subprocess.run(['taskkill', '/F', '/T', '/PID', str(proc.pid)],
                               capture_output=True, text=True, timeout=15)
            except Exception as kill_exc:
                _log_event(run_dir, 'hermes_kill_tree_failed', phase=phase,
                           pid=proc.pid, error=err_type_and_tail(kill_exc, 240))
        log_path = _write_phase_log(run_dir, phase, timeout, 'oserror', '', str(exc))
        _log_event(run_dir, 'hermes_oserror', phase=phase, log=log_path,
                   error=err_type_and_tail(exc, 240))
        raise RuntimeError('hermes_oserror: %s log=%s' % (err_type_and_tail(exc, 240), log_path))
    returncode = proc.returncode if proc is not None else 'unknown'
    log_path = _write_phase_log(run_dir, phase, timeout, returncode,
                                stdout or '', stderr or '')
    _log_event(run_dir, 'hermes_exit', phase=phase, code=returncode,
               log=log_path, stdout=(stdout or '')[-240:],
               stderr=(stderr or '')[-240:])
    if returncode != 0:
        if not (stdout or '').strip() and not (stderr or '').strip():
            _log_event(run_dir, 'hermes_crash', phase=phase, code=returncode,
                       log=log_path)
            raise RuntimeError('hermes_crash: empty stdout/stderr, exit=%s, log=%s' % (
                returncode, log_path))
        raise RuntimeError('hermes_exit_%s: %s' % (
            returncode, ((stderr or stdout or '')[-500:])))
    return subprocess.CompletedProcess(cmd, returncode, stdout, stderr)


# --- QSLEEP ULTRA (C-B): route distill sang council worker thay Qwen local ---
# Default OFF; bat bang QSLEEP_ULTRA=1 (moi phase) hoac QSLEEP_ULTRA_<PHASE>=1.
# Worker tra ONLY JSON trong reply chat; QSleep TU ghi output file + validate
# schema TRUOC khi ghi. Moi loi (timeout/malformed/sai schema) raise ve
# _run_hermes de fallback duong Qwen/Hermes cu. KHONG cho worker ghi file
# (giu single-writer cho [Q]).

def _ultra_enabled(phase: str) -> bool:
    if os.environ.get('QSLEEP_ULTRA', '').strip() == '1':
        return True
    return os.environ.get('QSLEEP_ULTRA_%s' % phase.upper(), '').strip() == '1'


def _extract_task_from_prompt(prompt: str) -> dict:
    """Lay task JSON sau marker '=== NHIEM VU ===' (prompt build o step_*)."""
    marker = '=== NHIEM VU ==='
    idx = prompt.rfind(marker)
    if idx == -1:
        return {}
    try:
        return json.loads(prompt[idx + len(marker):].strip())
    except json.JSONDecodeError:
        return {}


def _extract_json_object(text: str) -> dict:
    """Extract the first complete JSON object from plain or fenced output."""
    if not isinstance(text, str) or not text.strip():
        raise ValueError('hermes_stdout_no_json')
    try:
        data = json.loads(text)
        if isinstance(data, dict):
            return data
    except json.JSONDecodeError:
        pass

    decoder = json.JSONDecoder()
    for idx, char in enumerate(text):
        if char != '{':
            continue
        try:
            data, _end = decoder.raw_decode(text[idx:])
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict):
            return data
    raise ValueError('hermes_stdout_no_json_object')


def _require_valid_artifact(data: dict, validator, phase: str) -> dict:
    """Normalize tuple/bool validators and fail loudly before persisting."""
    result = validator(data)
    if isinstance(result, tuple):
        ok = bool(result[0])
        errors = list(result[1] or []) if len(result) > 1 else []
    else:
        ok = bool(result)
        errors = []
    if not ok:
        detail = '; '.join(str(item) for item in errors)[:500]
        raise ValueError('%s_schema_invalid: %s' % (phase, detail or 'validator returned false'))
    return data


def _load_or_recover_hermes_output(proc, output_path: Path, phase: str, validator) -> dict:
    """Prefer a valid tool-written file, otherwise recover validated stdout JSON."""
    file_error = 'missing output file'
    if output_path.exists():
        try:
            data = _read_json(output_path)
            return _require_valid_artifact(data, validator, phase)
        except Exception as exc:
            file_error = err_type_and_tail(exc, 300)
            _log_event(
                output_path.parent,
                'hermes_file_output_invalid',
                phase=phase,
                output=output_path.name,
                error=file_error,
            )

    stdout = getattr(proc, 'stdout', '') or ''
    if isinstance(stdout, bytes):
        stdout = stdout.decode('utf-8', 'replace')
    try:
        data = _extract_json_object(str(stdout))
        _require_valid_artifact(data, validator, phase)
    except Exception as exc:
        raise RuntimeError(
            'json_corrupt: phase=%s output=%s file_error=%s stdout_error=%s'
            % (phase, output_path.name, file_error, err_type_and_tail(exc, 300))
        ) from exc

    _write_json_atomic(output_path, data)
    _log_event(
        output_path.parent,
        'hermes_stdout_recovered',
        phase=phase,
        output=output_path.name,
    )
    return data


def _run_hermes_ultra(prompt: str, run_dir: Path, timeout: int, phase: str):
    """C-B: forward prompt verbatim sang council worker qua [A] council_message.

    Payload dung schema that {to,text,timeout_sec[,sender][,model]} — KHONG
    dung 'worker_model'. Validate candidate/audit TRUOC khi ghi file de output
    y het duong Hermes; caller (_run_hermes) fallback Qwen khi ham nay raise.
    """
    import urllib.request
    broker = os.environ.get('QSLEEP_ULTRA_BROKER_URL', 'http://localhost:8083')
    worker = os.environ.get('QSLEEP_ULTRA_WORKER', 'comc')
    model = os.environ.get('QSLEEP_ULTRA_MODEL', '').strip()
    task = _extract_task_from_prompt(prompt)
    output_file = str(task.get('output_file') or ('%s.json' % phase))
    output_path = run_dir / output_file
    worker_text = (
        'QSLEEP ULTRA phase=%s. Thuc hien dung NHIEM VU trong prompt giua hai '
        'marker duoi day. Tra loi bang DUY NHAT mot JSON object dung schema '
        'output cua nhiem vu (khong markdown fence, khong giai thich, KHONG '
        'ghi file - he thong tu ghi %s).\n'
        '--- PROMPT BAT DAU ---\n%s\n--- PROMPT KET THUC ---'
        % (phase, output_file, prompt)
    )
    payload = {'to': worker, 'text': worker_text,
               'timeout_sec': max(60, min(int(timeout), 1800))}
    sender = os.environ.get('QSLEEP_ULTRA_SENDER', '').strip()
    if sender:
        payload['sender'] = sender
    if model:
        payload['model'] = model
    _log_event(run_dir, 'ultra_dispatch', phase=phase, worker=worker,
               model=model or 'slot-default', prompt_chars=len(prompt))
    from _http_deadline import read_bounded, urlopen_deadline
    req = urllib.request.Request(
        broker.rstrip('/') + '/api/call/council_message',
        data=json.dumps(payload, ensure_ascii=False).encode('utf-8'),
        headers={'Content-Type': 'application/json'}, method='POST')
    deadline = time.monotonic() + float(payload['timeout_sec'] + 60)
    with urlopen_deadline(req, deadline) as resp:
        raw = json.loads(read_bounded(resp, deadline, 8 * 1024 * 1024, "ULTRA_RESPONSE_INVALID").decode('utf-8', 'replace'))
    if not isinstance(raw, dict) or not raw.get('ok', True):
        raise RuntimeError('ultra_broker_error: %s' % str(raw)[:200])
    reply = ''
    for key in ('reply', 'response', 'result', 'text', 'message'):
        val = raw.get(key)
        if isinstance(val, str) and val.strip():
            reply = val
            break
    if not reply:
        raise RuntimeError('ultra_empty_reply: keys=%s' % ','.join(sorted(raw))[:160])
    data = _extract_json_object(reply)
    # Fidelity gate: validate dung parser downstream TRUOC khi ghi file
    # (artifact_schemas tra (ok, errs) — KHONG raise; phai unpack va tu raise)
    v_ok, v_errs = True, []
    if phase in ('qremer', 'qdreamer2'):
        gids = [str(x) for x in (task.get('grounded_ids') or [])] or _get_grounded_ids(run_dir)
        v_ok, v_errs = validate_candidate(data, gids)
    elif phase == 'qdreamer1':
        v_ok, v_errs = validate_audit(data)
    if not v_ok:
        raise RuntimeError('ultra_schema_invalid: %s' % '; '.join(v_errs)[:240])
    _write_json(output_path, data)
    _log_event(run_dir, 'ultra_done', phase=phase, output=output_file)


def _cli_enabled(phase: str) -> bool:
    """Direct-commandcode distill: QSLEEP_DISTILL_BACKEND=cli (all phases) or
    QSLEEP_DISTILL_<PHASE>=cli."""
    if os.environ.get('QSLEEP_DISTILL_BACKEND', '').strip().lower() == 'cli':
        return True
    return os.environ.get('QSLEEP_DISTILL_%s' % phase.upper(), '').strip().lower() == 'cli'


def _run_hermes_cli(prompt: str, run_dir: Path, timeout: int, phase: str):
    """Q-owned distill via commandcode CLI spawned DIRECTLY (no council broker).
    Worker returns a JSON object; the system validates against the downstream
    schema and writes it — identical output path to Hermes/ultra. Raises on any
    failure so _run_hermes can fall back to Hermes/Qwen (no bad data written)."""
    import shutil
    import subprocess
    # Phase split: FREE laguna-s-2.1-free for qremer/qdreamer2; paid deepseek
    # ONLY for qdreamer1 audit (QSleep quality gate).
    if phase == 'qdreamer1':
        model = (os.environ.get('QSLEEP_AUDIT_MODEL', '').strip()
                 or 'deepseek/deepseek-v4-pro')
    else:
        model = (os.environ.get('QSLEEP_DISTILL_MODEL', '').strip()
                 or 'laguna-s-2.1-free')
    task = _extract_task_from_prompt(prompt)
    output_file = str(task.get('output_file') or ('%s.json' % phase))
    output_path = run_dir / output_file
    # Inline raw_packet.json so the worker never spends a turn opening a file: a
    # file-read turn under a tight --max-turns budget truncates the run before the
    # JSON is emitted (observed cli_empty_reply rc=8). Inlining keeps the CLI
    # distill single-turn + deterministic; grounding ids stay verifiable because
    # the raw content is present verbatim in the prompt.
    raw_inline = ''
    rp = task.get('raw_packet_path')
    if rp:
        try:
            rp_path = Path(rp)
            if not rp_path.is_absolute():
                rp_path = run_dir / rp_path.name
            if rp_path.is_file():
                raw_inline = rp_path.read_text(encoding='utf-8')
        except (OSError, UnicodeError):
            raw_inline = ''
    worker_text = (
        'QSLEEP DISTILL phase=%s. Thuc hien dung NHIEM VU trong prompt giua hai '
        'marker duoi day. Tra loi bang DUY NHAT mot JSON object dung schema '
        'output cua nhiem vu (khong markdown fence, khong giai thich, KHONG '
        'ghi file - he thong tu ghi %s; KHONG mo file - moi du lieu da inline).\n'
        '--- PROMPT BAT DAU ---\n%s\n--- PROMPT KET THUC ---'
        % (phase, output_file, prompt)
    )
    if raw_inline:
        worker_text += (
            '\n--- RAW_PACKET (noi dung day du cua raw_packet.json, dung de '
            'ground source_ids; KHONG can mo file) ---\n%s' % raw_inline
        )
    # Bypass the npm .cmd shim (cmd.exe truncates multi-line -p at first newline);
    # invoke the node entrypoint directly so the full prompt survives.
    node = shutil.which('node') or 'node'
    appdata = os.environ.get('APPDATA', '')
    entry = os.path.join(appdata, 'npm', 'node_modules', 'command-code',
                         'dist', 'index.mjs') if appdata else ''
    flags = ['-m', model, '--trust', '--auto-accept', '--yolo',
             '--skip-onboarding', '--max-turns', '4']
    if entry and os.path.exists(entry):
        argv = [node, entry, '-p', worker_text] + flags
    else:
        cc = shutil.which('commandcode') or 'commandcode'
        argv = [cc, '-p', worker_text.replace('\n', '  |  ')] + flags
    _log_event(run_dir, 'cli_dispatch', phase=phase, model=model,
               prompt_chars=len(prompt))
    proc = subprocess.run(
        argv, capture_output=True, text=True, encoding='utf-8', errors='replace',
        timeout=max(60, min(int(timeout), 1800)),
        creationflags=_hidden_process_flags(),
    )
    reply = (proc.stdout or '').strip()
    if not reply:
        raise RuntimeError('cli_empty_reply: rc=%s %s'
                           % (proc.returncode, (proc.stderr or '')[:160]))
    data = _extract_json_object(reply)
    v_ok, v_errs = True, []
    if phase in ('qremer', 'qdreamer2'):
        gids = [str(x) for x in (task.get('grounded_ids') or [])] or _get_grounded_ids(run_dir)
        v_ok, v_errs = validate_candidate(data, gids)
    elif phase == 'qdreamer1':
        v_ok, v_errs = validate_audit(data)
    if not v_ok:
        raise RuntimeError('cli_schema_invalid: %s' % '; '.join(v_errs)[:240])
    _write_json(output_path, data)
    _log_event(run_dir, 'cli_done', phase=phase, output=output_file)
    return subprocess.CompletedProcess(['ultra', phase], 0, reply[:2000], '')

def _load_meta(run_dir: Path) -> dict:
    meta_path = run_dir / 'cluster_meta.json'
    try:
        return _read_json(meta_path) if meta_path.exists() else {}
    except (OSError, json.JSONDecodeError, UnicodeError):
        return {}


def _valid_candidate_path(path: Path, grounded_ids: list) -> bool:
    try:
        return bool(validate_candidate(_read_json(path), grounded_ids)[0])
    except (OSError, json.JSONDecodeError, UnicodeError, TypeError, ValueError):
        return False


def _valid_audit_path(path: Path) -> bool:
    try:
        return bool(validate_audit(_read_json(path))[0])
    except (OSError, json.JSONDecodeError, UnicodeError, TypeError, ValueError):
        return False


def _resume_artifacts(run_dir: Path, grounded_ids: list) -> tuple:
    marker = run_dir / 'audit_clean.marker'
    if marker.exists():
        try:
            marked = _read_json(marker)
            candidate = Path(marked.get('final_candidate') or '')
            audit = Path(marked.get('final_audit') or '')
            if (candidate.is_file() and audit.is_file()
                    and _valid_candidate_path(candidate, grounded_ids)
                    and _valid_audit_path(audit)):
                # DS-05: structure-only is not enough; require overall=pass.
                # R31-02: bind marker/candidate/audit version + source/policy hash.
                audit_obj = _read_json(audit)
                if (audit_obj.get('overall') == 'pass'
                        and _versions_aligned(marked, candidate, audit_obj)
                        and _hashes_bound(marked, candidate, run_dir)):
                    return candidate, audit, True
        except (OSError, json.JSONDecodeError, TypeError):
            pass
    candidates = sorted(run_dir.glob('candidate.v*.json'))
    for candidate in reversed(candidates):
        if not _valid_candidate_path(candidate, grounded_ids):
            continue
        version = candidate.stem.rsplit('.v', 1)[-1]
        audit = run_dir / ('audit.v%s.json' % version)
        return candidate, audit if audit.is_file() and _valid_audit_path(audit) else None, False
    return None, None, False


_CREATE_TIME = None


def _own_create_time():
    """Resolve the birth probe from this install; failed loads remain retryable."""
    global _CREATE_TIME
    try:
        probe = _CREATE_TIME
        if probe is None:
            import importlib.util
            path = Path(__file__).resolve().parents[1] / "ledger" / "process_identity.py"
            spec = importlib.util.spec_from_file_location("_loop_process_identity", path)
            if spec is None or spec.loader is None:
                return None
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            probe = module.process_create_time
        result = probe(os.getpid())
        _CREATE_TIME = probe
        return result
    except Exception:
        return None


def _update_meta(run_dir: Path, **kwargs) -> dict:
    """Doc-cap nhat-ghi cluster_meta.json, tra dict moi."""
    meta_path = run_dir / 'cluster_meta.json'
    meta = _load_meta(run_dir)
    meta.update(kwargs)
    meta['updated_at'] = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    _write_json(meta_path, meta)
    # P-panel: ghi qsleep_progress.json + qsleep.log (global ledger) cho UI Model-activity
    try:
        import os as _os
        _led = run_dir.resolve().parent.parent / 'ledger'
        _st = meta.get('status')
        # Fix-K 2026-08-20: progress PHAI mang PID. 'running' o day chi suy ra tu
        # status, nen khi tien trinh bi kill giua mot buoc (vd qdre1_running) khong
        # ai ghi lai va qsleep_progress.json treo running:true VINH VIEN. Su co that:
        # run qs-20260820-074458-b51e chet giua qdre1 luc 00:47:24Z, qwake.gc_stale_runs
        # da chuyen run dir sang runs/_failed/ nhung progress van bao dang chay - 11.5
        # gio sau UI Model-activity va moi consumer cua /api/... van thay qsleep BUSY.
        # Co pid thi A3c sweep trong clm_qnight_runner hoi duoc 'chu con song khong'.
        _prog = {'running': _st not in ('audit_clean', 'stopped', 'shutdown', None),
                 'job': 'qsleep', 'step': _st, 'cluster': meta.get('cluster_id'),
                 'pid': os.getpid(),
                 'create_time': _own_create_time(),
                 'loop': meta.get('loop_count'), 'updated_at': meta['updated_at']}
        _tmp = _led / 'qsleep_progress.json.tmp'
        _tmp.write_text(json.dumps(_prog, ensure_ascii=False), encoding='utf-8')
        _os.replace(str(_tmp), str(_led / 'qsleep_progress.json'))
        with open(_led / 'qsleep.log', 'a', encoding='utf-8') as _f:
            _f.write('[%s] step=%s cluster=%s loop=%s%s' % (
                _display_clock(), _st, str(meta.get('cluster_id'))[:28], meta.get('loop_count'), chr(10)))
    except Exception:
        pass
    return meta


# ---------------------------------------------------------------------------
# steps
# ---------------------------------------------------------------------------

def step_qremer(run_dir: Path, raw_packet_path: Path,
                skill_dir: Path, cluster_id: str) -> Path:
    """QRemer: doc skill .md, goi Hermes, doc candidate.v001.json, validate."""
    skill_body = _load_skill(skill_dir, 'qremer.skill.md')
    _update_meta(run_dir, status='qremer_running')
    grounded_ids = _get_grounded_ids(run_dir)
    task = json.dumps({
        'phase': 'qremer',
        'cluster_id': cluster_id,
        'raw_packet_path': str(raw_packet_path),
        'grounded_ids': grounded_ids,
        'output_file': 'candidate.v001.json',
    }, ensure_ascii=False)
    prompt = skill_body + '\n=== NHIEM VU ===\n' + task
    proc = _run_hermes(prompt, run_dir, phase='qremer')

    out = run_dir / 'candidate.v001.json'
    cand = _load_or_recover_hermes_output(
        proc,
        out,
        'qremer',
        lambda data: validate_candidate(data, grounded_ids),
    )
    # Stamp deterministic cluster_id (do not trust a model echo), revalidate,
    # then publish atomically.
    cand['cluster_id'] = cluster_id
    _require_valid_artifact(
        cand,
        lambda data: validate_candidate(data, grounded_ids),
        'qremer',
    )
    _write_json_atomic(out, cand)
    _update_meta(run_dir, latest_candidate=str(out), status='qremer_done')
    return out


def step_qdreamer1(run_dir: Path, candidate_path: Path,
                   raw_packet_path: Path, skill_dir: Path) -> Path:
    """QDreamer1: audit candidate -> audit.vNNN.json."""
    skill_body = _load_skill(skill_dir, 'qdreamer1.skill.md')
    _update_meta(run_dir, status='qdre1_running')
    ver = candidate_path.stem.rsplit('.v', 1)[-1]
    audit_file = f'audit.v{ver}.json'
    cand = _read_json(candidate_path)

    task = json.dumps({
        'phase': 'qdre1_audit',
        'candidate_path': str(candidate_path),
        'candidate': cand,
        'raw_packet_path': str(raw_packet_path),
        'output_file': audit_file,
    }, ensure_ascii=False)
    prompt = skill_body + '\n=== NHIEM VU ===\n' + task
    proc = _run_hermes(prompt, run_dir, phase='qdreamer1')

    out = run_dir / audit_file
    audit = _load_or_recover_hermes_output(
        proc,
        out,
        'qdreamer1',
        validate_audit,
    )
    # Override DETERMINISTIC: grounding + extractive-evidence (khong tin LLM phan;
    # grounding la phep kiem xac dinh, KHONG de model judgment - theo core rule).
    grounded = set(_get_grounded_ids(run_dir))
    raw = _read_json(raw_packet_path)
    def _obj_text(obj: dict) -> str:
        # Field-name-agnostic: gom MOI gia tri chuoi cua object -> ho tro ca ban
        # trimmed '*_excerpt' lan ban day du. (Bug cu: doc cung 'user_prompt'/'point'/
        # 'chunk_text' trong khi raw_packet dung '*_excerpt' -> text rong -> false-fail.)
        strings = []
        stack = list(reversed(list(obj.values())))
        while stack:
            value = stack.pop()
            if isinstance(value, str):
                strings.append(value)
            elif isinstance(value, dict):
                stack.extend(reversed(list(value.values())))
            elif isinstance(value, list):
                stack.extend(reversed(value))
        return ' '.join(strings)

    text_by_id: dict = {}
    for _grp in ('raw_turns', 'distilled_points', 'rag_chunks', 'vector_chunks'):
        for _obj in raw.get(_grp, []):
            if not isinstance(_obj, dict):
                continue
            ident = _obj.get('id', _obj.get('_id'))
            if ident is None:
                continue
            _k = str(ident)
            content = _obj_text(_obj)
            text_by_id[_k] = text_by_id.get(_k, '') + ' ' + content
            namespace = {'raw_turns': 'raw', 'distilled_points': 'point',
                         'rag_chunks': 'chunk', 'vector_chunks': 'vector'}[_grp]
            text_by_id[namespace + ':' + _k] = content

    import re as _re
    _MD_DECOR = _re.compile(r'[*`#|>_~\\\[\]()]+')

    def _norm(s: str) -> str:
        # Strip markdown decorators + punctuation -> substring check ben vung
        # (tranh false-fail do escape/quote/whitespace; van bat paraphrase that).
        s = _MD_DECOR.sub(' ', s or '')
        s = _re.sub(r'[^\w\s]', ' ', s, flags=_re.UNICODE)
        return ' '.join(s.split()).lower()

    findings = cand.get('findings', [])
    for entry in audit.get('findings_audit', []):
        idx = entry.get('finding_index')
        if isinstance(idx, bool) or not isinstance(idx, int) or idx < 0 or idx >= len(findings):
            continue
        f = findings[idx]
        sids = {str(s) for s in (f.get('source_ids') or [])}
        gset = _expand_grounded_ids(set(str(g) for g in grounded))
        is_grounded = bool(sids) and all(_grounding_keys(s) & gset for s in sids)
        def _text_for(sid: str) -> str:
            if sid in text_by_id:
                return text_by_id[sid]
            # Typed refs cannot borrow source text from another namespace.
            if ':' in sid:
                return ''
            keys = _grounding_keys(sid)
            return next((text_by_id[k] for k in sorted(keys) if k in text_by_id), '')
        src = _norm(' '.join(_text_for(s) for s in sids))
        ev = _norm(f.get('evidence_snippet', ''))
        ev_match = bool(src) and bool(ev) and ev in src
        entry['evidence_matches'] = ev_match
        ptype = f.get('point_type')
        # DS-03: keep the LLM semantic verdict before the deterministic overwrite.
        entry['semantic_audit_status'] = entry.get('audit_status')
        # DETERMINISTIC gate (khong tin LLM phan):
        #  - ungrounded -> fail (QDreamer2 sua source_ids hoac bo finding)
        #  - extractive + evidence khong khop -> fail (QDreamer2 sua evidence/bo)
        #  - abstractive/corrective: paraphrase cho phep -> warn (van grounded)
        if not is_grounded:
            entry['audit_status'] = 'fail'
            entry['notes'] = 'source_ids not grounded'
        elif ptype == 'extractive' and not ev_match:
            entry['audit_status'] = 'fail'
            entry['notes'] = 'extractive evidence_snippet not found in source content'
        elif not ev_match:
            entry['audit_status'] = 'warn'
            entry['notes'] = 'grounded; evidence paraphrased (abstractive/corrective)'
        else:
            entry['audit_status'] = 'pass'
            entry['notes'] = 'grounded + evidence matched'
        # Combine semantic+deterministic: never revive semantic-fail -> pass.
        if entry.get('semantic_audit_status') == 'fail' and entry.get('audit_status') != 'fail':
            entry['audit_status'] = 'fail'
            entry['notes'] = (str(entry.get('notes') or '') + '; semantic fail kept').strip('; ')
    fa = audit.get('findings_audit', [])
    if not findings:
        audit['findings_audit'] = []
        audit['overall'] = 'pass'
        audit['terminal_reason'] = 'no_actionable_findings'
    else:
        # DS-02: every finding must have an audit entry; missing coverage is fail.
        covered = {
            e.get('finding_index')
            for e in fa
            if isinstance(e, dict) and isinstance(e.get('finding_index'), int)
            and not isinstance(e.get('finding_index'), bool)
        }
        missing = [i for i in range(len(findings)) if i not in covered]
        if missing:
            for i in missing:
                fa.append({
                    'finding_index': i,
                    'source_ids_grounded': False,
                    'evidence_matches': False,
                    'audit_status': 'fail',
                    'notes': 'missing findings_audit entry',
                    'semantic_audit_status': 'fail',
                })
            audit['findings_audit'] = fa
            audit['overall'] = 'needs_fix'
            audit['terminal_reason'] = 'incomplete_findings_audit'
        else:
            audit['overall'] = 'needs_fix' if any(
                e.get('audit_status') == 'fail' for e in fa) else 'pass'
    audit['candidate_version'] = audit.get('candidate_version') or ('v' + ver)
    audit['audit_version'] = audit.get('audit_version') or ('v' + ver)
    _require_valid_artifact(audit, validate_audit, 'qdreamer1')
    _write_json_atomic(out, audit)
    persisted = _read_json(out)
    _require_valid_artifact(persisted, validate_audit, 'qdreamer1')
    _update_meta(run_dir, latest_audit=str(out), status='qdre1_done')
    return out


def step_qdreamer2(run_dir: Path, candidate_path: Path, audit_path: Path,
                   raw_packet_path: Path, skill_dir: Path) -> Path:
    """QDreamer2: overall='pass' -> set audit_clean; else -> candidate.vNext."""
    skill_body = _load_skill(skill_dir, 'qdreamer2.skill.md')
    _update_meta(run_dir, status='qdre2_running')
    audit = _read_json(audit_path)
    grounded_ids = _get_grounded_ids(run_dir)

    if audit.get('overall') == 'pass':
        # Finalize: stamp status + cluster_id xac dinh vao candidate cuoi
        cid = _load_meta(run_dir).get('cluster_id', 'unknown')
        final_cand = _read_json(candidate_path)
        final_cand['status'] = 'audit_clean'
        final_cand['cluster_id'] = cid
        _write_json(candidate_path, final_cand)
        marker = run_dir / 'audit_clean.marker'
        source_path = raw_packet_path if raw_packet_path.is_file() else candidate_path
        _write_json(marker, {
            'status': 'audit_clean',
            'final_candidate': str(candidate_path),
            'final_audit': str(audit_path),
            'version': candidate_path.stem.rsplit('.v', 1)[-1],
            'candidate_hash': _sha256_file(candidate_path),
            'source_hash': _sha256_file(source_path),
            'policy_hash': _audit_policy_hash(),
            'finalized_at': datetime.utcnow().isoformat() + 'Z',
        })
        _update_meta(
            run_dir,
            status='audit_clean',
            final_candidate=str(candidate_path),
            latest_audit=str(audit_path),
        )
        return marker

    # needs_fix: sinh candidate next version
    next_ver = _next_version(candidate_path.stem)
    next_candidate_file = f'candidate.{next_ver}.json'
    cur_cand = _read_json(candidate_path)

    task = json.dumps({
        'phase': 'qdre2_fix',
        'current_candidate_path': str(candidate_path),
        'current_candidate': cur_cand,
        'audit_path': str(audit_path),
        'audit': audit,
        'raw_packet_path': str(raw_packet_path),
        'grounded_ids': grounded_ids,
        'output_file': next_candidate_file,
    }, ensure_ascii=False)
    prompt = skill_body + '\n=== NHIEM VU ===\n' + task
    proc = _run_hermes(prompt, run_dir, phase='qdreamer2')

    out = run_dir / next_candidate_file
    next_cand = _load_or_recover_hermes_output(
        proc,
        out,
        'qdreamer2',
        lambda data: validate_candidate(data, grounded_ids),
    )
    # Stamp deterministic cluster_id, revalidate and publish atomically.
    next_cand['cluster_id'] = _load_meta(run_dir).get('cluster_id', 'unknown')
    _require_valid_artifact(
        next_cand,
        lambda data: validate_candidate(data, grounded_ids),
        'qdreamer2',
    )
    _write_json_atomic(out, next_cand)
    _update_meta(run_dir, latest_candidate=str(out), status=f'qdre2_fix_{next_ver}')
    return out


def _repair_stalled(previous: dict, updated: dict, audit: dict) -> bool:
    """Stop only when every audited failure survives the proposed repair.

    For an extractive evidence mismatch, changing confidence/point text cannot
    fix the fault: the quote, its sources or the finding type must change.
    Removed or materially changed failures still go through the normal audit.
    """
    if audit.get('overall') != 'needs_fix':
        return False
    before = previous.get('findings', [])
    after = updated.get('findings', [])
    failures = [e for e in audit.get('findings_audit', [])
                if e.get('audit_status') == 'fail']
    if not failures:
        return False

    def signature(finding, evidence_only):
        fields = ('point_type', 'evidence_snippet') if evidence_only else (
            'subject', 'point', 'point_type', 'confidence', 'evidence_snippet')
        value = {name: finding.get(name) for name in fields}
        value['source_ids'] = sorted({str(s) for s in finding.get('source_ids', [])})
        return json.dumps(value, sort_keys=True, ensure_ascii=False)

    for entry in failures:
        index = entry.get('finding_index')
        if isinstance(index, bool) or not isinstance(index, int) or not 0 <= index < len(before):
            return False
        finding = before[index]
        evidence_only = (finding.get('point_type') == 'extractive'
                         and entry.get('evidence_matches') is False)
        old = signature(finding, evidence_only)
        if not any(signature(item, evidence_only) == old for item in after):
            return False
    return True


# ---------------------------------------------------------------------------
# loop
# ---------------------------------------------------------------------------

@trace_stage('model_loop', failed_result=lambda result: result.get("status") != "audit_clean")
def loop_until_clean(run_dir: Path, skill_dir: Path,
                     max_versions: int = 8, should_abort=None) -> dict:
    """Vong lap chinh:
    v001: qremer -> qdre1 (audit) -> qdre2 (finalize | fix -> v002).
    vNNN: qdre1 -> qdre2 (finalize | fix -> vNNN+1).
    Dung khi audit pass hoac stop_conditions trigger.
    """
    run_dir = Path(run_dir).resolve()
    skill_dir = Path(skill_dir).resolve()
    raw_packet_path = run_dir / 'raw_packet.json'

    if not raw_packet_path.exists():
        raise FileNotFoundError(f'Thieu raw_packet.json trong {run_dir}')

    # Khoi tao cluster_meta.json neu chua co
    meta_path = run_dir / 'cluster_meta.json'
    if not meta_path.exists():
        _write_json(meta_path, {
            'cluster_id': 'unknown',
            'loop_count': 0,
            'latest_candidate': None,
            'latest_audit': None,
            'final_candidate': None,
            'status': 'initialized',
            'stopped_reason': None,
            'bail_out': False,
            'created_at': datetime.utcnow().isoformat() + 'Z',
            'updated_at': datetime.utcnow().isoformat() + 'Z',
        })

    # cluster_id la transform xac dinh tu machine_report (khong tin model echo)
    _report = _read_json(run_dir / 'machine_report.json') if (run_dir / 'machine_report.json').exists() else {}
    cluster_id = str(_report.get('cluster_id') or 'unknown')
    _update_meta(run_dir, cluster_id=cluster_id)

    state = {
        'loop_count': 0,
        'audit_fail_count': 0,
        'json_error_count': 0,
        'consecutive_alien_source_id': 0,
        'max_versions': max_versions,
        'max_consecutive_audit_fail': int(os.environ.get('QSLEEP_MAX_AUDIT_FAILS', '5')),
    }
    def cancelled():
        if should_abort is not None and should_abort():
            _update_meta(run_dir, status='stopped', stopped_reason='lease_lost', bail_out=True)
            return True
        return False

    if cancelled():
        return _load_meta(run_dir)
    grounded_ids = _get_grounded_ids(run_dir)
    candidate_path, resumed_audit, already_clean = _resume_artifacts(run_dir, grounded_ids)
    if already_clean:
        _update_meta(run_dir, status='audit_clean', final_candidate=str(candidate_path), resumed=True)
        return _load_meta(run_dir)
    start_ver = 1
    if candidate_path is not None:
        start_ver = int(candidate_path.stem.rsplit('.v', 1)[-1])
        _update_meta(run_dir, latest_candidate=str(candidate_path), resumed=True)

    for ver in range(start_ver, max_versions + 1):
        if cancelled():
            return _load_meta(run_dir)
        state['loop_count'] = ver
        _update_meta(run_dir, loop_count=ver)

        # -- QRemer: chi khi chua co candidate hop le --
        if candidate_path is None:
            try:
                candidate_path = step_qremer(
                    run_dir, raw_packet_path, skill_dir, cluster_id)
            except Exception as exc:
                return _stop_on_phase_error(run_dir, state, exc)

        if cancelled():
            return _load_meta(run_dir)
        # -- QDreamer1 --
        try:
            if resumed_audit is not None and ver == start_ver:
                audit_path = resumed_audit
                _update_meta(run_dir, latest_audit=str(audit_path), resumed_audit=True)
            else:
                audit_path = step_qdreamer1(
                    run_dir, candidate_path, raw_packet_path, skill_dir)
        except Exception as exc:
            return _stop_on_phase_error(run_dir, state, exc)

        if cancelled():
            return _load_meta(run_dir)
        # -- QDreamer2 --
        try:
            result_path = step_qdreamer2(
                run_dir, candidate_path, audit_path,
                raw_packet_path, skill_dir)
        except Exception as exc:
            return _stop_on_phase_error(run_dir, state, exc)

        if cancelled():
            return _load_meta(run_dir)
        if (run_dir / 'audit_clean.marker').exists():
            _update_meta(
                run_dir,
                status='audit_clean',
                final_candidate=str(candidate_path),
                latest_audit=str(audit_path),
            )
            return _load_meta(run_dir)

        # A repair must change an audited fault before another model round.
        audit = _read_json(audit_path)
        if _repair_stalled(_read_json(candidate_path), _read_json(result_path), audit):
            _update_meta(run_dir, status='stopped', stopped_reason='no_converge',
                         bail_out=True, repair_stall='unchanged_failed_findings',
                         latest_candidate=str(result_path))
            return _load_meta(run_dir)
        candidate_path = result_path
        if audit.get('overall') in ('needs_fix', None):
            state['audit_fail_count'] += 1
        s = check_stop(state)
        if s['should_stop']:
            _update_meta(run_dir, status='stopped',
                         stopped_reason=s['reason'],
                         bail_out=s['bail_out'])
            return _load_meta(run_dir)

    # Het max_versions
    _update_meta(run_dir, status='stopped',
                 stopped_reason='max_versions', bail_out=True)
    return _load_meta(run_dir)
