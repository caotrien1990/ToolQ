#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""model_sync_watchdog — giu cac file cau hinh model dong bo.

Nguon chuan (source of truth):
  - qnight_backend.json (A: distill/QNight) -> dong bo sang qgen_backend.json (C: Ask/heartbeat/gateway fallback)
    va q_agent/state/config.qnight.json (provider store D).
  - qsleep_backend.json (B: QSleep audit, slot rieng) -> dong bo sang q_agent/state/config.qsleep.json.

Watchdog KHONG tao model moi, chi sua lech (drift) ve dung nguon chuan.
Khong bao gio cham vao file secret (*.secret). Source/config hong hoac write loi
se exit khac 0 va log status=error de Scheduled Task fail loud.
"""
import json
import os
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path

HOME = Path(os.environ.get('CLAUDE_MEM_HOME') or Path(__file__).resolve().parents[2])
LED = HOME / 'qsleep' / 'ledger'
STATE_DIR = HOME / 'q_agent' / 'state'
LOG_FILE = LED / 'model_sync_watchdog.log'

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from q_agent.config import ConfigStore
from _qbackend_shim import require_local  # noqa: E402
_toolq_bin = str(Path(__file__).resolve().parents[2] / "bin")
if _toolq_bin not in sys.path:
    sys.path.append(_toolq_bin)
from clm_lib.error_format import err_type_and_tail

QNIGHT_BACKEND = LED / 'qnight_backend.json'
QSLEEP_BACKEND = LED / 'qsleep_backend.json'
QGEN_BACKEND = LED / 'qgen_backend.json'
CFG_QNIGHT = STATE_DIR / 'config.qnight.json'
CFG_QSLEEP = STATE_DIR / 'config.qsleep.json'
CFG_DEFAULT = STATE_DIR / 'config.json'


def _now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _read_json(path):
    if not path.exists():
        raise FileNotFoundError('missing JSON source: %s' % path)
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise ValueError('invalid JSON at %s: %s' % (path, exc)) from exc
    if not isinstance(data, dict):
        raise ValueError('JSON source must be an object: %s' % path)
    return data


def _write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')
    os.replace(tmp, path)


VALID_BACKENDS = {'local', 'api', 'cli'}


def _sync_store(cfg_file, scope, model, actions):
    if not cfg_file.exists():
        raise FileNotFoundError('missing provider config: %s' % cfg_file)
    store = ConfigStore(HOME / 'q_agent', scope=scope)
    cfg = store.load()
    if str(cfg.get('model') or '').strip() == model:
        return
    saved = store.save({'model': model})
    label = scope or 'default'
    actions.append('%s:fix-store-model(v%s)' % (label, saved['state_version']))


def _sync_slot(src_file, marker_file, cfg_file, slot, actions):
    require_local("model_sync", target=slot)
    src = _read_json(src_file)
    backend = str(src.get('backend') or '').strip().lower()
    model = str(src.get('model') or '').strip()
    if backend not in VALID_BACKENDS:
        raise ValueError('%s source has invalid backend: %r' % (slot, backend))
    if backend == 'local' and not model:
        # CHECK-4: a blank local source model is corruption - never propagate it
        # to qgen or re-stamp it. api/cli blanks keep the fail-loud raise below.
        actions.append('%s:skip-blank-model' % slot)
        return
    if backend in ('api', 'cli') and not model:
        raise ValueError('%s source requires a model for backend=%s' % (slot, backend))

    if marker_file is not None:
        marker = _read_json(marker_file) if marker_file.exists() else {}
        if (str(marker.get('backend') or '').strip().lower() != backend or
                str(marker.get('model') or '').strip() != model):
            _write_json(marker_file, {'backend': backend, 'model': model,
                                      'updated_at': _now_iso()})
            actions.append('%s:rewrite-marker' % slot)

    if backend == 'api':
        _sync_store(cfg_file, slot, model, actions)
        if slot == 'qnight':
            _sync_store(CFG_DEFAULT, '', model, actions)


LLAMA_LEDGER = LED / 'llama_launch_8088.json'
LLAMA_PROPS_URL = 'http://127.0.0.1:8088/props'


def _capacity_drift_check(actions):
    """QNIGHT_QREMER400 fix 1b: compare live /props capacity with the launch
    ledger EVERY tick. Log + report drift only - NEVER restart the server and
    NEVER hand-edit the ledger. An out-of-band relaunch on 2026-11-23 shrank
    per-slot n_ctx 32768->2048 (-c 8192 --parallel 4) and the stale ledger hid
    it for 3 days; this check makes that mismatch visible on the next tick.
    Returns a short status; appends to actions ONLY on a problem so the
    existing drift=y/n semantics stay unchanged.
    """
    import re
    import urllib.request
    try:
        with urllib.request.urlopen(LLAMA_PROPS_URL, timeout=10) as resp:
            props = json.loads(resp.read(1024 * 1024).decode('utf-8'))
    except Exception as exc:
        actions.append('llama8088_props_unreachable:%s' % err_type_and_tail(exc, 80))
        return 'props_unreachable'
    gen = props.get('default_generation_settings') or {}
    live_ctx = gen.get('n_ctx')
    live_slots = props.get('total_slots')
    try:
        ledger = json.loads(LLAMA_LEDGER.read_text(encoding='utf-8'))
    except FileNotFoundError:
        actions.append('llama8088_ledger_missing:server_up_without_managed_launch')
        return 'ledger_missing'
    except Exception as exc:
        actions.append('llama8088_ledger_unreadable:%s' % err_type_and_tail(exc, 80))
        return 'ledger_unreadable'
    args = ledger.get('args') or ''
    if isinstance(args, (list, tuple)):
        args = ' '.join(str(a) for a in args)
    args = str(args)
    m_ctx = re.search(r'-c\s+(\d+)', args)
    m_par = re.search(r'--parallel\s+(\d+)', args)
    ledger_ctx = int(m_ctx.group(1)) if m_ctx else None
    ledger_par = int(m_par.group(1)) if m_par else None
    # build b9726 semantics: total -c is split across --parallel slots.
    expect_ctx = (ledger_ctx // ledger_par) if (ledger_ctx and ledger_par) else ledger_ctx
    drift = []
    if expect_ctx is not None and live_ctx != expect_ctx:
        drift.append('n_ctx live=%s ledger=%s' % (live_ctx, expect_ctx))
    if ledger_par is not None and live_slots != ledger_par:
        drift.append('total_slots live=%s ledger=%s' % (live_slots, ledger_par))
    ledger_pid = ledger.get('pid')
    if ledger_pid:
        try:
            import psutil
            if not psutil.pid_exists(int(ledger_pid)):
                drift.append('ledger_pid=%s gone (out-of-band owner?)' % ledger_pid)
        except ImportError:
            pass
        except Exception:
            pass
    if drift:
        actions.append('llama8088_capacity_drift:' + ';'.join(drift))
        return 'drift'
    return 'ok'

def _append_log(line):
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    with LOG_FILE.open('a', encoding='utf-8') as handle:
        handle.write(line + chr(10))


def main():
    actions = []
    _sync_slot(QNIGHT_BACKEND, QGEN_BACKEND, CFG_QNIGHT, 'qnight', actions)
    _sync_slot(QSLEEP_BACKEND, None, CFG_QSLEEP, 'qsleep', actions)
    capacity = _capacity_drift_check(actions)
    drift = 'y' if actions else 'n'
    line = '%s status=ok drift=%s capacity=%s actions=%s' % (
        _now_iso(), drift, capacity, ','.join(actions) if actions else 'none')
    _append_log(line)
    print(line)
    return 0


def _run():
    try:
        return main()
    except Exception as exc:
        error = err_type_and_tail(exc, 240).replace(": ", ":", 1).replace(chr(10), ' ')
        line = '%s status=error drift=unknown error=%s' % (_now_iso(), error)
        try:
            _append_log(line)
        except Exception as log_exc:
            print('watchdog log failure: %s' % log_exc, file=sys.stderr)
        print(line, file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(_run())
