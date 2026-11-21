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


def _append_log(line):
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    with LOG_FILE.open('a', encoding='utf-8') as handle:
        handle.write(line + chr(10))


def main():
    actions = []
    _sync_slot(QNIGHT_BACKEND, QGEN_BACKEND, CFG_QNIGHT, 'qnight', actions)
    _sync_slot(QSLEEP_BACKEND, None, CFG_QSLEEP, 'qsleep', actions)
    drift = 'y' if actions else 'n'
    line = '%s status=ok drift=%s actions=%s' % (
        _now_iso(), drift, ','.join(actions) if actions else 'none')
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
