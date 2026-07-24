"""
Phase 4 Loop Orchestrator — QRemer -> QDreamer1 <-> QDreamer2

Pattern inline Hermes: subprocess run, skill_body + task, doc file JSON output.
"""
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

_build_dir = Path(__file__).parent.resolve()
if str(_build_dir) not in sys.path:
    sys.path.insert(0, str(_build_dir))

from stop_conditions import check as check_stop
from artifact_schemas import validate_candidate, validate_audit

HERMES_BASE = ['hermes', 'chat', '-p', 'qsleep', '-Q', '-t', 'file']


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


def _log_event(run_dir: Path, event: str, **fields) -> None:
    try:
        _led = run_dir.resolve().parent.parent / 'ledger'
        bits = [f'event={event}']
        bits.extend(f'{k}={str(v)[:160]}' for k, v in fields.items())
        with open(_led / 'qsleep.log', 'a', encoding='utf-8') as _f:
            _f.write('[%s] %s%s' % (
                datetime.utcnow().strftime('%H:%M:%S'), ' '.join(bits), chr(10)))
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
        _log_event(run_dir, 'phase_log_write_failed', phase=phase, error=str(exc)[:240])
        return '<phase_log_write_failed:%s>' % str(exc)[:160]


def _classify_phase_error(exc: BaseException) -> str:
    if isinstance(exc, subprocess.TimeoutExpired):
        return 'hermes_timeout'
    msg = str(exc)
    if 'hermes_crash' in msg:
        return 'hermes_crash'
    if 'hermes_exit_' in msg:
        return 'hermes_exit'
    return 'json_corrupt'


def _next_version(stem: str) -> str:
    """candidate.v001 -> v002"""
    parts = stem.rsplit('.v', 1)
    ver = int(parts[-1])
    return f'v{ver + 1:03d}'


def _get_grounded_ids(run_dir: Path) -> list:
    """Doc machine_report.json, gom raw_ids + distilled_point_ids +
    rag_chunk_ids + vector_chunk_ids thanh list str."""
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
    return sorted(filter(None, ids))


def _run_hermes(prompt: str, run_dir: Path, timeout: int = 900, phase: str = 'hermes'):
    """Goi Hermes inline KHONG qua -s registry. Hermes ghi file bang file tool."""
    timeout = int(os.environ.get(
        f'QSLEEP_{phase.upper()}_TIMEOUT_SEC',
        os.environ.get('QSLEEP_HERMES_TIMEOUT_SEC', str(timeout)),
    ))
    cmd = HERMES_BASE + ['-q', prompt]
    _log_event(run_dir, 'hermes_start', phase=phase, timeout=timeout,
               prompt_chars=len(prompt))
    try:
        res = subprocess.run(
            cmd, cwd=str(run_dir),
            capture_output=True, text=True, encoding='utf-8',
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        log_path = _write_phase_log(
            run_dir, phase, timeout, 'timeout', exc.stdout or '', exc.stderr or '')
        _log_event(run_dir, 'hermes_timeout', phase=phase, timeout=timeout,
                   log=log_path, stdout=(exc.stdout or '')[-240:],
                   stderr=(exc.stderr or '')[-240:])
        raise
    log_path = _write_phase_log(run_dir, phase, timeout, res.returncode,
                                res.stdout or '', res.stderr or '')
    _log_event(run_dir, 'hermes_exit', phase=phase, code=res.returncode,
               log=log_path, stdout=(res.stdout or '')[-240:],
               stderr=(res.stderr or '')[-240:])
    if res.returncode != 0:
        if not (res.stdout or '').strip() and not (res.stderr or '').strip():
            _log_event(run_dir, 'hermes_crash', phase=phase, code=res.returncode,
                       log=log_path)
            raise RuntimeError('hermes_crash: empty stdout/stderr, exit=%s, log=%s' % (
                res.returncode, log_path))
        raise RuntimeError('hermes_exit_%s: %s' % (
            res.returncode, ((res.stderr or res.stdout or '')[-500:])))
    return res


def _load_meta(run_dir: Path) -> dict:
    meta_path = run_dir / 'cluster_meta.json'
    return _read_json(meta_path) if meta_path.exists() else {}


def _update_meta(run_dir: Path, **kwargs) -> dict:
    """Doc-cap nhat-ghi cluster_meta.json, tra dict moi."""
    meta_path = run_dir / 'cluster_meta.json'
    meta = _load_meta(run_dir)
    meta.update(kwargs)
    meta['updated_at'] = datetime.utcnow().isoformat() + 'Z'
    _write_json(meta_path, meta)
    # P-panel: ghi qsleep_progress.json + qsleep.log (global ledger) cho UI Model-activity
    try:
        import os as _os
        _led = run_dir.resolve().parent.parent / 'ledger'
        _st = meta.get('status')
        _prog = {'running': _st not in ('audit_clean', 'stopped', 'shutdown', None),
                 'job': 'qsleep', 'step': _st, 'cluster': meta.get('cluster_id'),
                 'loop': meta.get('loop_count'), 'updated_at': meta['updated_at']}
        _tmp = _led / 'qsleep_progress.json.tmp'
        _tmp.write_text(json.dumps(_prog, ensure_ascii=False), encoding='utf-8')
        _os.replace(str(_tmp), str(_led / 'qsleep_progress.json'))
        with open(_led / 'qsleep.log', 'a', encoding='utf-8') as _f:
            _f.write('[%s] step=%s cluster=%s loop=%s%s' % (
                datetime.utcnow().strftime('%H:%M:%S'), _st, str(meta.get('cluster_id'))[:28], meta.get('loop_count'), chr(10)))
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
    _run_hermes(prompt, run_dir, phase='qremer')

    out = run_dir / 'candidate.v001.json'
    if not out.exists():
        raise RuntimeError(f'json_corrupt: Hermes khong sinh {out}')

    cand = _read_json(out)
    validate_candidate(cand, grounded_ids)
    # Stamp cluster_id xac dinh (khong tin model echo)
    cand['cluster_id'] = cluster_id
    _write_json(out, cand)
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
    _run_hermes(prompt, run_dir, phase='qdreamer1')

    out = run_dir / audit_file
    if not out.exists():
        raise RuntimeError(f'json_corrupt: Hermes khong sinh {out}')

    audit = _read_json(out)
    validate_audit(audit)
    # Override DETERMINISTIC: grounding + extractive-evidence (khong tin LLM phan;
    # grounding la phep kiem xac dinh, KHONG de model judgment - theo core rule).
    grounded = set(_get_grounded_ids(run_dir))
    raw = _read_json(raw_packet_path)
    def _obj_text(obj: dict) -> str:
        # Field-name-agnostic: gom MOI gia tri chuoi cua object -> ho tro ca ban
        # trimmed '*_excerpt' lan ban day du. (Bug cu: doc cung 'user_prompt'/'point'/
        # 'chunk_text' trong khi raw_packet dung '*_excerpt' -> text rong -> false-fail.)
        return ' '.join(str(v) for v in obj.values() if isinstance(v, str))

    text_by_id: dict = {}
    for _grp in ('raw_turns', 'distilled_points', 'rag_chunks', 'vector_chunks'):
        for _obj in raw.get(_grp, []):
            if not isinstance(_obj, dict):
                continue
            _k = str(_obj.get('id'))
            text_by_id[_k] = text_by_id.get(_k, '') + ' ' + _obj_text(_obj)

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
        if not isinstance(idx, int) or idx < 0 or idx >= len(findings):
            continue
        f = findings[idx]
        sids = {str(s) for s in (f.get('source_ids') or [])}
        is_grounded = bool(sids) and sids.issubset(grounded)
        entry['source_ids_grounded'] = is_grounded
        src = _norm(' '.join(text_by_id.get(s, '') for s in sids))
        ev = _norm(f.get('evidence_snippet', ''))
        ev_match = bool(src) and bool(ev) and ev in src
        entry['evidence_matches'] = ev_match
        ptype = f.get('point_type')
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
    fa = audit.get('findings_audit', [])
    audit['overall'] = 'needs_fix' if any(
        e.get('audit_status') == 'fail' for e in fa) else ('pass' if fa else 'needs_fix')
    _write_json(out, audit)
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
        # ghi marker, cap nhat meta
        marker = run_dir / 'audit_clean.marker'
        _write_json(marker, {
            'status': 'audit_clean',
            'final_candidate': str(candidate_path),
            'final_audit': str(audit_path),
            'version': candidate_path.stem.rsplit('.v', 1)[-1],
            'finalized_at': datetime.utcnow().isoformat() + 'Z',
        })
        _update_meta(run_dir, status='audit_clean',
                     final_candidate=str(candidate_path))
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
    _run_hermes(prompt, run_dir, phase='qdreamer2')

    out = run_dir / next_candidate_file
    if not out.exists():
        raise RuntimeError(f'json_corrupt: Hermes khong sinh {out}')

    next_cand = _read_json(out)
    validate_candidate(next_cand, grounded_ids)
    # Stamp cluster_id xac dinh
    next_cand['cluster_id'] = _load_meta(run_dir).get('cluster_id', 'unknown')
    _write_json(out, next_cand)
    _update_meta(run_dir, latest_candidate=str(out), status=f'qdre2_fix_{next_ver}')
    return out


# ---------------------------------------------------------------------------
# loop
# ---------------------------------------------------------------------------

def loop_until_clean(run_dir: Path, skill_dir: Path,
                     max_versions: int = 8) -> dict:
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
    candidate_path = None

    for ver in range(1, max_versions + 1):
        state['loop_count'] = ver
        _update_meta(run_dir, loop_count=ver)

        # -- QRemer: chi v001 --
        if ver == 1:
            try:
                candidate_path = step_qremer(
                    run_dir, raw_packet_path, skill_dir, cluster_id)
            except Exception as exc:
                state['json_error_count'] += 1
                reason = _classify_phase_error(exc)
                _update_meta(run_dir, last_error=str(exc), last_error_reason=reason)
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

        # -- QDreamer1 --
        try:
            audit_path = step_qdreamer1(
                run_dir, candidate_path, raw_packet_path, skill_dir)
        except Exception as exc:
            state['json_error_count'] += 1
            reason = _classify_phase_error(exc)
            _update_meta(run_dir, last_error=str(exc), last_error_reason=reason)
            s = check_stop(state)
            if s['should_stop']:
                _update_meta(run_dir, status='stopped',
                             stopped_reason=s['reason'],
                             bail_out=s['bail_out'])
                return _load_meta(run_dir)
            _update_meta(run_dir, status='stopped',
                         stopped_reason=reason, bail_out=True)
            return _load_meta(run_dir)

        # -- QDreamer2 --
        try:
            result_path = step_qdreamer2(
                run_dir, candidate_path, audit_path,
                raw_packet_path, skill_dir)
        except Exception as exc:
            state['json_error_count'] += 1
            reason = _classify_phase_error(exc)
            _update_meta(run_dir, last_error=str(exc), last_error_reason=reason)
            s = check_stop(state)
            if s['should_stop']:
                _update_meta(run_dir, status='stopped',
                             stopped_reason=s['reason'],
                             bail_out=s['bail_out'])
                return _load_meta(run_dir)
            _update_meta(run_dir, status='stopped',
                         stopped_reason=reason, bail_out=True)
            return _load_meta(run_dir)

        # Kiem tra audit_clean marker
        if (run_dir / 'audit_clean.marker').exists():
            return _load_meta(run_dir)

        # Chuan bi vong tiep
        candidate_path = result_path
        audit = _read_json(audit_path)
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
