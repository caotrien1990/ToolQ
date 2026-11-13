"""Resident-owned outcomes. Only the resident writes this accounting state."""
from datetime import datetime, timezone
import json
import re

from clm_lib.qnight_pass import classify, count_transition
from clm_lib.runlock import owner_state
from qsleep.state_io import _open_json_reader, atomic_write_json, read_json

_TOKEN = re.compile("[0-9a-f]{32}")


def epoch(value):
    if isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    return float(value)


def load_book(ledger):
    path = ledger / "resident_pass_accounting.json"
    try:
        with _open_json_reader(path) as stream:
            book = json.load(stream)
    except FileNotFoundError:
        return {"applied": {}, "counts": {}, "debt": {}, "parks": {}}
    if not isinstance(book, dict) or not all(isinstance(book.get(k), dict)
                                             for k in ("applied", "counts", "debt", "parks")):
        raise ValueError("QNIGHT_PASS_BOOK_INVALID")
    return book


def save_book(ledger, book):
    atomic_write_json(ledger / "resident_pass_accounting.json", book)


def result_body(record):
    key = "evidence" if record.get("final") is False else "summary"
    value = record.get(key)
    return value if isinstance(value, dict) else {}


def inferred_rc(summary):
    if summary.get("failed_phases") or summary.get("ok") is False:
        return 1
    if summary.get("deferred_phases"):
        return 75
    return 0 if summary.get("ok") is True else 1


def decide(ledger, record, rc, killed, now, since=None):
    body = result_body(record)
    metrics = body.get("calibration") or {}
    progress = body.get("progress") or {}
    last = progress.get("last_completed_at")
    cluster = progress.get("with_qsleep") and progress.get("completed_clusters", 0) > 0
    if killed and last is None and since is not None:
        # Mixed mode runner: only a completion inside this invocation is admissible.
        from clm_lib.qnight_history import cluster_times
        from qsleep.state_io import read_json
        cfg = read_json(ledger / "qsleep_backend.json") or {}
        stamps = cluster_times(ledger, cfg.get("backend"), cfg.get("model"), since)
        last = max((t for t in stamps if t <= now), default=None)
        cluster = last is not None
    age = now - epoch(last) if last is not None else None
    threshold = metrics.get("fresh_seconds", 1696.27) if cluster else metrics.get("phase_fresh_seconds")
    outcome, rule = classify(record, rc, killed=killed, completion_age=age,
                             fresh_seconds=threshold or 0.)
    return outcome, rule, age, threshold


def account(ledger, book, token, record, rc, killed, now, *, source,
            run_id=None, since=None, stdout="", stderr="", snapshot=None, normal_post=True, run_error=None):
    if not _TOKEN.fullmatch(token):
        raise ValueError("QNIGHT_PASS_TOKEN_INVALID")
    if token in book["applied"]:
        return book["applied"][token]
    body = result_body(record)
    kind, rule, age, threshold = decide(ledger, record, rc, killed, now, since)
    counts, alarms = count_transition(book["counts"], kind, rule)
    cause = None
    if killed and (rc == "timeout" or run_error in ("timeout", "kick_timeout") or source == "startup_sweep"):
        cause = "timeout_progressing" if age is not None and 0 <= age <= (threshold or 0) else "timeout_stalled"
    elif killed:
        cause = "crash"
    pending = bool((body.get("state_publication") or {}).get("pending"))
    stamp = record.get("timestamp")
    close = (max(0., now - epoch(stamp)) if source != "startup_sweep" and record.get("final") is True and stamp and
             body.get("outcome") in ("budget_exhausted", "stalled_unhealthy") else None)
    item = dict(run_id=record.get("run_id") or run_id, outcome=kind, rule=rule, cause=cause,
                owner_key=body.get("owner_key"), accounted_at=now, counts=counts, alarms=alarms, pending=pending, summary_source=source,
                closing_seconds=close, fingerprint=(body.get("calibration") or {}).get("fingerprint"))
    if killed:
        path = ledger / "qnight_pass_results" / (token + ".terminal.json")
        reference = token + ".json" if record.get("final") is not False and record.get("summary") and source != "stdout" else None
        atomic_write_json(path, {**item, "token": token, "final": False, "record_type": "resident_terminal",
                          "timestamp": datetime.fromtimestamp(now, timezone.utc).isoformat(),
                          "normal_post": normal_post,
                          "evidence": record, "state_snapshot": snapshot or {}, "final_reference": reference,
                          "completion_age_s": age, "fresh_seconds": threshold,
                          "stdout_tail": stdout[-500:], "stderr_tail": stderr[-500:]})
    return _apply_decision(ledger, book, token, item, record, normal_post)


def _apply_decision(ledger, book, token, item, record, normal_post):
    """Apply to memory only after the journaled outcome reaches the durable book."""
    kind = item["outcome"]
    done = list(result_body(record).get("done") or [])
    owes = (kind == "completed" and normal_post) or kind == "budget_exhausted"
    if kind == "deferred_phase":
        owes = bool(done) and record.get("final") is not False
    elif kind in ("interrupted_progressing", "interrupted_paused"):
        owes = bool(done)
    debt = dict(book["debt"])
    if owes:
        debt[token] = {"done": done, "pending": item["pending"]}
    updated = dict(book, applied={**book["applied"], token: item},
                   counts=item["counts"], debt=debt)
    save_book(ledger, updated)
    book.update(updated)
    return item


def _replay_terminal(ledger, book, token, path):
    with _open_json_reader(path) as stream:
        terminal = json.load(stream)
    if (not isinstance(terminal, dict) or terminal.get("record_type") != "resident_terminal"
            or terminal.get("final") is not False or terminal.get("token") != token
            or not isinstance(terminal.get("evidence"), dict)):
        raise ValueError(f"QNIGHT_TERMINAL_INVALID:{token}")
    fields = ("run_id", "outcome", "rule", "cause", "accounted_at", "pending", "summary_source",
              "closing_seconds", "fingerprint", "owner_key")
    item = {key: terminal.get(key) for key in fields}
    item["counts"], item["alarms"] = count_transition(book["counts"], item["outcome"], item["rule"])
    evidence = terminal["evidence"]
    normal_post = terminal.get("normal_post", not result_body(evidence).get("p5_only", False))
    return _apply_decision(ledger, book, token, item, evidence, normal_post)


def discharge(ledger, book, post, *, hold=()):
    due = set(book["debt"]).difference(hold)
    if not due:
        return True
    # The operation is idempotent; a failed publication leaves all due tokens retryable.
    if not post():
        return False
    updated = dict(book, debt={k: v for k, v in book["debt"].items() if k not in due})
    save_book(ledger, updated)
    book.update(updated)
    return True


def singleton_owner(ledger):
    path = ledger.parent.parent / "locks/q_runlock_qnight.lock"
    try:
        with _open_json_reader(path) as stream:
            raw = stream.read().decode("ascii").strip()
    except FileNotFoundError:
        return None
    except UnicodeError:
        raw = ""  # A witnessed inode still has a provable owner.
    except OSError:
        return {"key": "unreadable", "alive": None}
    from clm_lib.qnight_lock import witnessed_owner
    evidence = witnessed_owner(path)
    if evidence is not None:
        pid, stamp, _ = evidence
        raw = f"{pid}|{stamp}"
    else:
        try:
            parts = raw.split("|", 1)
            pid = int(parts[0])
            stamp = float(parts[1]) if len(parts) > 1 else None
            if pid <= 0:
                raise ValueError
        except ValueError:
            return {"key": "unreadable", "alive": None}
    return {"key": raw, "alive": owner_state(pid, written_at=stamp+1 if stamp else None)}


def parked(ledger, book, owner, now, log):
    """A missing/replaced lock is not proof that its previous pass was accounted."""
    parks = book["parks"]
    key = owner["key"] if owner is not None else None
    if owner is not None and owner["alive"] is not False:
        row = parks.get(key)
        if row is None or row.get("closed_at") is not None:
            row = {"since": now, "last_report": None, "six_hour_periods": 0}
            parks[key] = row
        unknown = parks.get("unreadable")
        if key != "unreadable" and unknown and unknown.get("closed_at") is None:
            # Preserve the earliest unclosed observation through a temporary read failure.
            row["since"] = min(row["since"], unknown["since"])
            unknown["resolved_to"] = key
    active = False
    changed = False
    for old_key, row in parks.items():
        if row.get("closed_at") is not None or row.get("resolved_to"):
            continue
        alive = owner["alive"] if owner is not None and old_key == key else None
        if old_key != "unreadable" and old_key != key:
            parts = old_key.split("|", 1)
            try:
                alive = owner_state(int(parts[0]), written_at=float(parts[1])+1 if len(parts) > 1 else None)
            except (ValueError, TypeError):
                alive = None
        classified = [token for token, item in book["applied"].items()
                      if item.get("owner_key") == old_key]
        if alive is False and classified:
            row.update(closed_at=now, classified_tokens=classified)
            unknown = parks.get("unreadable")
            if unknown and unknown.get("resolved_to") == old_key:
                unknown.update(closed_at=now, classified_tokens=classified)
            changed = True
            continue
        active = True
        elapsed = max(0., now - row["since"])
        if old_key == "unreadable" and not row.get("operator_action"):
            row["operator_action"] = "inspect_qnight_lock_identity"
            save_book(ledger, book)
            log("QNIGHT_LOCK_OPERATOR_REQUIRED owner=unreadable; preserve original lock for attribution")
        periods = int(elapsed // 21600)
        if (row["last_report"] is not None and now - row["last_report"] < 3600
                and periods <= row["six_hour_periods"]):
            continue
        escalate = periods > row["six_hour_periods"]
        row.update(elapsed=elapsed, last_report=now, six_hour_periods=periods)
        # Persist before reporting; a resident restart must not reset the escalation clock.
        save_book(ledger, book)
        log(f"qnight orphan parked owner={old_key} elapsed={elapsed:.0f}s escalation={escalate}")
    if changed:
        save_book(ledger, book)
    return active


def _repair_owner(ledger, book, token, record, log):
    """Repair identity only from a matching runner record; never replay its outcome."""
    item = book["applied"][token]
    if not record or record.get("token") != token:
        return
    run_id = record.get("run_id")
    if item.get("run_id") and item["run_id"] != run_id:
        log(f"QNIGHT_PASS_ID_CONFLICT token={token}")
        return
    key = result_body(record).get("owner_key")
    if not isinstance(key, str) or not re.fullmatch(r"[1-9][0-9]*[|][0-9]+", key):
        return
    if int(key.split("|")[0]) != record.get("pid") or key == item.get("owner_key"):
        return
    repaired = dict(item, owner_key=key, prior_owner_key=item.get("owner_key"))
    updated = dict(book, applied={**book["applied"], token: repaired})
    save_book(ledger, updated)
    book.update(updated)
    log(f"QNIGHT_PASS_OWNER_REPAIRED token={token} owner={key}")


def sweep(ledger, book, log):
    directory = ledger / "qnight_pass_results"
    pending = {}
    classified = {item.get("owner_key") for item in book["applied"].values()}
    unmatched = any(key not in classified and key != "unreadable" and not row.get("closed_at")
                    for key, row in book["parks"].items())
    for path in directory.glob("*.json"):
        token = path.name.split(".", 1)[0]
        if not _TOKEN.fullmatch(token):
            continue
        if token in book["applied"]:
            item = book["applied"][token]
            if path.name == token + ".json" and (
                    not item.get("owner_key") or unmatched):
                _repair_owner(ledger, book, token, read_json(path), log)
            continue
        if path.name == token + ".terminal.json":
            pending[token] = path
        elif path.name == token + ".json":
            pending.setdefault(token, path)
    found = []
    for token, path in sorted(pending.items(), key=lambda pair: pair[1].stat().st_mtime_ns):
        if path.name.endswith(".terminal.json"):
            # Resident already observed the exit. Its terminal owns this decision
            # even if no runner record exists or the book write was interrupted.
            found.append(_replay_terminal(ledger, book, token, path))
            continue
        record = read_json(path)
        if not record or record.get("token") != token:
            log(f"qnight sweep unreadable record={path.name}")
            continue
        if "final" not in record and _old_consumed(ledger, token):
            continue
        stamp = epoch(record["timestamp"])
        if owner_state(record.get("pid", 0), written_at=stamp) is not False:
            continue
        killed = record.get("final") is False
        body = result_body(record)
        found.append(account(ledger, book, token, record, inferred_rc(body), killed,
                             stamp, source="startup_sweep",
                             normal_post=not body.get("p5_only", False)))
    return found


def _old_consumed(ledger, token):
    # Legacy resident log includes the first eight hex digits of its invocation token.
    try:
        with (ledger / "qnight_resident.log").open(encoding="utf8", errors="replace") as stream:
            return any(f"-{token[:8]} RESULT=" in ln for ln in stream)
    except FileNotFoundError:
        return False
