#!/usr/bin/env python3
"""P2 dedup/merge with durable keyset warehouse scanning."""
import argparse
import hashlib
import http.client
import json
import math
import os
import re
import socket
import sqlite3
import sys
import time
import urllib.error as _ue
import urllib.request as _u
from datetime import datetime, timezone
from pathlib import Path


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)  # type: ignore[union-attr]
    except Exception:
        pass


_configure_stdout()
sys.path.insert(0, str(Path(__file__).resolve().parent))
from _http_deadline import read_bounded, urlopen_deadline  # noqa: E402
from _qbackend_shim import require_local  # noqa: E402
from clm_qnight_common import (  # noqa: E402
    DEFAULT_DB,
    DEFAULT_URL,
    LEDGER,
    QNightJob,
    QNightYielded,
    commit_warehouse_scan,
    other_job_running,
    plan_warehouse_scan,
    qpause_requested,
)
from _qnight_budget import call_budget, stopped_by_cap  # noqa: E402

SIM_AUTO = 0.85
SIM_LLM = 0.6
WORD = re.compile(r"\w{3,}", re.UNICODE)


def jaccard(a, b):
    if not a or not b:
        return 0.0
    union = len(a | b)
    return (len(a & b) / union) if union else 0.0


def _urlopen_deadline(req, deadline):
    try:
        return urlopen_deadline(req, deadline, urlopen=_u.urlopen)
    except TimeoutError as exc:
        raise TimeoutError("DEDUP_REQUEST_DEADLINE") from exc
    except http.client.HTTPException as exc:
        raise ValueError("DEDUP_RESPONSE_INVALID: invalid HTTP headers") from exc


def _read_response_deadline(response, deadline, limit):
    try:
        return read_bounded(response, deadline, limit=limit,
                            err="DEDUP_RESPONSE_INVALID")
    except TimeoutError as exc:
        raise TimeoutError("DEDUP_REQUEST_DEADLINE") from exc
    except (http.client.HTTPException, ValueError) as exc:
        raise ValueError("DEDUP_RESPONSE_INVALID: " + str(exc)) from exc


def llm_same(url, pa, pb, timeout: float = 120.0):
    require_local("dedup", url_override=url)
    try:
        budget = float(timeout)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("DEDUP_TIMEOUT_INVALID") from None
    if isinstance(timeout, bool) or not math.isfinite(budget) or budget <= 0:
        raise ValueError("DEDUP_TIMEOUT_INVALID")
    deadline = time.monotonic() + budget
    prompt = ("Two memory notes. Do they state the SAME fact (just reworded)? Reply ONLY YES or NO.\n"
              "A: %s\nB: %s" % ((pa or "")[:500], (pb or "")[:500]))
    model = os.environ.get("QNIGHT_MODEL", "").strip() or "q"
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": prompt}],
                       "max_tokens": 512, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    req = _u.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    for attempt in range(5):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("DEDUP_REQUEST_DEADLINE")
        delay = min(12.0, 3.0 * (attempt + 1))
        try:
            with _urlopen_deadline(req, deadline) as response:
                raw = _read_response_deadline(response, deadline, 4 * 1024 * 1024)
            if len(raw) > 4 * 1024 * 1024:
                raise ValueError("DEDUP_RESPONSE_INVALID: response too large")
            try:
                txt = json.loads(raw.decode("utf-8"))["choices"][0]["message"]["content"]
            except (ValueError, KeyError, TypeError, IndexError) as exc:
                raise ValueError("DEDUP_RESPONSE_INVALID: invalid envelope") from exc
            if not isinstance(txt, str):
                raise ValueError("DEDUP_RESPONSE_INVALID: content must be text")
            match = re.fullmatch(r"\s*(YES|NO)[.!]?\s*", txt, re.I)
            if match is None:
                raise ValueError("DEDUP_RESPONSE_INVALID: expected unambiguous YES or NO")
            return match.group(1).upper() == "YES"
        except _ue.HTTPError as exc:
            try:
                if not (exc.code == 429 or 500 <= exc.code <= 599) or attempt == 4:
                    raise
                try:
                    retry_after = float(exc.headers.get("Retry-After") or "")
                    if math.isfinite(retry_after):
                        delay = min(60.0, max(0.0, retry_after))
                except (TypeError, ValueError, OverflowError):
                    pass
            finally:
                exc.close()
        except (_ue.URLError, TimeoutError, socket.timeout, ConnectionError) as exc:
            if attempt == 4:
                raise
        remaining = deadline - time.monotonic()
        if remaining <= 0 or delay >= remaining:
            raise TimeoutError("DEDUP_REQUEST_DEADLINE")
        time.sleep(delay)
    raise RuntimeError("DEDUP_REQUEST_FAILED")


def _llm_failure_retryable(exc):
    # HTTPError is a URLError subclass: classify status before transport.
    if isinstance(exc, _ue.HTTPError):
        return exc.code == 429 or 500 <= exc.code <= 599
    if isinstance(exc, (TimeoutError, socket.timeout, _ue.URLError, ConnectionError)):
        return True
    if isinstance(exc, ValueError) and "DEDUP_RESPONSE_INVALID" in str(exc):
        return True
    return False


def _llm_dependency_unavailable(exc):
    """Distinguish shared transport/load failure from one bad input/auth/deadline."""
    if isinstance(exc, _ue.HTTPError):
        return exc.code in (429, 502, 503, 504)
    if isinstance(exc, _ue.URLError):
        return not isinstance(exc.reason, TimeoutError)
    return isinstance(exc, ConnectionError)


def _sanitize(value):
    return re.sub(r"[^0-9a-zA-Z]+", "_", (value or "none"))[:40]


def _fetch_live_points(conn, point_ids):
    rows = {}
    ordered = sorted({int(pid) for pid in point_ids})
    for start in range(0, len(ordered), 500):
        chunk = ordered[start:start + 500]
        marks = ",".join("?" for _ in chunk)
        query = (
            "SELECT id, subject, subtopic, point, "
            "COALESCE(observation_count,1) oc, COALESCE(confidence,0.5) cf "
            "FROM distilled_points WHERE COALESCE(deleted_at,'')='' "
            "AND id IN (%s)" % marks
        )
        for row in conn.execute(query, chunk).fetchall():
            rows[int(row["id"])] = row
    return rows


def _cluster_id(subject, subtopic):
    key = json.dumps([subject or "", subtopic or ""], ensure_ascii=False,
                     separators=(",", ":"))
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]
    return "dedup-%s__%s__%s" % (_sanitize(subject), _sanitize(subtopic), digest)


def _dedup_queue_id(survivor_id, duplicate_ids):
    identity = json.dumps(
        {"survivor_id": int(survivor_id),
         "duplicate_ids": sorted(int(pid) for pid in duplicate_ids)},
        sort_keys=True, separators=(",", ":"),
    )
    return "dedup_merge__%s" % hashlib.sha256(identity.encode("utf-8")).hexdigest()


def build_clusters(db, limit, ledger=LEDGER):
    """Return one bounded keyset window plus at most one applied incumbent per key."""
    conn = sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro", uri=True, timeout=1.5)
    conn.row_factory = sqlite3.Row
    try:
        scan = plan_warehouse_scan(conn, "dedup", limit, ledger=ledger)
        locked = set()
        applied_survivors = set()
        queue_rows = conn.execute(
            "SELECT status,payload_json,applied_point_id FROM review_queue "
            "WHERE candidate_type='dedup_merge' "
            "AND status IN ('pending','applying','applied')"
        ).fetchall()
        for row in queue_rows:
            try:
                payload = json.loads(row["payload_json"] or "{}")
                survivor_id = payload.get("survivor_id")
                duplicate_ids = [int(pid) for pid in (payload.get("duplicate_ids") or [])]
                if row["status"] in ("pending", "applying"):
                    if survivor_id is not None:
                        locked.add(int(survivor_id))
                    locked.update(duplicate_ids)
                else:
                    locked.update(duplicate_ids)
                    if survivor_id is not None:
                        applied_survivors.add(int(survivor_id))
                    if row["applied_point_id"] is not None:
                        applied_survivors.add(int(row["applied_point_id"]))
            except Exception as exc:
                raise RuntimeError("DEDUP_QUEUE_PAYLOAD_INVALID") from exc

        window_map = _fetch_live_points(conn, scan["ids"])
        window_rows = [window_map[pid] for pid in scan["ids"]
                       if pid in window_map and pid not in locked
                       and (window_map[pid]["point"] or "").strip()]
        window_keys = {(row["subject"] or "", row["subtopic"] or "")
                       for row in window_rows}

        incumbent_by_key = {}
        incumbent_map = _fetch_live_points(conn, applied_survivors - locked)
        for row in incumbent_map.values():
            if not (row["point"] or "").strip():
                continue
            key = (row["subject"] or "", row["subtopic"] or "")
            if key not in window_keys:
                continue
            current = incumbent_by_key.get(key)
            rank = (int(row["oc"]), float(row["cf"]), int(row["id"]))
            if current is None or rank > (
                    int(current["oc"]), float(current["cf"]), int(current["id"])):
                incumbent_by_key[key] = row

        grouped = {}
        seen_by_key = {}
        for row in window_rows:
            key = (row["subject"] or "", row["subtopic"] or "")
            grouped.setdefault(key, []).append(int(row["id"]))
            seen_by_key.setdefault(key, set()).add(int(row["id"]))
        for key, row in incumbent_by_key.items():
            if int(row["id"]) not in seen_by_key.get(key, set()):
                grouped.setdefault(key, []).append(int(row["id"]))

        clusters = {}
        for key, ids in grouped.items():
            if len(ids) >= 2:
                clusters[_cluster_id(*key)] = ids
        return clusters, scan
    finally:
        conn.close()


# Fix-DL 2026-09-23 (dedup livelock): the scan window stuck at before_id=1210412
# since 2026-08-31 held ONE cluster (frontend_design / runlock_audit_log) with 1273
# members = 320,906 model-band pairs; every other cluster in it had <= 12. Each
# capped pass redid clusters 0..37 and then spent the rest of its cap inside that
# cluster ("stop sach sau 38 cluster" 11 passes in a row), and the one uncapped pass
# (2026-09-20 19:37) died there on DEDUP_REQUEST_DEADLINE -> CLUSTER_FAILURES -> no
# cursor commit, so the window never moved. Two independent bounds close it:
#   * a cluster whose model band exceeds DEDUP_LLM_PAIRS_MAX is merged auto-only
#     (jaccard >= SIM_AUTO), so its cost is bounded by arithmetic, not by the model;
#   * a cluster that completed cleanly is recorded by content digest, so the next
#     pass over the same window resumes after it instead of redoing it.
# 64 is above 5x the largest ordinary cluster measured in that window (12 pairs).
_LLM_PAIRS_MAX_DEFAULT = 64
_PROGRESS_SCHEMA = 1
_PROGRESS_FILE = "dedup_cluster_progress.json"


def _llm_pairs_max():
    try:
        value = int(os.environ.get("DEDUP_LLM_PAIRS_MAX", "").strip())
    except (TypeError, ValueError):
        return _LLM_PAIRS_MAX_DEFAULT
    return value if value >= 0 else _LLM_PAIRS_MAX_DEFAULT


def _llm_band_pairs(members, tokens, ceiling):
    """Pairs the greedy pass could send to the model; stops counting past `ceiling`.

    An upper bound on model calls: the greedy loop skips members already merged.
    """
    ids = [row["id"] for row in members]
    count = 0
    for index, first in enumerate(ids):
        for second in ids[index + 1:]:
            if SIM_LLM <= jaccard(tokens[first], tokens[second]) < SIM_AUTO:
                count += 1
                if count > ceiling:
                    return count
    return count


def _cluster_digest(members, no_llm, ceiling):
    """Everything the greedy pass reads: same digest -> same proposals."""
    identity = {
        "schema": _PROGRESS_SCHEMA, "no_llm": bool(no_llm), "llm_pairs_max": int(ceiling),
        "model": os.environ.get("QNIGHT_MODEL", "").strip() or "q",
        "sim": [SIM_AUTO, SIM_LLM],
        "members": sorted((dict(row) for row in members), key=lambda row: int(row["id"])),
    }
    raw = json.dumps(identity, ensure_ascii=False, sort_keys=True,
                     separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _progress_path(job):
    ledger = getattr(job, "ledger", None)
    return Path(ledger) / _PROGRESS_FILE if ledger else None


def _load_progress(path):
    """{cid: digest}. Anything unreadable reads as empty: re-run, never skip."""
    if path is None:
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict) or data.get("schema_version") != _PROGRESS_SCHEMA:
        return {}
    done = data.get("done")
    if not isinstance(done, dict):
        return {}
    return {str(cid): digest for cid, digest in done.items() if isinstance(digest, str)}


def _save_progress(path, done, job):
    tmp = path.with_name(path.name + ".tmp")
    body = {"schema_version": _PROGRESS_SCHEMA, "done": done,
            "updated_at": datetime.now(timezone.utc).isoformat()}
    try:
        tmp.write_text(json.dumps(body, ensure_ascii=False, sort_keys=True), encoding="utf-8")
        os.replace(tmp, path)
    except OSError as exc:
        job.log("dedup progress not saved (%s: %s) -> clusters re-run next pass"
                % (type(exc).__name__, exc))


def _load_cluster_failures(path):
    """Durable poison receipts; corrupt state must not silently reset retry bounds."""
    if path is None:
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict) or data.get("schema_version") != 1:
        raise ValueError("DEDUP_FAILURE_LEDGER_INVALID")
    records = data.get("clusters")
    if not isinstance(records, dict):
        raise ValueError("DEDUP_FAILURE_LEDGER_INVALID")
    for entry in records.values():
        if (not isinstance(entry, dict) or not isinstance(entry.get("digest"), str)
                or type(entry.get("attempts")) is not int or not 1 <= entry["attempts"] <= 3
                or type(entry.get("retry_at")) not in (int, float)
                or not math.isfinite(entry["retry_at"]) or entry["retry_at"] < 0):
            raise ValueError("DEDUP_FAILURE_LEDGER_INVALID")
    return records


def _save_cluster_failures(path, records):
    # Unlike the done-cache, this receipt is required before skipping any work.
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps({"schema_version": 1, "clusters": records},
                              ensure_ascii=False, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def make_process_fn(url, clusters, no_llm, job):
    from clm_qnight_common import wait_interactive_checkpoint
    from clm_lib.writer_admission import WriterBusy

    ceiling = _llm_pairs_max()
    progress_path = _progress_path(job)
    done = _load_progress(progress_path)
    failure_path = (progress_path.with_name("dedup_cluster_failures.json")
                    if progress_path is not None else None)
    failures = _load_cluster_failures(failure_path)
    parked = {}
    job.parked_clusters = parked

    def parked_status(cid, digest):
        receipt = failures.get(str(cid), {})
        if receipt.get("digest") == digest and receipt.get("retry_at", 0) > time.time():
            parked[str(cid)] = dict(receipt)
            return {"merges": 0, "parked": True, "retry_at": receipt["retry_at"],
                    "reason": "DEDUP_RESPONSE_INVALID"}
        return None

    def poison_failure(cid, digest, members, exc):
        if failure_path is None:
            return None
        previous = failures.get(str(cid), {})
        # A changed payload or an expired quarantine gets a fresh bounded attempt set.
        same = previous.get("digest") == digest and not previous.get("retry_at")
        attempts = min(3, int(previous.get("attempts", 0)) + 1) if same else 1
        failures[str(cid)] = {
            "digest": digest, "attempts": attempts,
            "retry_at": time.time() + 21600 if attempts >= 3 else 0,
            "member_ids": sorted(int(row["id"]) for row in members),
            "error": str(exc)[:400],
        }
        _save_cluster_failures(failure_path, failures)
        status = parked_status(cid, digest)
        if status:
            job.log("cluster %s parked after 3 invalid responses; retry_at=%s"
                    % (cid, status["retry_at"]))
        return status

    def record(cid, digest):
        # Only a CLEAN completion is recorded: never a stop, a pause, a failure or a
        # stale group, so every one of those re-runs the whole cluster next pass.
        if progress_path is None:
            return
        done[str(cid)] = digest
        for key in [key for key in done if key not in clusters]:
            del done[key]
        _save_progress(progress_path, done, job)

    def process(conn, cid):
        if conn.in_transaction:
            raise RuntimeError("DEDUP_OPEN_TRANSACTION_BEFORE_MODEL")
        members = []
        for pid in clusters.get(cid, []):
            row = conn.execute(
                "SELECT id, raw_turn_id, point, COALESCE(observation_count,1) oc, "
                "COALESCE(confidence,0.5) cf, tags FROM distilled_points "
                "WHERE id=? AND COALESCE(deleted_at,'')=''", (pid,)
            ).fetchone()
            if row:
                members.append(row)
        digest = _cluster_digest(members, no_llm, ceiling)
        status = parked_status(cid, digest)
        if status:
            return [], status
        if done.get(str(cid)) == digest:
            job.log("cluster %s unchanged since its last complete pass -> skip" % cid)
            return [], {"merges": 0, "unchanged_since_last_pass": True}
        members.sort(key=lambda row: (int(row["oc"]), float(row["cf"]),
                                      int(row["id"])), reverse=True)
        tokens = {row["id"]: set(WORD.findall((row["point"] or "").lower()))
                  for row in members}
        use_llm = not no_llm
        auto_only = {}
        if use_llm:
            band = _llm_band_pairs(members, tokens, ceiling)
            if band > ceiling:
                use_llm = False
                auto_only = {"auto_only": True, "llm_pairs_over": ceiling}
                job.log("cluster %s: %d members, >%d model-band pairs "
                        "(DEDUP_LLM_PAIRS_MAX) -> auto-only merge, jaccard>=%.2f"
                        % (cid, len(members), ceiling, SIM_AUTO))
        used = set()
        candidates = []
        staged = []
        stale_groups = 0

        def stop_reason():
            cap = getattr(job, "cap_reached", None)
            if callable(cap) and cap():
                # Key is stopped_by_cap, NOT stopped_on_budget: the consumer is
                # clm_qnight_common.run_clusters (clm_qnight_common.py:858), which
                # reads stopped_by_cap -- the same name clm_qtask_metadata.py:354
                # emits. Under the old name the branch never fired, so a mid-cluster
                # cap stop left cluster_paused False: the loop counted that
                # zero-work cluster as completed (i += 1) and, when the cap landed on
                # the LAST cluster, the phase reported finished=True with cap_hit=0 --
                # a clean finish over a cluster that did nothing.
                return {"merges": 0, "stopped_by_cap": True}
            pause = getattr(job, "pause_signal", None)
            if pause is not None and qpause_requested(pause):
                return {"merges": 0, "paused": True}
            return None

        for index, base in enumerate(members):
            stop = stop_reason()
            if stop:
                return [], stop
            if base["id"] in used:
                continue
            duplicate_cluster = [base]
            for candidate in members[index + 1:]:
                stop = stop_reason()
                if stop:
                    return [], stop
                if candidate["id"] in used:
                    continue
                similarity = jaccard(tokens[base["id"]], tokens[candidate["id"]])
                if similarity >= SIM_AUTO:
                    duplicate_cluster.append(candidate)
                elif similarity >= SIM_LLM and use_llm:
                    stop = wait_interactive_checkpoint(job, conn, cid)
                    if stop:
                        return [], {"merges": 0, stop: True}
                    # Budget + timeout classification come from _qnight_budget, the
                    # same functions metadata uses: a TimeoutError against a deadline
                    # that came from the PASS cap is a cap stop by construction, and
                    # one against the 120s per-call budget blames the cluster.
                    budget, from_cap = call_budget(job, 120.0)
                    if budget is None:
                        return [], {"merges": 0, "stopped_by_cap": True}
                    try:
                        same = llm_same(url, base["point"], candidate["point"], timeout=budget)
                        heartbeat = getattr(job, "heartbeat", None)
                        if callable(heartbeat):
                            heartbeat(current_cluster=str(cid))
                        if same:
                            duplicate_cluster.append(candidate)
                    except Exception as exc:
                        if stopped_by_cap(job, exc, from_cap):
                            return [], {"merges": 0, "stopped_by_cap": True}
                        # A shared dependency outage already exhausted llm_same's
                        # bounded retries. Yield the phase; do not burn that budget
                        # again for every cluster or mark any of them processed.
                        if _llm_dependency_unavailable(exc):
                            from clm_lib.error_format import err_type_and_tail
                            return [], {"merges": 0, "deferred": True, "incomplete": True,
                                        "error_name": "MODEL_UNAVAILABLE",
                                        "reason": err_type_and_tail(exc, 200)}
                        # Poison/per-request timeouts stay cluster-local; auth/config
                        # errors remain visible failures, never dependency deferrals.
                        if isinstance(exc, ValueError) and "DEDUP_RESPONSE_INVALID" in str(exc):
                            status = poison_failure(cid, digest, members, exc)
                            if status:
                                return [], status
                        retryable = _llm_failure_retryable(exc)
                        from clm_lib.error_format import err_type_and_tail
                        failure = "DEDUP_LLM_FAILURE: %s" % err_type_and_tail(exc, 200)
                        if retryable:
                            job.log("cluster %s retryable: %s" % (cid, failure))
                        else:
                            job.log("cluster %s nonretryable: %s" % (cid, failure))
                        return [], {"merges": 0, "cluster_failed": failure, "retryable": retryable}
            if len(duplicate_cluster) < 2:
                continue
            duplicate_cluster.sort(
                key=lambda row: (int(row["oc"]), float(row["cf"]), int(row["id"])),
                reverse=True,
            )
            survivor, duplicates = duplicate_cluster[0], duplicate_cluster[1:]
            used.update(int(row["id"]) for row in duplicate_cluster)
            duplicate_ids = sorted(int(row["id"]) for row in duplicates)
            merged_tags = set()
            for row in duplicate_cluster:
                try:
                    values = json.loads(row["tags"] or "[]")
                    if isinstance(values, list):
                        merged_tags.update(v.strip() for v in values if isinstance(v, str) and v.strip())
                except Exception:
                    pass
            queue_id = _dedup_queue_id(survivor["id"], duplicate_ids)
            payload = {
                "survivor_id": int(survivor["id"]),
                "duplicate_ids": duplicate_ids,
                "reason": "jaccard>=%.2f or llm" % SIM_LLM,
                "merged_observation_count": sum(int(row["oc"]) for row in duplicate_cluster),
                "merged_tags": sorted(merged_tags)[:12],
                "survivor_point": (survivor["point"] or "")[:200],
            }
            raw_by_id = {int(row["id"]): row["raw_turn_id"] for row in duplicate_cluster}
            source_refs = [survivor["raw_turn_id"]] + [raw_by_id[pid] for pid in duplicate_ids]
            staged.append((queue_id, payload, source_refs, [dict(row) for row in duplicate_cluster]))

        interactive_stop = wait_interactive_checkpoint(job, conn, cid)
        if interactive_stop:
            return [], {"merges": 0, interactive_stop: True}
        stop = stop_reason()
        if stop:
            return [], stop
        if not staged:
            record(cid, digest)
            return [], dict({"merges": 0, "stale_groups": 0}, **auto_only)
        # No SQLite write lock was held while the model ran. Re-check the exact
        # evidence under the writer lock before publishing any merge proposal.
        for lock_attempt in range(20):
            # A reader can arrive after the checkpoint; preserve staged model work.
            if lock_attempt:
                interactive_stop = wait_interactive_checkpoint(job, conn, cid)
                if interactive_stop:
                    return [], {"merges": 0, interactive_stop: True}
                stop = stop_reason()
                if stop:
                    return [], stop
            try:
                conn.execute("BEGIN IMMEDIATE")
                break
            except WriterBusy as exc:
                conn.rollback()
                if lock_attempt == 19:
                    job.log("dedup publish deferred: %s" % exc)
                    return [], {"merges": 0, "deferred": True, "incomplete": True,
                                "error_name": "WRITER_BUSY", "reason": str(exc)}
                if str(exc) != "INTERACTIVE_READER_ACTIVE":
                    time.sleep(0.05 * (lock_attempt + 1))
            except sqlite3.OperationalError as exc:
                code = (getattr(exc, "sqlite_errorcode", 0) or 0) & 0xFF
                if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise
                # Raw SQLite callers retain the existing deferred outcome.
                conn.rollback()
                job.log("dedup publish deferred: SQLite writer busy")
                return [], {"merges": 0, "deferred": True, "incomplete": True,
                            "error_name": "WRITER_BUSY", "reason": "SQLITE_BUSY"}
        try:
            for queue_id, payload, source_refs, snapshots in staged:
                current = []
                for row in snapshots:
                    live = conn.execute(
                        "SELECT id, raw_turn_id, point, COALESCE(observation_count,1) oc, "
                        "COALESCE(confidence,0.5) cf, tags FROM distilled_points "
                        "WHERE id=? AND COALESCE(deleted_at,'')=''", (row["id"],)
                    ).fetchone()
                    if live is not None:
                        current.append(dict(live))
                if current != snapshots:
                    stale_groups += 1
                    continue
                inserted = conn.execute(
                    "INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                    "payload_json,source_refs_json,status,ingested_at) "
                    "VALUES(?,?,?,?,?, 'pending', ?)",
                    (queue_id, "dedup_merge", "dedup_merge",
                     json.dumps(payload, ensure_ascii=False),
                     json.dumps(source_refs, ensure_ascii=False),
                     datetime.now(timezone.utc).isoformat()),
                ).rowcount
                if inserted:
                    candidates.append({"queue_id": queue_id,
                                       "survivor_id": payload["survivor_id"],
                                       "duplicate_ids": payload["duplicate_ids"]})
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        for candidate in candidates:
            job.log("merge survivor=%s + dups=%s" %
                    (candidate["survivor_id"], candidate["duplicate_ids"]))
        if stale_groups == 0:
            record(cid, digest)
        return candidates, dict({"merges": len(candidates), "stale_groups": stale_groups},
                                **auto_only)
    return process


def _finish_scan_result(result, scan, committed):
    result["scan_committed"] = bool(committed)
    result["scan"] = {key: scan[key] for key in (
        "before_id", "next_before_id", "window_count", "wrapped")}
    if committed:
        remaining = int(scan["remaining"])
        drained = bool(scan["drained"])
    else:
        remaining = int(scan["window_count"]) + int(scan["remaining"])
        drained = False
    result["remaining"] = remaining
    result["drained"] = drained
    result["incomplete"] = bool(result.get("incomplete") or not drained)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=2000)
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--model-url", default=DEFAULT_URL)
    parser.add_argument("--release-after", action="store_true")
    parser.add_argument("--no-llm", action="store_true")
    args = parser.parse_args()
    busy = other_job_running("dedup")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    clusters, scan = build_clusters(args.db, args.limit)
    if not clusters:
        result = {"ok": True, "merges": 0, "candidates": 0,
                  "paused": False, "incomplete": False,
                  "note": "no dup clusters in scan window"}
        committed = commit_warehouse_scan(scan, result)
        print(json.dumps(_finish_scan_result(result, scan, committed), ensure_ascii=False))
        return
    job = QNightJob("dedup", db=args.db)
    yielded_to = None
    try:
        result = job.run_clusters(
            sorted(clusters.keys()),
            make_process_fn(args.model_url, clusters, args.no_llm, job),
            track_processed=False,
        )
    except QNightYielded as y:
        # Fix-Y 2026-08-21: nhuong luot SAU khi da claim (guard #1 chay truoc
        # build_clusters nen cua so dua rat rong). Khong goi cleanup o day - de
        # `finally` lam mot lan duy nhat; ok=False khien commit_warehouse_scan()
        # bo qua nen cursor KHONG bi day, window nay se duoc quet lai lan sau.
        yielded_to = y.racer
        result = {"ok": False, "skipped": "job_running:%s" % y.racer,
                  "race_lost_after_claim": True, "incomplete": True,
                  "merges": 0, "candidates": 0}
    finally:
        job.cleanup(release_after=args.release_after)
    committed = False if yielded_to else commit_warehouse_scan(scan, result)
    if not yielded_to:
        result["merges"] = int(result.get("candidates", 0))
        result["parked_clusters"] = getattr(job, "parked_clusters", {})
        result["parked_count"] = len(result["parked_clusters"])
    print(json.dumps(_finish_scan_result(result, scan, committed), ensure_ascii=False))


if __name__ == "__main__":
    raise SystemExit(main())

