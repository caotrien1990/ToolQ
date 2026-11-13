"""Bounded text-signature verification, separate from vision and ingest identity."""
from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3


def text_signature_enabled() -> bool:
    return os.environ.get("CLM_TEXT_SOURCE_SIGNATURE", "1").strip().lower() not in (
        "0", "false", "off", "no")


def verified_digests(conn, zone):
    # Populate only after comparing the actual live chunk text. Invalidate in
    # the writer's transaction, including writes made outside this watcher.
    conn.execute("CREATE TABLE IF NOT EXISTS watcher_verified_digest "
                 "(source_path TEXT, zone TEXT, digest TEXT NOT NULL, PRIMARY KEY(source_path,zone))")
    for action, refs in (("INSERT", ("NEW",)), ("DELETE", ("OLD",)),
                         ("UPDATE OF user_prompt,turn_index,id,deleted_at,source_type,source_path,zone", ("OLD", "NEW"))):
        event = action.split()[0]
        statements = " ".join(
            f"DELETE FROM watcher_verified_digest WHERE source_path={r}.source_path "
            f"AND zone=coalesce({r}.zone,'');" for r in refs)
        relevant = " OR ".join(f"{r}.source_type='file'" for r in refs)
        name = f"watcher_digest_{event.lower()}"
        body = f"AFTER {action} ON raw_turns WHEN {relevant} BEGIN {statements} END"
        if event == "DELETE":
            # A retired row no longer contributes to the digest. Its physical purge
            # must preserve a stamp established after the replacement was verified.
            legacy = f"CREATE TRIGGER {name} {body}"
            body = (f"AFTER DELETE ON raw_turns WHEN OLD.source_type='file' AND OLD.deleted_at IS NULL "
                    f"BEGIN {statements} END")
            if conn.execute("SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=? AND sql=?",
                            (name, legacy)).fetchone():
                conn.execute("SAVEPOINT watcher_digest_upgrade")
                try:
                    conn.execute("DROP TRIGGER watcher_digest_delete")
                    conn.execute(f"CREATE TRIGGER {name} {body}")
                except sqlite3.Error:
                    conn.execute("ROLLBACK TO watcher_digest_upgrade")
                    raise
                finally:
                    conn.execute("RELEASE watcher_digest_upgrade")
                continue
        conn.execute(f"CREATE TRIGGER IF NOT EXISTS {name} {body}")
    return dict(conn.execute("SELECT source_path,digest FROM watcher_verified_digest WHERE zone=?",
                             (zone or "",)))


def text_signatures(conn: sqlite3.Connection, zone: str) -> dict:
    try:
        return {path: (int(size), float(mtime), digest) for path, size, mtime, digest in
                conn.execute("SELECT source_path,size,mtime_epoch,text_digest FROM source_signature "
                             "WHERE zone=?", (zone or "",)) if digest}
    except (sqlite3.Error, ValueError, TypeError):
        return {}  # A broken cache costs a full read, never hides a change.


def record_verified_text(conn, path, zone, size, mtime, digest) -> bool:
    """Only stamp content actually landed, including redaction/policy decisions."""
    chunks = conn.execute(
        "SELECT user_prompt FROM raw_turns WHERE source_type='file' "
        "AND source_path=? COLLATE NOCASE AND COALESCE(zone,'')=? "
        "AND deleted_at IS NULL ORDER BY turn_index,id", (path, zone or ""))
    stored = [row[0] or "" for row in chunks]
    if not stored or hashlib.sha256("".join(stored).encode("utf-8")).hexdigest() != digest:
        return False
    try:
        conn.execute(
            "INSERT INTO watcher_verified_digest VALUES(?,?,?) "
            "ON CONFLICT(source_path,zone) DO UPDATE SET digest=excluded.digest",
            (path, zone or "", digest))
        conn.execute(
            "INSERT INTO source_signature(source_path,zone,size,mtime_epoch,text_digest,recorded_at) "
            "VALUES(?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now')) "
            "ON CONFLICT(source_path,zone) DO UPDATE SET size=excluded.size, "
            "mtime_epoch=excluded.mtime_epoch,text_digest=excluded.text_digest,recorded_at=excluded.recorded_at",
            (path, zone or "", size, mtime, digest))
    except sqlite3.Error:
        return False  # Optional acceleration must not roll back a landed source.
    return True


class TextRotation:
    """A frozen snapshot and a slice cursor survive task/process restarts.

    Progress advances only after every selected source was visited. Persisted
    in-flight markers identify a repeatedly interrupted file without inferring
    the culprit from filesystem enumeration order. Quarantine is metadata only;
    changing the source signature releases it and no file/knowledge is deleted.
    """
    def __init__(self, conn, root, zone, inventory):
        self.conn = conn
        self.key = (os.path.normcase(os.path.abspath(root)), zone or "")
        conn.execute("CREATE TABLE IF NOT EXISTS watcher_text_rotation ("
                     "root TEXT NOT NULL, zone TEXT NOT NULL, state_json TEXT NOT NULL, "
                     "PRIMARY KEY(root,zone))")
        row = conn.execute("SELECT state_json FROM watcher_text_rotation WHERE root=? AND zone=?",
                           self.key).fetchone()
        self.state = json.loads(row[0]) if row else {
            "snapshot": [], "offset": 0, "active": None, "retries": 0, "quarantine": {}}
        state = self.state
        if (not isinstance(state, dict) or not isinstance(state.get("snapshot"), list)
                or any(not isinstance(p, str) for p in state["snapshot"])
                or type(state.get("offset")) is not int or state["offset"] < 0
                or not isinstance(state.get("quarantine"), dict)):
            raise ValueError("invalid watcher rotation state")
        active = state.get("active")
        if active:
            state["retries"] = int(state.get("retries", 0)) + 1
            if state["retries"] >= 3:
                state["quarantine"][active[0]] = active[1]
                state["active"] = None
                state["retries"] = 0
        for path, signature in list(state["quarantine"].items()):
            if path not in inventory or list(inventory[path]) != signature:
                state["quarantine"].pop(path)
        if state["offset"] >= len(state["snapshot"]):
            state["snapshot"] = sorted(inventory)
            state["offset"] = 0
        self.width = max(1, math.ceil(len(state["snapshot"]) / 10))
        self.selected = state["snapshot"][state["offset"]:state["offset"] + self.width]
        self._save()
        conn.commit()

    @property
    def quarantined(self):
        return set(self.state["quarantine"])

    def _save(self):
        self.conn.execute(
            "INSERT INTO watcher_text_rotation VALUES(?,?,?) "
            "ON CONFLICT(root,zone) DO UPDATE SET state_json=excluded.state_json",
            (*self.key, json.dumps(self.state, ensure_ascii=False)))

    def begin_file(self, path, signature):
        if self.state.get("active") != [path, list(signature)]:
            self.state["retries"] = 0
        self.state["active"] = [path, list(signature)]
        self._save()
        self.conn.commit()  # no write transaction may span decoding/inference

    def end_file(self):
        self.state["active"] = None
        self.state["retries"] = 0
        self._save()
        self.conn.commit()

    def finish(self, completed):
        if set(self.selected) <= set(completed):
            self.state["offset"] += len(self.selected)
            self._save()



def run_folder_slices(rows, process, remaining, clock, guaranteed_seconds=30.0):
    """Give every folder a bounded first slice, then distribute the surplus.

    A single file is indivisible, so callers check deadlines BETWEEN files.
    The hard run budget wins before starting a folder; no floor overrides it.
    """
    results = []
    pending = []
    for index, row in enumerate(rows):
        left = remaining()
        if left <= 0:
            results.append({"path": row[0], "zone": row[2], "inserted": 0,
                            "deleted": 0, "ttl_purged": 0, "budget_exhausted": True,
                            "processing_complete": False, "errors": ["run budget exhausted before folder"]})
            continue
        deadline = clock() + min(guaranteed_seconds, left / (len(rows) - index))
        result = process(row, deadline, None)
        paths = result.pop("_remaining_paths", [])
        results.append(result)
        if paths:
            pending.append((len(results) - 1, row, paths))
    for index, row, paths in pending:
        left = remaining()
        if left <= 0:
            break
        extra = process(row, clock() + left, set(paths))
        extra.pop("_remaining_paths", None)
        result = results[index]
        # Counters accumulate; outcome flags describe the completed second slice.
        for key, value in extra.items():
            if key in ("inventory_seen", "filtered_seen", "text_verify_slice"):
                result[key] = value
            elif isinstance(value, list):
                result.setdefault(key, []).extend(value)
            elif isinstance(value, (int, float)) and not isinstance(value, bool):
                result[key] = result.get(key, 0) + value
            else:
                result[key] = value
        result["processing_complete"] = bool(extra.get("processing_complete")) and not (
            result.get("file_errors") or result.get("folder_failed") or result.get("commit_failed"))
        result["slice_exhausted"] = bool(extra.get("slice_exhausted", False))
    return results
