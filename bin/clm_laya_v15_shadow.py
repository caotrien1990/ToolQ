"""Independent discovery for the v15 file proposer. No mutation of watched files or source DB."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import time
import uuid
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

import clm_folder_watcher as watcher
from clm_lib.file_snapshot import prepare_file_snapshot
from clm_lib.ingest_paths import open_contained
from clm_lib.input_contract import contract_enabled
from clm_lib.writer_admission import connect_writer


def path_key(path: str | Path) -> str:
    return os.path.normcase(os.path.abspath(path))


@dataclass(frozen=True)
class Observation:
    reason: str
    digest: str = ""
    kind: str = ""
    ids: tuple[int, ...] = ()
    text: str = ""
    raw_hash: str = ""


class LiveIndex:
    """One narrow zone census per scan. Chunk payloads use bounded primary-key lookups."""
    def __init__(self, db, zone, paths):
        self.ids: dict[str, list[int]] = {}
        wanted = {path_key(path) for path in paths}
        self.signatures = {}
        if not wanted or contract_enabled():
            return
        rows = db.execute("""SELECT source_path,id FROM raw_turns WHERE zone=? AND source_type='file'
                             AND deleted_at IS NULL ORDER BY turn_index,id""", (zone,))
        for source, row_id in rows:
            if source and (key := path_key(source)) in wanted:
                self.ids.setdefault(key, []).append(row_id)
        if any(Path(key).suffix.lower() in watcher.VISION_EXT for key in wanted):
            self.signatures = {path_key(source): sig for source, sig in watcher.get_source_signatures(db, zone).items()}

    def chunks(self, db, path, zone):
        key = path_key(path)
        ids = self.ids.get(key, [])
        for offset in range(0, len(ids), 256):
            batch = ids[offset:offset + 256]
            markers = ",".join("?" for _ in batch)
            rows = db.execute(f"""SELECT id,source_path,user_prompt FROM raw_turns NOT INDEXED WHERE id IN ({markers})
                                 AND zone=? AND source_type='file' AND deleted_at IS NULL""", (*batch, zone))
            chunks = {row_id: text for row_id, source, text in rows if source and path_key(source) == key}
            for row_id in batch:
                if row_id not in chunks:
                    raise ValueError("SOURCE_ROWS_CHANGED")
                yield row_id, chunks[row_id]


def inspect_file(db: sqlite3.Connection, path: str, zone: str, index: LiveIndex | None = None) -> Observation:
    """Verify bytes and live rows. Scoring obtains fresh membership on each check."""
    if contract_enabled():
        return Observation("INPUT_CONTRACT_ACTIVE")
    vision = Path(path).suffix.lower() in watcher.VISION_EXT
    with open_contained(path) as stream:
        before = os.fstat(stream.fileno())
        skip = watcher._guard_skip_reason(path, before.st_mtime, before.st_size)
        if skip:
            return Observation(skip[0])
        if vision:
            raw = b""
        else:
            cap = int(watcher.MAX_FILE_MB * 1024 * 1024)
            raw = stream.read(cap + 1)
            if len(raw) > cap:
                return Observation("INPUT_TOO_LARGE")
        after = os.fstat(stream.fileno())
        named = os.stat(path)
        if any((before.st_dev, before.st_ino, before.st_mtime_ns, before.st_size) !=
               (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size) for st in (after, named)):
            return Observation("CHANGED_DURING_READ")

    index = index if index is not None else LiveIndex(db, zone, [path])
    if vision:
        signature = f"vision:{before.st_size}:{before.st_mtime_ns}"
        ids = tuple(index.ids.get(path_key(path), []))
        saved = index.signatures.get(path_key(path))
        if ids and watcher._source_unchanged(saved, before.st_size, before.st_mtime):
            return Observation("TRACK_ONLY", signature, "vision-signature", ids)
        return Observation("VISION_SIGNATURE_PENDING", signature)

    decoded = watcher._decode_text_bytes(raw)
    if decoded is None:
        return Observation("UNDECODABLE")
    clean, _, reason = prepare_file_snapshot(path, decoded)
    if reason:
        return Observation(reason)
    expected = watcher._content_digest(clean)
    digest = hashlib.sha256()
    raw_ids = []
    for row_id, chunk in index.chunks(db, path, zone):
        raw_ids.append(row_id)
        digest.update((chunk or "").encode("utf-8"))
    if not raw_ids or digest.hexdigest() != expected:
        return Observation("AWAITING_LIVE_CHUNKS", expected)
    return Observation("MATCH", expected, "text-digest", tuple(raw_ids), decoded, hashlib.sha256(raw).hexdigest())


def observed(db: sqlite3.Connection, path: str, zone: str, index: LiveIndex | None = None) -> Observation:
    try:
        return inspect_file(db, path, zone, index)
    except (OSError, ValueError, sqlite3.Error) as exc:
        return Observation(f"READ_ERROR:{type(exc).__name__}:{exc}")


def report_states(db, root, zone):
    return dict(db.execute("""SELECT f.state,count(*) FROM files f JOIN roots r USING(root,zone,token)
                           WHERE f.root=? AND f.zone=? AND r.ready=1 GROUP BY f.state""",
                           (path_key(root), zone)))


class ShadowLedger:
    """Only the sidecar owns these tables. An incomplete scan never supplies a queue."""
    APP_ID = 0x4C563135

    def __init__(self, path: Path, sources: list[Path]):
        if any(path.resolve() == source.resolve() or
               (path.exists() and source.exists() and path.samefile(source)) for source in sources):
            raise ValueError("SOURCE_DATABASE")
        if path.name != "laya_v15_shadow.sqlite3":
            raise ValueError("SIDE_LEDGER_NAME")
        self.conn = connect_writer(path, timeout=2, writer="laya_v15.shadow")
        try:
            self.conn.execute("BEGIN IMMEDIATE")
            row = self.conn.execute('PRAGMA application_id').fetchone()
            if row is None:
                raise ValueError('SIDE_LEDGER_ID_UNREADABLE')
            app_id = row[0]
            if app_id != self.APP_ID:
                if app_id or self.conn.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone():
                    raise ValueError("FOREIGN_DATABASE")
                self.conn.execute(f"PRAGMA application_id={self.APP_ID}")
            self.conn.execute("""CREATE TABLE IF NOT EXISTS roots(
                root TEXT, zone TEXT, token TEXT, initialized INTEGER, ready INTEGER,
                PRIMARY KEY(root,zone))""")
            self.conn.execute("""CREATE TABLE IF NOT EXISTS files(
                path TEXT, zone TEXT, root TEXT, token TEXT, seen INTEGER, digest TEXT, state TEXT,
                reason TEXT, kind TEXT, ids TEXT, baseline_pending INTEGER, source TEXT, retry_at REAL,
                PRIMARY KEY(path,zone))""")
            self.conn.execute("""CREATE TABLE IF NOT EXISTS versions(
                path TEXT, zone TEXT, digest TEXT, outcome TEXT, raw_hash TEXT, raw_ids TEXT,
                PRIMARY KEY(path,zone,digest))""")
            self.conn.commit()
        except BaseException:
            self.conn.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.conn.close()

    def begin_scan(self, root: str, zone: str, baseline: bool) -> str:
        token = uuid.uuid4().hex
        with self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            row = self.conn.execute("SELECT initialized FROM roots WHERE root=? AND zone=?", (root, zone)).fetchone()
            if baseline == bool(row and row[0]):
                raise ValueError("BASELINE_ALREADY_COMPLETE" if baseline else "BASELINE_REQUIRED")
            self.conn.execute("""INSERT INTO roots VALUES(?,?,?,0,0) ON CONFLICT(root,zone)
                                  DO UPDATE SET token=excluded.token,ready=0""", (root, zone, token))
        return token

    def record(self, root: str, source: str, zone: str, token: str, item: Observation, baseline: bool = False):
        path = path_key(source)
        with self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            if not self.conn.execute("SELECT 1 FROM roots WHERE root=? AND zone=? AND token=?",
                                     (root, zone, token)).fetchone():
                raise ValueError("SCAN_SUPERSEDED")
            previous = self.conn.execute("SELECT seen,digest,baseline_pending FROM files WHERE path=? AND zone=?",
                                         (path, zone)).fetchone()
            pending = baseline or bool(previous and previous[2])
            seen = previous[0] if previous and (not previous[1] or previous[1] == item.digest) else time.time_ns()
            if pending and item.digest:
                self.conn.execute("INSERT OR IGNORE INTO versions VALUES(?,?,?,'BASELINE',?,?)",
                                  (path, zone, item.digest, item.raw_hash, json.dumps(item.ids)))
                pending = False
            prior = self.conn.execute("SELECT outcome,raw_hash FROM versions WHERE path=? AND zone=? AND digest=?",
                                      (path, zone, item.digest)).fetchone()
            state = ("ELIGIBLE" if item.reason == "MATCH" else
                     "ELIGIBLE_VISION" if item.reason == "TRACK_ONLY" else "DISCOVERED")
            # A historical proposal only describes its original evidence. Do not
            # return a proposal while this version has no matching live chunks.
            if prior and (prior[0] == "BASELINE" or state == "ELIGIBLE"):
                state = (prior[0] if prior[0] == "BASELINE" or item.raw_hash == prior[1]
                         else "SEEN_VERSION_DIFFERENT_BYTES")
            self.conn.execute("""INSERT INTO files VALUES(?,?,?,?,?,?,?,?,?,?,?,?,0) ON CONFLICT(path,zone)
                DO UPDATE SET root=excluded.root,token=excluded.token,seen=excluded.seen,
                digest=excluded.digest,state=excluded.state,reason=excluded.reason,kind=excluded.kind,
                ids=excluded.ids,baseline_pending=excluded.baseline_pending,source=excluded.source,
                retry_at=CASE WHEN files.digest=excluded.digest THEN files.retry_at ELSE 0 END""",
                              (path, zone, root, token, seen, item.digest, state, item.reason,
                               item.kind, json.dumps(item.ids), int(pending), source))
        return state

    def report(self, root, zone):
        return report_states(self.conn, root, zone)

    def next_item(self, root, zone):
        return self.conn.execute("""SELECT f.source,f.digest,f.token FROM files f JOIN roots r USING(root,zone,token)
            WHERE f.root=? AND f.zone=? AND r.ready=1 AND f.state='ELIGIBLE' AND f.retry_at<=?
            ORDER BY f.seen,f.path LIMIT 1""", (path_key(root), zone, time.time())).fetchone()

    def defer(self, path, zone, token, digest, reason):
        with self.conn:
            result = self.conn.execute("""UPDATE files SET reason=?,retry_at=? WHERE path=? AND zone=?
                AND token=? AND digest=? AND state='ELIGIBLE'""",
                                       (reason, time.time() + 60.0, path_key(path), zone, token, digest))
        return "DEFER" if result.rowcount == 1 else "SUPERSEDED"

    def proposal(self, root, path, zone, token, item, status):
        path = path_key(path)
        with self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            result = self.conn.execute("""UPDATE files SET state=? WHERE root=? AND path=? AND zone=?
                AND token=? AND digest=? AND state='ELIGIBLE' AND EXISTS
                (SELECT 1 FROM roots WHERE root=? AND zone=? AND token=? AND ready=1)""",
                                       (status, root, path, zone, token, item.digest, root, zone, token))
            if result.rowcount != 1:
                return "SUPERSEDED"
            self.conn.execute("INSERT INTO versions VALUES(?,?,?,?,?,?)", (path, zone, item.digest,
                              status, item.raw_hash, json.dumps(item.ids)))
        return status


def scan_folder(db, root, zone, recursive, ledger, *, baseline=False):
    key = path_key(root)
    token = ledger.begin_scan(key, zone, baseline)
    errors: list[str] = []
    paths = [p for p, _, _ in watcher.walk_files(root, recursive=recursive, scan_errors=errors)]
    if errors:
        raise ValueError(f"INCOMPLETE_INVENTORY: {errors[0]}")
    index = LiveIndex(db, zone, paths)
    for path in paths:
        ledger.record(key, path, zone, token, observed(db, path, zone, index), baseline)
    with ledger.conn:
        cur = ledger.conn.execute("UPDATE roots SET ready=1,initialized=1 WHERE root=? AND zone=? AND token=?",
                                  (key, zone, token))
        if cur.rowcount != 1:
            raise ValueError("SCAN_SUPERSEDED")
    return ledger.report(root, zone)


def score_one(db, root, zone, ledger, propose, quiet_reason):
    """Run one shadow proposal on verified whole text with no writer transaction held."""
    reason = quiet_reason()
    if reason:
        return reason
    row = ledger.next_item(root, zone)
    if row is None:
        return "IDLE"
    path, digest, token = row
    key = path_key(root)
    before = observed(db, path, zone)
    if before.reason != "MATCH" or before.digest != digest:
        return ledger.record(key, path, zone, token, before)
    reason = quiet_reason()
    if reason:
        return reason
    try:
        result = propose(before.text)
    except Exception as exc:
        return ledger.defer(path, zone, token, digest, f"INFERENCE_ERROR:{type(exc).__name__}")
    if not isinstance(result, dict):
        return ledger.defer(path, zone, token, digest, "INVALID_PROPOSAL")
    status = result.get("status")
    if status not in ("KEEP", "PROPOSE_DECLINE") or result.get("authority") != "proposer_only":
        return ledger.defer(path, zone, token, digest, str(result.get("reason") or "INVALID_PROPOSAL"))
    after = observed(db, path, zone)
    if before != after:
        ledger.record(key, path, zone, token, after)
        return "CHANGED_DURING_PROPOSAL"
    return ledger.proposal(key, path, zone, token, after, status)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Independent watcher coverage and eligibility census")
    parser.add_argument("mode", choices=("baseline", "observe", "report"))
    parser.add_argument("--catalog", required=True, type=Path)
    parser.add_argument("--folder", required=True, type=Path)
    parser.add_argument("--zone", required=True)
    parser.add_argument("--ledger", required=True, type=Path)
    args = parser.parse_args(argv)
    with closing(sqlite3.connect(args.catalog.resolve().as_uri() + "?mode=ro", uri=True)) as catalog:
        rows = [r for r in catalog.execute("SELECT path,db_path,recursive FROM watched_folders WHERE zone=?",
                                           (args.zone,)) if path_key(r[0]) == path_key(args.folder)]
    if len(rows) != 1:
        raise ValueError("WATCHED_SCOPE_MISSING_OR_AMBIGUOUS")
    folder, database, recursive = rows[0]
    source = Path(database)
    if not source.exists():
        source = args.catalog
    if args.mode == "report":
        with closing(sqlite3.connect(args.ledger.resolve().as_uri() + "?mode=ro", uri=True)) as side:
            marker = side.execute("PRAGMA application_id").fetchone()
            if not marker or marker[0] != ShadowLedger.APP_ID:
                raise ValueError("FOREIGN_DATABASE")
            result = report_states(side, folder, args.zone)
    else:
        with ShadowLedger(args.ledger, [args.catalog, source]) as ledger:
            with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                result = scan_folder(db, Path(folder), args.zone, bool(recursive), ledger, baseline=args.mode == "baseline")
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
