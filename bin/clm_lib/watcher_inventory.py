"""Crash-safe continuation of a bounded, handle-verified folder inventory."""
from bisect import bisect_right
import hashlib
import json
import os
from pathlib import Path
from typing import TypedDict


class Snapshot(TypedDict):
    dirs: list[str]
    after: str | None
    stamps: dict[str, list[int]]
    files: dict[str, tuple[float, int]]
    filtered: list[str]
    remaining: list[str] | None
    errors: list[str]
    refreshed: list[str]


def directory_stamp(path):
    stat = os.stat(path, follow_symlinks=False)
    return [stat.st_dev, stat.st_ino, stat.st_mtime_ns]


class Inventory:
    def __init__(self, conn, root, policy, expired):
        self.conn = conn
        self.root = str(Path(root))
        self.expired = expired
        self.key = json.dumps([os.path.normcase(os.path.abspath(root)), *policy[:2]])
        self.policy = json.dumps(policy, ensure_ascii=False)
        conn.execute("CREATE TABLE IF NOT EXISTS watcher_inventory_cursor "
                     "(scope TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        row = conn.execute("SELECT payload FROM watcher_inventory_cursor WHERE scope=?", (self.key,)).fetchone()
        self.state = self.fresh()
        self.invalidated = False
        self.previous = {}
        if row:
            digest, _, payload = row[0].partition(":")
            intact = digest == self.checksum(payload)
            if intact:
                self.state = json.loads(payload)
            # A prior I/O error is not negative membership evidence. Retry the walk.
            self.invalidated = not intact or bool(self.state["errors"]) or not self.reconcile()
            if self.invalidated:
                self.state = self.fresh()
        pending = self.state["remaining"]
        self.pending = set(pending) if pending is not None else None
        self.paused = False
        self.steps = 0
        self.resumed = bool(row and not self.invalidated)

    def checksum(self, payload):
        return hashlib.sha256((self.policy + "\n" + payload).encode("utf-8")).hexdigest()

    def fresh(self) -> Snapshot:
        return Snapshot(dirs=[self.root], after=None, stamps={}, files={}, filtered=[], remaining=None,
                        errors=[], refreshed=[])

    def reconcile(self):
        """Revisit changed directory listings without rewinding unrelated work."""
        state = self.state
        dirty = set()
        replaced = set()
        refreshed = set(state.get("refreshed", []))
        for path, old in state["stamps"].items():
            try:
                stamp = directory_stamp(path)
            except FileNotFoundError:
                stamp = None
            if stamp == old:
                continue
            if stamp is None or stamp[:2] != old[:2]:
                if path == self.root:
                    return False
                replaced.add(path)
                dirty.add(os.path.dirname(path))  # rediscover it through a verified parent
            elif path not in refreshed:
                # Recheck each changed listing once per logical walk. If it changes
                # again, finish its tail and protect it from removal at finalization.
                dirty.add(path)
        if not dirty:
            return True

        def discarded(path):
            if not replaced:
                return False
            current = path
            while current not in replaced:
                parent = os.path.dirname(current)
                if current == parent:
                    return False
                current = parent
            return True

        active = state["dirs"][-1] if state["dirs"] else None
        stack = [p for p in state["dirs"] if not discarded(p)]
        dirty = {p for p in dirty if not discarded(p)}
        for path in list(state["stamps"]):
            if path in dirty or discarded(path):
                del state["stamps"][path]
        state["refreshed"] = sorted((refreshed | dirty) - replaced)
        def refresh_member(path):
            return os.path.dirname(path) in dirty or discarded(path)

        self.previous = {p: sig for p, sig in state["files"].items() if refresh_member(p)}
        for path in self.previous:
            del state["files"][path]
        state["filtered"] = [p for p in state["filtered"] if not refresh_member(p)]
        if active in dirty or (active is not None and discarded(active)):
            state["after"] = None
        queued = set(stack)
        state["dirs"] = sorted(dirty - queued) + stack
        return True

    def observe(self, path, mtime, size):
        signature = (mtime, size)
        self.state["files"][path] = signature
        if self.pending is not None and tuple(self.previous.get(path, ())) != signature:
            self.pending.add(path)

    def changed_directories(self):
        changed = set()
        for path, stamp in self.state["stamps"].items():
            try:
                if directory_stamp(path) == stamp:
                    continue
            except OSError:
                pass
            changed.add(path)
        return changed

    def valid(self):
        return not self.changed_directories()

    def save(self):
        payload = json.dumps(self.state, ensure_ascii=False)
        self.conn.execute("INSERT INTO watcher_inventory_cursor VALUES(?,?) "
                          "ON CONFLICT(scope) DO UPDATE SET payload=excluded.payload",
                          (self.key, self.checksum(payload) + ":" + payload))
        self.conn.commit()

    def finish(self):
        self.conn.execute("DELETE FROM watcher_inventory_cursor WHERE scope=?", (self.key,))
        self.conn.commit()

    def stop(self):
        self.paused = bool(self.steps and self.expired())
        return self.paused

    def filenames(self, names):
        names.sort()
        after = self.state["after"]
        start = bisect_right(names, after) if after is not None else 0
        for name in names[start:]:
            if self.stop():
                return
            yield name
            self.state["after"] = name
            self.steps += 1

    def directories(self, walk, recursive, onerror, *, onfiltered=None):
        # walk keeps its verified directory handle open until our caller consumes the names.
        stack = self.state["dirs"]
        queued = set(stack)
        while stack:
            if self.stop():
                return
            directory = stack[-1]
            children = []
            try:
                stamp = directory_stamp(directory)
                self.state["stamps"].setdefault(directory, stamp)
                walk_kw = {"onerror": onerror}
                if onfiltered is not None:
                    walk_kw["onfiltered"] = onfiltered
                for path, dirs, names in walk(directory, recursive=False, **walk_kw):
                    yield path, dirs, self.filenames(names)
                    if self.paused:
                        return
                    if recursive:
                        # Only unvisited children are pushed when a parent is refreshed.
                        children = [child for d in sorted(dirs, reverse=True)
                                    if (child := str(Path(path) / d)) not in self.state["stamps"]
                                    and child not in queued]
            except OSError as exc:
                onerror(exc)
            stack.pop()
            stack.extend(children)
            queued.discard(directory)
            queued.update(children)
            self.state["after"] = None
            self.steps += 1
