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
        if row:
            digest, _, payload = row[0].partition(":")
            intact = digest == self.checksum(payload)
            if intact:
                self.state = json.loads(payload)
            self.invalidated = not intact or not self.valid()
            if self.invalidated:
                self.state = self.fresh()
        self.paused = False
        self.steps = 0
        self.resumed = bool(row and not self.invalidated)

    def checksum(self, payload):
        return hashlib.sha256((self.policy + "\n" + payload).encode("utf-8")).hexdigest()

    def fresh(self) -> Snapshot:
        return Snapshot(dirs=[self.root], after=None, stamps={}, files={}, filtered=[], remaining=None, errors=[])

    def valid(self):
        try:
            return all(directory_stamp(p) == stamp for p, stamp in self.state["stamps"].items())
        except OSError:
            return False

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

    def directories(self, walk, recursive, onerror):
        # walk keeps its verified directory handle open until our caller consumes the names.
        stack = self.state["dirs"]
        while stack:
            if self.stop():
                return
            directory = stack[-1]
            children = []
            try:
                stamp = directory_stamp(directory)
                self.state["stamps"].setdefault(directory, stamp)
                for path, dirs, names in walk(directory, recursive=False, onerror=onerror):
                    yield path, dirs, self.filenames(names)
                    if self.paused:
                        return
                    if recursive:
                        children = [str(Path(path) / d) for d in sorted(dirs, reverse=True)]
            except OSError as exc:
                onerror(exc)
            stack.pop()
            stack.extend(children)
            self.state["after"] = None
            self.steps += 1
