#!/usr/bin/env python3
"""WS2 2026-08-06: compact qsleep_failed_groups.jsonl.

The ledger grows one line per failed group per 24h cooldown and is never
compacted, so it accumulates ghost entries: raw ids that no longer exist, were
deleted, or already have live distilled_points. Those ghosts inflate the
resident's distill_pending count and the runner's deferred set.

Classification per entry (DB truth, read-only):
  DROP   raw id not in raw_turns                    -> gone (re-imported/purged)
  DROP   raw id deleted_at set                      -> soft-deleted
  DROP   raw id has a live distilled_point          -> already distilled
  KEEP   raw id alive, no live dp, valid retry      -> still genuinely pending
  ARCHIVE malformed line / unparseable JSON         -> kept for forensics

Output: new active ledger (atomic replace) + timestamped archive of dropped/
malformed lines under backups/fix_campaign_20260806T170247/.

Default is --dry-run (prints counts only, writes nothing). Pass --apply to
rewrite the ledger. NEVER run --apply while the resident/runner is writing to
the ledger — this script does not take the qsleep lock; the operator must
ensure writers are stopped first.
"""
import argparse
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
LED = HOME / "qsleep" / "ledger"
LEDGER = LED / "qsleep_failed_groups.jsonl"
DB = str(HOME / "librarian.db")
ARCHIVE_DIR = HOME / "backups" / "fix_campaign_20260806T170247"


def _load_db_state(db_path):
    """Return (alive_ids, deleted_ids, distilled_ids) sets from raw_turns/distilled_points."""
    alive, deleted, distilled = set(), set(), set()
    con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=30)
    try:
        for rid, da in con.execute("SELECT id, COALESCE(deleted_at,'') FROM raw_turns"):
            try:
                i = int(rid)
            except Exception:
                continue
            if da:
                deleted.add(i)
            else:
                alive.add(i)
        try:
            for (rid,) in con.execute(
                    "SELECT DISTINCT raw_turn_id FROM distilled_points "
                    "WHERE COALESCE(deleted_at,'')='' AND raw_turn_id IS NOT NULL"):
                try:
                    distilled.add(int(rid))
                except Exception:
                    continue
        except sqlite3.Error:
            pass  # distilled_points missing -> nothing distilled
    finally:
        con.close()
    return alive, deleted, distilled


def classify_entry(rec, alive, deleted, distilled, now):
    """Return (verdict, detail). verdict in keep|drop|archive.

    WS2 R2 (2026-08-06) — DEFECT 3 fix: an unparseable next_retry_at must be
    treated as a malformed record (archive) and must NOT abort the whole
    compact pass. float() used to live outside any try, so a single record
    with next_retry_at="bad" / {} / [] / NaN would raise and abort main().
    """
    if not isinstance(rec, dict):
        return "archive", "not_a_dict"
    raw_ids = rec.get("raw_ids")
    if not isinstance(raw_ids, list) or not raw_ids:
        return "archive", "missing_raw_ids"
    try:
        ids = [int(x) for x in raw_ids]
    except Exception:
        return "archive", "raw_ids_not_int"
    if rec.get("quarantined"):
        return "keep", "quarantined"
    # Split ids by DB truth
    pending = [i for i in ids if i in alive and i not in distilled]
    if not pending:
        return "drop", "no_pending_raw"
    # Some ids may be ghosts/deleted/distilled: if a subset remains pending,
    # keep a slimmed entry carrying only the still-pending ids.
    # DEFECT 3: any parse failure on next_retry_at -> archive this entry, not abort.
    try:
        retry_at = float(rec.get("next_retry_at") or 0)
        # Reject non-finite values (NaN, inf) — they break ordering semantics.
        if retry_at != retry_at or retry_at in (float("inf"), float("-inf")):
            return "archive", "next_retry_at_non_finite"
    except (TypeError, ValueError):
        return "archive", "next_retry_at_unparseable"
    detail = "pending=%d_of_%d" % (len(pending), len(ids))
    if retry_at <= now:
        detail += ",retry_due"
    return "keep", detail, pending


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true",
                    help="rewrite the ledger (default: dry-run, prints counts only)")
    ap.add_argument("--ledger", default=str(LEDGER))
    ap.add_argument("--db", default=DB)
    args = ap.parse_args()

    ledger = Path(args.ledger)
    if not ledger.exists():
        print(json.dumps({"ok": True, "note": "ledger_missing", "ledger": str(ledger)}))
        return 0

    alive, deleted, distilled = _load_db_state(args.db)
    now = time.time()

    kept_lines, dropped_lines, archived_lines = [], [], []
    counts = {"total": 0, "keep": 0, "drop": 0, "archive": 0,
              "drop_no_pending": 0, "slimmed": 0}
    with open(ledger, encoding="utf-8") as f:
        for line in f:
            raw = line.rstrip("\n")
            if not raw.strip():
                continue
            counts["total"] += 1
            try:
                rec = json.loads(raw)
            except Exception:
                counts["archive"] += 1
                archived_lines.append(raw)
                continue
            out = classify_entry(rec, alive, deleted, distilled, now)
            verdict, detail = out[0], out[1]
            if verdict == "keep":
                counts["keep"] += 1
                if len(out) == 3:  # slimmed subset pending
                    new_rec = dict(rec)
                    if len(out[2]) != len(rec.get("raw_ids") or []):
                        new_rec["raw_ids"] = out[2]
                        counts["slimmed"] += 1
                    kept_lines.append(json.dumps(new_rec, ensure_ascii=False))
                else:
                    kept_lines.append(raw)
            elif verdict == "drop":
                counts["drop"] += 1
                if detail == "no_pending_raw":
                    counts["drop_no_pending"] += 1
                dropped_lines.append(raw)
            else:
                counts["archive"] += 1
                archived_lines.append(raw)

    report = {
        "ok": True,
        "apply": bool(args.apply),
        "ledger": str(ledger),
        "db_state": {"alive": len(alive), "deleted": len(deleted),
                     "distilled": len(distilled)},
        "counts": counts,
    }

    if args.apply:
        ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
        ts = time.strftime("%Y%m%dT%H%M%S")
        archive_path = ARCHIVE_DIR / ("failed_groups_compact_%s.jsonl" % ts)
        with open(archive_path, "w", encoding="utf-8") as f:
            for line in dropped_lines + archived_lines:
                f.write(line + "\n")
        # Atomic replace: write temp in same dir then os.replace over the ledger.
        tmp = ledger.with_suffix(ledger.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            for line in kept_lines:
                f.write(line + "\n")
        os.replace(tmp, ledger)
        report["archive"] = str(archive_path)
        report["written"] = {"kept": len(kept_lines),
                             "archived": len(dropped_lines) + len(archived_lines)}

    print(json.dumps(report, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
