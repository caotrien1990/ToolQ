#!/usr/bin/env python3
"""Z2 batch ingest: rules (.council/*.md), skills (SKILL.md x186), schema (code_tools.py, schema.py).
Direct SQL INSERT into raw_turns + zone_index. Distill picks up status='captured' rows."""
import sqlite3, hashlib, os, glob, time
from datetime import datetime, timezone

DB = r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/21. ToolQ/librarian.db"
PROJ_ROOT = r"D:/0. TRIEN/1. DATA/DATA/5. VIBE APP/1. APP/8. ToolA/project-orchestrator"

SKILL_ROOTS = [
    r"C:/Users/ADMIN/.agents/skills",
    r"C:/Users/ADMIN/.zcode/skills",
    os.path.join(PROJ_ROOT, ".ToolA_Skill", "skills"),
    os.path.join(PROJ_ROOT, ".zcode", "cli", "plugins", "cache"),
]
COUNCIL_DIR = os.path.join(PROJ_ROOT, ".council")
SCHEMA_FILES = [
    os.path.join(PROJ_ROOT, "code_tools.py"),
    os.path.join(PROJ_ROOT, "orchestrator", "graph", "schema.py"),
]

MAX_CHUNK_CHARS = 2000
now = lambda: datetime.now(timezone.utc).isoformat()


def chunk_text(text, max_chars=MAX_CHUNK_CHARS):
    """Split text into ~max_chars chunks at paragraph boundaries."""
    if len(text) <= 10000:
        return [(text, 1, text.count("\n") + 1)]
    chunks = []
    idx = 0
    pos = 0
    while pos < len(text):
        end = min(pos + max_chars, len(text))
        if end < len(text):
            # try to break at paragraph
            br = text.rfind("\n\n", pos, end)
            if br > pos + max_chars // 2:
                end = br + 2
        chunk = text[pos:end]
        line_start = text[:pos].count("\n") + 1
        line_end = text[:end].count("\n") + 1
        chunks.append((chunk, line_start, line_end))
        pos = end
        idx += 1
    return chunks


def ingest_file(conn, path, zone, subzone, project, writer="A"):
    """Insert file as raw_turn(s) + zone_index. Returns (inserted, skipped)."""
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            content = f.read()
    except Exception as e:
        return (0, 0, str(e))

    chunks = chunk_text(content)
    inserted = 0
    skipped = 0
    ts = now()
    session_id = f"z2-ingest-{hashlib.md5(path.encode()).hexdigest()[:12]}"

    for idx, (chunk, line_start, line_end) in enumerate(chunks):
        prompt_sha = hashlib.sha256(chunk.encode("utf-8")).hexdigest()
        content_hash = hashlib.sha256(
            "|".join([writer, session_id, "file", path, prompt_sha, str(idx)]).encode("utf-8")
        ).hexdigest()

        cur = conn.execute(
            """INSERT OR IGNORE INTO raw_turns(
                writer, session_id, project, source_path,
                source_line_start, source_line_end, source_user_id, source_assistant_id,
                turn_index, user_timestamp, assistant_timestamp,
                user_prompt, assistant_response,
                prompt_sha256, response_sha256, content_hash,
                redacted, status, created_at, zone, source_type
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (writer, session_id, project, path,
             line_start, line_end, "", "", idx, ts, None,
             chunk, "", prompt_sha, "", content_hash,
             0, "captured", ts, zone, "file"),
        )
        if cur.rowcount > 0:
            row_id = cur.lastrowid
            conn.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (row_id,))
            conn.execute(
                "INSERT INTO zone_index(raw_turn_id, zone, subzone, ingested_at) VALUES(?,?,?,?)",
                (row_id, zone, subzone, ts),
            )
            inserted += 1
        else:
            skipped += 1
    return (inserted, skipped, None)


def main():
    conn = sqlite3.connect(DB, timeout=60)
    conn.execute("PRAGMA busy_timeout=60000")  # F021 standardized
    conn.execute("PRAGMA foreign_keys=ON")  # F026
    conn.execute("BEGIN")

    stats = {"rules": 0, "skills": 0, "schema": 0, "skipped": 0, "errors": []}

    # 1. .council/*.md (rules) — non-.bak
    council_files = sorted(glob.glob(os.path.join(COUNCIL_DIR, "*.md")))
    council_files = [f for f in council_files if not f.endswith((".bak", ".bak_ma"))]
    print(f".council/*.md: {len(council_files)} files")
    for f in council_files:
        ins, skip, err = ingest_file(conn, f, "Z2", "rules", "AQ_rules")
        if err:
            stats["errors"].append(f"{f}: {err}")
        stats["rules"] += ins
        stats["skipped"] += skip

    # 2. SKILL.md (skills) — 4 roots, recurse
    skill_files = set()
    for root in SKILL_ROOTS:
        if not os.path.isdir(root):
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            # don't skip dot-dirs here — we want .agents/.zcode
            for fn in filenames:
                if fn == "SKILL.md":
                    skill_files.add(os.path.join(dirpath, fn))
    skill_files = sorted(skill_files)
    print(f"SKILL.md: {len(skill_files)} files")
    for f in skill_files:
        ins, skip, err = ingest_file(conn, f, "Z2", "skills", "AQ_skills")
        if err:
            stats["errors"].append(f"{f}: {err}")
        stats["skills"] += ins
        stats["skipped"] += skip

    # 3. schema files
    for f in SCHEMA_FILES:
        if os.path.isfile(f):
            ins, skip, err = ingest_file(conn, f, "Z2", "schema", "AQ_schema")
            if err:
                stats["errors"].append(f"{f}: {err}")
            stats["schema"] += ins
            stats["skipped"] += skip

    conn.commit()
    conn.close()

    print(f"\n=== INGEST SUMMARY ===")
    print(f"rules inserted:  {stats['rules']}")
    print(f"skills inserted: {stats['skills']}")
    print(f"schema inserted: {stats['schema']}")
    print(f"skipped (dup):   {stats['skipped']}")
    print(f"errors:          {len(stats['errors'])}")
    for e in stats["errors"][:5]:
        print(f"  {e}")


if __name__ == "__main__":
    main()
