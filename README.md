# ToolQ

Local librarian / retrieval stack for clau-mem ([Q]). See `PROJECT_CONTEXT.md` and `PROJECT_MAP.md` for scope and directory layout, and `DEV_EVIDENCE.md` for the running evidence log.

## Bootstrap after a fresh clone

The repository ships a durable shazam pre-commit hook tracked at
`.githooks/pre-commit`, but `core.hooksPath` lives in local `.git/config`
and is **not** tracked, so a fresh clone runs no hook until you opt in once:

- POSIX / Git Bash: `bash .githooks/setup`
- Windows cmd:      `.githooks\setup.cmd`

The script is idempotent — safe to re-run any time. It sets
`core.hooksPath=.githooks`, verifies the tracked hook still carries the
"shazam" marker (so a later pi-shazam reinstall detects and skips it), and
exits non-zero if anything is off. A fresh-clone regression test lives at
`tests/test_githooks_fresh_clone.py`.
