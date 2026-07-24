# Task for gentle-ai-worker

Implement the bounded ToolQ terminal-flash fix in project D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ. Scope: identify active runtime code paths that intentionally use Windows CREATE_NEW_CONSOLE or visible cmd/python launch for background ToolQ operations, then make the smallest safe change so background jobs launch without a terminal (prefer CREATE_NO_WINDOW and DETACHED_PROCESS where appropriate, redirect stdio safely). Prior evidence: active bin\mode_manager.py line ~141 launches cmd /c start_llama.bat with CREATE_NEW_CONSOLE; qsleep\bin\idle_watcher.py launches qnight with CREATE_NEW_CONSOLE; bin\clm_lib\routes_write.py has background Popen CREATE_NEW_CONSOLE around lines ~1208 and ~1271. Do not modify research snapshots. Inspect exact code and tests before writing. The user explicitly authorized: 'tiến hành sửa ToolQ không nhảy terminal'. Project policy requires project mutations through Orchestrator HTTP [A] at http://localhost:8083, not native file writes; use [A] write tools and preserve audit/session metadata. Run focused tests/validation but do not restart services and do not commit. Return changed paths, exact rationale, test output, and residual risks. If important discoveries or bug fixes arise, save them to Engram via available memory save tool with projectTag 'ToolQ' before returning.

## Acceptance Contract
Acceptance level: verified
Completion is not accepted from prose alone. End with a structured acceptance report.

Criteria:
- criterion-1: Implement the requested change without widening scope

Required evidence: changed-files, tests-added, commands-run, validation-output, residual-risks, no-staged-files

Finish with a fenced JSON block tagged `acceptance-report` in this shape:
Use empty arrays when no items apply; array fields contain strings unless object entries are shown.
`criteriaSatisfied[].status` must be exactly one of: satisfied, not-satisfied, not-applicable.
`commandsRun[].result` must be exactly one of: passed, failed, not-run.
`manualNotes` and `notes` are optional strings; an empty string means no note and does not satisfy `manual-notes` evidence.
```acceptance-report
{
  "criteriaSatisfied": [
    {
      "id": "criterion-1",
      "status": "satisfied",
      "evidence": "specific proof"
    }
  ],
  "changedFiles": [
    "src/file.ts"
  ],
  "testsAddedOrUpdated": [
    "test/file.test.ts"
  ],
  "commandsRun": [
    {
      "command": "command",
      "result": "passed",
      "summary": "short result"
    }
  ],
  "validationOutput": [
    "validation output or concise summary"
  ],
  "residualRisks": [
    "none"
  ],
  "noStagedFiles": true,
  "diffSummary": "short description of the diff",
  "reviewFindings": [
    "blocker: file.ts:12 - issue found, or no blockers"
  ],
  "manualNotes": "anything else the parent should know"
}
```