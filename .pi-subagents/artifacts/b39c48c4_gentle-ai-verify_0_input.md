# Task for gentle-ai-verify

Verify the completed bounded ToolQ fix in D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ. Read-only verification only, no writes, no restart, no commit. Changed files: bin\mode_manager.py, qsleep\bin\idle_watcher.py, bin\clm_lib\routes_write.py, bin\clm_gemma_audit.py. Confirm active non-research Python code no longer uses CREATE_NEW_CONSOLE; background Popen calls use CREATE_NO_WINDOW/DETACHED_PROCESS and safe stdio semantics; run Python syntax/compile checks and the narrowest relevant tests available. Use Orchestrator HTTP through ctx_execute at http://localhost:8083 with metadata session_id='pi-session-20260716', task_epoch=2, prompt_hash='29a08fc9b0880558cd221c52561d07b93225df8aeefafbfd79860e94d4e21f7b'. Project mutations are forbidden. If command execution needs protected tools, retrieve token without printing it. Return concise PASS/FAIL evidence and residual runtime risk.

## Acceptance Contract
Acceptance level: verified
Completion is not accepted from prose alone. End with a structured acceptance report.

Criteria:
- criterion-1: Return concrete findings with file paths and severity when applicable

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