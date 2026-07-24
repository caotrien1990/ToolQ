# clm_folder_watcher_runner.ps1 — scheduled task runner for folder watcher
# Runs every 10 min via Windows Task Scheduler "ClaudeMemLibrarianFolderWatch"
$ErrorActionPreference = "Stop"
$BIN = Split-Path -Parent $MyInvocation.MyCommand.Definition
$PY = "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator\venv312\Scripts\python.exe"
$DB = "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db"
$LOG = "$BIN\clm_folder_watcher.log"
$ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
Add-Content -Path $LOG -Value "[$ts] folder_watcher start"
try {
    $output = & $PY "$BIN\clm_folder_watcher.py" --db "$DB" 2>&1
    Add-Content -Path $LOG -Value $output
    Add-Content -Path $LOG -Value "[$ts] folder_watcher done OK"
} catch {
    Add-Content -Path $LOG -Value "[$ts] folder_watcher ERROR: $_"
}
