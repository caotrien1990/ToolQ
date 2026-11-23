# FW v15 §5 - Job 2 (processor) scheduled-task wrapper.
# WHY a wrapper: clm_run_hidden.vbs forwards ONLY the script path (its argument
# contract is pinned by bin/clm_activation_scripts_test.py), so the --job
# selector cannot ride through the shared launcher. Each job task points at its
# own wrapper, which calls the ONE shared runner with -Job. No logic is
# duplicated here: budgets, logging and exit-code reporting stay in the runner.
# Created DISABLED at step 1 (§8); enabled at step 2 (purge) / step 3 (jobs 1+2).
& "$PSScriptRoot\clm_folder_watcher_runner.ps1" -Job processor
exit $LASTEXITCODE
