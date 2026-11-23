# FW v15 §2/§4 + SE - the WEEKLY full-rescan reconciler: the fourth job task.
# WHY a separate wrapper: clm_run_hidden.vbs forwards ONLY the script path (its
# argument contract is pinned by bin/clm_activation_scripts_test.py), so a
# -FullRescan switch cannot ride through the shared launcher - and it cannot ride
# on the Job 1 wrapper either, because that one has no switch to receive it.
# Same ENTRY POINT as Job 1 (--job inventory) plus --full-rescan, which satisfies
# the FW guard by construction (clm_folder_watcher.py:5301-5302 rejects
# --full-rescan unless --job inventory). Budget policy is Job 1 policy: the runner
# gives every job task 300s and the walk its 240s deadline, so a rescan that
# overruns stops and resumes from the inventory cursor on the next Sunday.
# Created DISABLED at step 1 (§8); enabled at step 3 together with Jobs 1+2.
& "$PSScriptRoot\clm_folder_watcher_runner.ps1" -Job inventory -FullRescan
exit $LASTEXITCODE
