' clm_run_hidden.vbs - launch a PowerShell runner fully hidden (no console flash).
' Usage: wscript.exe "clm_run_hidden.vbs" "<full-path-to-runner.ps1>" [/wait]
' wscript.exe is a GUI-subsystem host: it never allocates a console window,
' and WshShell.Run with intWindowStyle=0 starts the child hidden from t=0,
' eliminating the brief conhost flash that -WindowStyle Hidden cannot prevent.
' /wait (optional 2nd argument, case-insensitive): wait for the runner and
' WScript.Quit with its exit code, so Task Scheduler LastTaskResult shows the
' runner's result. Without /wait the behaviour is unchanged (fire-and-forget).
Option Explicit
Dim sh, ps1, cmd, waitFor, exitCode
Set sh = CreateObject("WScript.Shell")
If WScript.Arguments.Count < 1 Then WScript.Quit 2
ps1 = WScript.Arguments(0)
waitFor = False
If WScript.Arguments.Count >= 2 Then
    If LCase(WScript.Arguments(1)) = "/wait" Then waitFor = True
End If
cmd = "powershell.exe -NoProfile -ExecutionPolicy Bypass -File """ & ps1 & """"
If waitFor Then
    ' 0 = hidden window, True = wait for the child; propagate its exit code.
    exitCode = sh.Run(cmd, 0, True)
    WScript.Quit exitCode
Else
    ' 0 = hidden window, False = do not wait (fire-and-forget)
    sh.Run cmd, 0, False
End If
