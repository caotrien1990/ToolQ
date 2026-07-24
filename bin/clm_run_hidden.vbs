' clm_run_hidden.vbs - launch a PowerShell runner fully hidden (no console flash).
' Usage: wscript.exe "clm_run_hidden.vbs" "<full-path-to-runner.ps1>"
' wscript.exe is a GUI-subsystem host: it never allocates a console window,
' and WshShell.Run with intWindowStyle=0 starts the child hidden from t=0,
' eliminating the brief conhost flash that -WindowStyle Hidden cannot prevent.
Option Explicit
Dim sh, ps1, cmd
Set sh = CreateObject("WScript.Shell")
If WScript.Arguments.Count < 1 Then WScript.Quit 2
ps1 = WScript.Arguments(0)
cmd = "powershell.exe -NoProfile -ExecutionPolicy Bypass -File """ & ps1 & """"
' 0 = hidden window, False = do not wait (fire-and-forget)
sh.Run cmd, 0, False
