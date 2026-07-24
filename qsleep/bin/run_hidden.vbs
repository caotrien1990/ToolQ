Set WshShell = CreateObject("WScript.Shell")
If WScript.Arguments.Count < 1 Then
    WScript.Echo "Usage: run_hidden.vbs <command>"
    WScript.Quit 1
End If

cmd = WScript.Arguments(0)
WshShell.Run cmd, 0, False
