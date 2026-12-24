' Launch DSH Law Search Proxy silently (0 = hidden window, False = do not wait)
Option Explicit
Dim ws, fso, here, root, cmd
Set ws = CreateObject("WScript.Shell")
Set fso = CreateObject("Scripting.FileSystemObject")
here = fso.GetParentFolderName(WScript.ScriptFullName)
root = fso.GetParentFolderName(here)
ws.CurrentDirectory = root
cmd = "node """ & root & "\src\dsh-search-proxy.js"""
ws.Run cmd, 0, False
