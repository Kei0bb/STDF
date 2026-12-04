Set fso = CreateObject("Scripting.FileSystemObject")
Set shell = CreateObject("WScript.Shell")
scriptDir = fso.GetParentFolderName(WScript.ScriptFullName)
bat = scriptDir & "\start_marimo_service.bat"
shell.Run """" & bat & """", 0, True
