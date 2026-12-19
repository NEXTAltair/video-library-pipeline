@echo off
rem _EDCBX_DIRECT_
rem _EDCBX_HIDE_
set "PWSH=%ProgramFiles%\PowerShell\7\pwsh.exe"
if not exist "%PWSH%" set "PWSH=%LOCALAPPDATA%\Microsoft\WindowsApps\pwsh.exe"
"%PWSH%" -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0autoencode.ps1"
exit /b %ERRORLEVEL%
