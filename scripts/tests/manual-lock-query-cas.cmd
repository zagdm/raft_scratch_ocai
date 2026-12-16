@echo off
setlocal
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0ps1\manual-lock-query-cas.ps1" %*
exit /b %errorlevel%
