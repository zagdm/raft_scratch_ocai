@echo off
setlocal
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0ps1\manual-large-value.ps1" %*
exit /b %errorlevel%
