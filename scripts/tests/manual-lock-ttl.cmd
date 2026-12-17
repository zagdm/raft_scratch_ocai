@echo off
setlocal
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0ps1\manual-lock-ttl.ps1" %*
exit /b %errorlevel%
