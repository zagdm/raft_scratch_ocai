@echo off
setlocal
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0ps1\manual-five-node-quorum.ps1" %*
exit /b %errorlevel%
