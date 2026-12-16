@echo off
setlocal
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0ps1\manual-follower-redirect.ps1" %*
exit /b %errorlevel%
