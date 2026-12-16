@echo off
setlocal
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0ps1\manual-leader-write-follower-catchup.ps1" %*
exit /b %errorlevel%
