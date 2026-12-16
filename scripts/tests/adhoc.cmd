@echo off
setlocal EnableExtensions EnableDelayedExpansion

rem Universal wrapper for adhoc-*.ps1 scripts.
rem Usage: adhoc.cmd <script> [params...]
rem        adhoc.cmd -h

set "HERE=%~dp0ps1\"
set "HELPEXIT=0"

if not "%~1"=="" goto :havearg
set "HELPEXIT=1"
goto :help
:havearg
if /I "%~1"=="-h" goto :help
if /I "%~1"=="--help" goto :help
if /I "%~1"=="-Help" goto :help
if "%~1"=="/?" goto :help

rem Accept short name, full name, or full file name.
set "KEY=%~1"
if /I "!KEY:~0,6!"=="adhoc-" set "KEY=!KEY:~6!"
if /I "!KEY:~-4!"==".ps1" set "KEY=!KEY:~0,-4!"

if /I "!KEY!"=="lock-query-cas"     set "PS1=adhoc-lock-query-cas.ps1"
if /I "!KEY!"=="load-writer"        set "PS1=adhoc-load-writer.ps1"
if /I "!KEY!"=="load-poll-follower" set "PS1=adhoc-load-poll-follower.ps1"

if defined PS1 goto :found
echo ERROR: unknown adhoc script '!KEY!'.
set "HELPEXIT=1"
goto :help
:found

set "SCRIPT=!HERE!!PS1!"
if exist "!SCRIPT!" goto :collect
echo ERROR: script not found: !SCRIPT!
exit /b 1

rem Drop the selector and forward the rest verbatim (quotes are preserved).
:collect
shift
set "ARGS="
:build
if "%~1"=="" goto :run
set "ARGS=!ARGS! %1"
shift
goto :build

:run
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "!SCRIPT!" !ARGS!
exit /b %errorlevel%

:help
echo adhoc.cmd - universal wrapper for ad-hoc tests against an already running cluster.
echo.
echo Usage:
echo   adhoc.cmd ^<script^> [params...]
echo   adhoc.cmd -h
echo.
echo Available scripts:
echo   lock-query-cas      -^> adhoc-lock-query-cas.ps1
echo       PUT /query -^> GET /query -^> LOCK -^> PUT+CAS while locked -^> GET
echo       -^> RELEASE -^> PUT+CAS after unlock -^> GET
echo       Params: -BaseUrl ^<url^>   (default http://localhost:18080)
echo   load-writer         -^> adhoc-load-writer.ps1
echo       Background PowerShell job writing kStart..kEnd to the leader; prints job id.
echo       Params: -LeaderUrl ^<url^> -Start ^<int^> -End ^<int^> -DelayMs ^<int^>
echo   load-poll-follower  -^> adhoc-load-poll-follower.ps1
echo       Same background load plus polling follower /status,/log with a catch-up summary.
echo       Params: -LeaderUrl ^<url^> -FollowerUrl ^<url^> -Start ^<int^> -End ^<int^>
echo               -DelayMs ^<int^> -PollCount ^<int^> -PollIntervalSec ^<int^>
echo.
echo Examples:
echo   adhoc.cmd lock-query-cas
echo   adhoc.cmd lock-query-cas -BaseUrl http://localhost:18080
echo   adhoc.cmd load-poll-follower -FollowerUrl http://localhost:18081 -Start 32 -End 80
echo   adhoc.cmd -h
echo.
echo Notes:
echo   - Adhoc scripts do NOT start/stop nodes. Start the cluster first:
echo       scripts\runtime\start-cluster.cmd 3 18080
echo   - Per-script help: adhoc.cmd ^<script^> -h
echo   - The wrapper runs PowerShell with -ExecutionPolicy Bypass (no direct .ps1 policy error).
echo   - Defaults: leader http://localhost:18080, follower http://localhost:18081.
exit /b !HELPEXIT!
