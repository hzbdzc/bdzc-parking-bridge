@echo off
setlocal DisableDelayedExpansion

rem Synchronize the project before asking an existing GUI to exit.
cd /d "%~dp0" || exit /b 1
set "HKPARKING_CONFIG=%~dp0config.json"
if /i "%~1"=="--check" goto run
where uv.exe >nul 2>nul
if errorlevel 1 (
    echo [bdzc_parking] uv.exe was not found in PATH.
    goto fail
)
uv sync --frozen --no-dev --inexact || goto fail

:run
if not exist ".venv\Scripts\python.exe" goto fail
".venv\Scripts\python.exe" -I -m bdzc_parking.launcher "%~1"
if errorlevel 1 goto fail
exit /b 0

:fail
echo [bdzc_parking] Startup or check failed. See the message above and logs\restart.log.
if "%~1"=="" pause
exit /b 1
