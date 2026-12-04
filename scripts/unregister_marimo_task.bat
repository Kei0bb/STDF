@echo off
setlocal

echo Removing Task Scheduler task: STDF Marimo
schtasks /Delete /TN "STDF Marimo" /F
if errorlevel 1 (
    echo The task was not found or could not be removed.
) else (
    echo Removed.
)

pause
