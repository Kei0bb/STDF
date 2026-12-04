@echo off
setlocal
cd /d "%~dp0.."

set "PYTHONUNBUFFERED=1"
set "LOG=%CD%\var\logs\marimo.log"
if not exist "%CD%\var\logs" mkdir "%CD%\var\logs"

echo [marimo service] start %DATE% %TIME% >> "%LOG%"
call "%~dp0start_marimo.bat" <NUL >> "%LOG%" 2>&1
set "RC=%ERRORLEVEL%"
echo [marimo service] exit code %RC% %DATE% %TIME% >> "%LOG%"
exit /b %RC%
