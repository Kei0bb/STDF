@echo off
setlocal
cd /d "%~dp0.."

uv run python scripts\register_marimo_task.py
if errorlevel 1 pause
