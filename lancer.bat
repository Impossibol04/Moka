@echo off
cd /d "%~dp0"
where py >nul 2>nul && (set PY=py) || (set PY=python)
start "" http://127.0.0.1:8080
%PY% fouine.py serve
pause
