@echo off
rem Opens the recorder window without a console. Uses .venv next to this file if there is one, otherwise pythonw from PATH.
setlocal
set "PY=%~dp0.venv\Scripts\pythonw.exe"
if not exist "%PY%" set "PY=pythonw"
start "" /d "%~dp0." "%PY%" "%~dp0gui.pyw"
