@echo off
setlocal
"D:\softwares\python\python313\python.exe" "%~dp0enable_rpa_codex_execution.py" rpa_C --network --apply --restart
set "RESULT=%ERRORLEVEL%"
if not "%RESULT%"=="0" echo Setup failed. Send the error above to your local Codex.
pause
exit /b %RESULT%
