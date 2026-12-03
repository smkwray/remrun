@echo off
rem Keep this launcher's variables out of the calling shell.
setlocal DisableDelayedExpansion
rem An inherited ERRORLEVEL variable would hide the command's exit code below.
set "ERRORLEVEL="
set "REMRUN_ROOT=%~dp0\.."
rem Commands remrun launches here get the caller's PYTHONPATH back, not this one.
set "REMRUN_CALLER_PYTHONPATH=unset"
if defined PYTHONPATH set "REMRUN_CALLER_PYTHONPATH=set:%PYTHONPATH%"
set "PYTHONPATH=%REMRUN_ROOT%\src;%PYTHONPATH%"
set "REMRUN_LAUNCHER_PYTHONPATH=%PYTHONPATH%"
python -m remrun.cli %*
endlocal & exit /b %errorlevel%
