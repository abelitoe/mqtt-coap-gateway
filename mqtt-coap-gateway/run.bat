@echo off
REM Pemakaian (Command Prompt Windows):
REM   run.bat test
REM   run.bat smoke
REM   run.bat experiment
REM   run.bat article
REM   run.bat analyze results\<run-id>
set PYTHONPATH=%~dp0src
if "%1"=="test" python -m unittest discover -s tests -v
if "%1"=="smoke" python -m mcgw.runner --scenarios R1 R2 --reps 3 --rep-seconds 6 --run-id smoke %2 %3
if "%1"=="experiment" python -m mcgw.runner --scenarios R1 R2 %2 %3
if "%1"=="article" python -m mcgw.runner --scenarios A1 A2 A3 A4 %2 %3
if "%1"=="analyze" python -m mcgw.analyze %2
