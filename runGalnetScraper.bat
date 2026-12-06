@echo off
setlocal

:: Navigate to the script's directory
cd /d "%~dp0"

set "RECREATE_VENV=0"
if /I "%~1"=="--recreate-venv" set "RECREATE_VENV=1"

where uv >nul 2>nul
if errorlevel 1 goto use_system_python
set "USE_UV=1"

if "%RECREATE_VENV%"=="1" goto create_environment
if exist .venv\Scripts\python.exe (
    .venv\Scripts\python.exe -m pip --version >nul 2>nul
    if not errorlevel 1 goto environment_ready
)

:create_environment
if "%USE_UV%"=="1" goto create_uv_environment
where py >nul 2>nul
if not errorlevel 1 (
    py -3 -m venv --clear .venv
) else (
    python -m venv --clear .venv
)
if errorlevel 1 exit /b 1
goto environment_ready

:create_uv_environment
uv venv --clear --force --seed .venv
if errorlevel 1 exit /b 1

goto environment_ready

:use_system_python
set "USE_UV=0"
if "%RECREATE_VENV%"=="1" goto create_environment
if exist .venv\Scripts\python.exe (
    .venv\Scripts\python.exe -m pip --version >nul 2>nul
    if not errorlevel 1 goto environment_ready
)
goto create_environment

:environment_ready
if "%USE_UV%"=="1" goto install_with_uv
.venv\Scripts\python.exe -m pip install -r requirements.txt
if errorlevel 1 exit /b 1
goto install_complete

:install_with_uv
uv pip install --python .venv\Scripts\python.exe -r requirements.txt
if errorlevel 1 exit /b 1

:install_complete
.venv\Scripts\python.exe -m playwright install chromium
if errorlevel 1 exit /b 1

echo Starting Galnet Scraper...
.venv\Scripts\python.exe galnet_scraper.py
set "EXIT_CODE=%ERRORLEVEL%"

:finish
if not "%EXIT_CODE%"=="0" echo Galnet Scraper failed with exit code %EXIT_CODE%.

pause
exit /b %EXIT_CODE%
