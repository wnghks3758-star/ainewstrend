@echo off
cd /d "%~dp0"
title ainewstrend collector
if not exist ".venv\Scripts\python.exe" (
    echo .venv not found. Run setup_venv.bat first.
    pause
    exit /b 1
)
if not exist ".env" (
    echo .env not found. Copy .env.example to .env and fill in your API keys.
    pause
    exit /b 1
)
.venv\Scripts\python.exe -m news_pipeline.collection schedule %*
echo.
echo Collector stopped (exit code %errorlevel%).
pause
