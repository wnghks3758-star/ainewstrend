@echo off
cd /d "%~dp0"
echo [1/3] Creating virtual environment (.venv)...
python -m venv .venv
if errorlevel 1 goto :err
echo [2/3] Installing Python packages...
.venv\Scripts\python.exe -m pip install -r requirements.txt
if errorlevel 1 goto :err
echo [3/3] Downloading spaCy en_core_web_sm...
.venv\Scripts\python.exe -m spacy download en_core_web_sm
if errorlevel 1 goto :err
echo.
echo Setup complete! Copy .env.example to .env and fill in your API keys.
pause
exit /b 0
:err
echo Setup failed.
pause
exit /b 1
