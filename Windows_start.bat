@echo off
cd /d "%~dp0"

:: Check if the virtual environment exists; if not, set it up automatically
if not exist "venv\Scripts\python.exe" (
    echo [1/2] Creating virtual environment...
    python -m venv venv
    if errorlevel 1 (
        echo.
        echo ERROR: Python was not found. Make sure Python 3.10+ is installed and "Add Python to PATH" was checked.
        pause
        exit /b 1
    )

    echo [2/2] Installing FastAPI and Uvicorn...
    "venv\Scripts\pip.exe" install fastapi "uvicorn[standard]"
    if errorlevel 1 (
        echo.
        echo ERROR: Failed to install dependencies. Check your internet connection.
        pause
        exit /b 1
    )
)

echo Starting KLine Server...
"venv\Scripts\python.exe" kline_server.py
pause
