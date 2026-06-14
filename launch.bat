@echo off
set STREAMLIT_EMAIL=
cd /d "%~dp0"
start /B "" "%~dp0venv\Scripts\python.exe" -m streamlit run app.py --server.port 8503 --server.address 127.0.0.1 --server.headless true >nul 2>&1
