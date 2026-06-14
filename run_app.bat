@ECHO OFF  
set STREAMLIT_EMAIL=  
cd /d "C:\Users\hanfeng\Documents\Codex\2026-06-14\oficcejo-aiagents-stock-https-github-com\work\aiagents-stock-main"  
start /B python -m streamlit run app.py --server.port 8503 --server.address 127.0.0.1 --server.headless true  
