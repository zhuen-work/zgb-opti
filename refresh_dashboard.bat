@echo off
cd /d "%~dp0"
python scripts\build_dashboard_html.py
start "" dashboard.html
