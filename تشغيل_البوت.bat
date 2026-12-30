@echo off
chcp 65001 >nul
cd /d "%~dp0"
python proxy_bot.py
pause
