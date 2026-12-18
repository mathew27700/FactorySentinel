@echo off
rem Double-click to open the FactorySentinel Console in its own window.
rem Start the stack first (in Ubuntu/WSL: make up && make console), or let this try it.
title FactorySentinel
wsl --cd "%~dp0" -- bash -lc "docker compose up -d console >/dev/null 2>&1" 2>nul
start "" msedge --app=http://localhost:8090 --window-size=1600,960
