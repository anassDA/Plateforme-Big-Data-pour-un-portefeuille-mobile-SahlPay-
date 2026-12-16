@echo off
chcp 65001 > nul
echo ==============================================================
echo   Lancement du script d'historique Git SahlPay (Binôme)
echo ==============================================================

powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0setup_git_history.ps1"

pause
