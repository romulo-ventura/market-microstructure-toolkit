@echo off
setlocal
set "SCRIPT=%~dp0capture_profit843_admin.ps1"

powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%SCRIPT%" -Port 843 -DurationSeconds 60

echo.
echo O iniciador terminou. Se houve erro, consulte capture_profit843_bootstrap.log.
pause

endlocal
