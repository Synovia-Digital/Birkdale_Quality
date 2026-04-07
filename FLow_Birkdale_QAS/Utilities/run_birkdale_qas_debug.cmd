@echo off
setlocal

set "PS1=D:\Applications\Fusion_Release_4\Fusion_TSS\FLow_Birkdale_QAS\Utilities\run_birkdale_qas.ps1"
set "LOG=D:\Birkdale_QAS_Debug.txt"

if not exist "%PS1%" (
    echo ERROR: Missing file: %PS1%
    pause
    exit /b 1
)

powershell -NoProfile -ExecutionPolicy Bypass -File "%PS1%"
set ERR=%ERRORLEVEL%

echo.
echo Debug log: %LOG%
echo Exit Code: %ERR%
pause
exit /b %ERR%