@echo off
setlocal

set "PS1=D:\Birkdale_Build\Code\patch\TEST_ONE_FILE.ps1"
set "PDF=D:\Fusion_Hub\Birkdale\Xerox Scan_17032026152712.pdf"

if not exist "%PS1%" (
    echo ERROR: Missing file: %PS1%
    pause
    exit /b 1
)

if not exist "%PDF%" (
    echo ERROR: Missing sample PDF: %PDF%
    pause
    exit /b 1
)

powershell -NoProfile -ExecutionPolicy Bypass -File "%PS1%" -PdfPath "%PDF%"
set ERR=%ERRORLEVEL%

echo.
echo Exit Code: %ERR%
pause
exit /b %ERR%