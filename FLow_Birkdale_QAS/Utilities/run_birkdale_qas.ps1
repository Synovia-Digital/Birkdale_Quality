param(
    [string]$PythonExe = "D:\Environments\environment_Manager\Fusion_vEnv_Production\Scripts\python.exe",
    [string]$ConfigPath = "D:\Applications\Fusion_Release_4\Fusion_TSS\FLow_Birkdale_QAS\Utilities\birkdale_qas_config.json"
)

$ErrorActionPreference = "Stop"

function Fail-And-Exit {
    param(
        [string]$Message,
        [int]$Code = 1
    )
    Write-Host ""
    Write-Host "ERROR: $Message" -ForegroundColor Red
    exit $Code
}

Write-Host "============================================================"
Write-Host " BIRKDALE QAS RUNNER"
Write-Host "============================================================"
Write-Host "Python : $PythonExe"
Write-Host "Config : $ConfigPath"
Write-Host "Start  : $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')"
Write-Host "============================================================"
Write-Host ""

if (-not (Test-Path -LiteralPath $PythonExe)) {
    Fail-And-Exit "Python executable not found: $PythonExe"
}

if (-not (Test-Path -LiteralPath $ConfigPath)) {
    Fail-And-Exit "Config file not found: $ConfigPath"
}

$ScriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$SrcPath    = Join-Path $ScriptRoot "src"

if (-not (Test-Path -LiteralPath $SrcPath)) {
    Fail-And-Exit "Source folder not found: $SrcPath"
}

$env:PYTHONPATH = $SrcPath

$tesseractCmd = Get-Command tesseract -ErrorAction SilentlyContinue
if (-not $tesseractCmd) {
    $fallbackTesseract = "C:\Program Files\Tesseract-OCR\tesseract.exe"
    if (Test-Path -LiteralPath $fallbackTesseract) {
        $env:Path += ";C:\Program Files\Tesseract-OCR"
        $env:TESSERACT_CMD = $fallbackTesseract
    }
}
else {
    $env:TESSERACT_CMD = $tesseractCmd.Source
}

Write-Host "Checking Python environment..." -ForegroundColor Cyan
& $PythonExe -c "import sys; print(sys.executable)"
if ($LASTEXITCODE -ne 0) {
    Fail-And-Exit "Unable to start Python from: $PythonExe"
}

Write-Host ""
Write-Host "Checking OCR dependencies..." -ForegroundColor Cyan
& $PythonExe -c "import fitz, PIL, pytesseract; print('Dependencies OK')"
if ($LASTEXITCODE -ne 0) {
    Fail-And-Exit "Missing Python packages. Install into the production venv: PyMuPDF Pillow pytesseract"
}

Write-Host ""
Write-Host "Checking Tesseract..." -ForegroundColor Cyan
try {
    & tesseract --version | Select-Object -First 1
    if ($LASTEXITCODE -ne 0) {
        throw "tesseract returned non-zero exit code"
    }
}
catch {
    Fail-And-Exit "Tesseract OCR is not available on PATH for this session."
}

Write-Host ""
Write-Host "Running pipeline..." -ForegroundColor Green
Push-Location $SrcPath
try {
    & $PythonExe -m birkdale_qas.cli --config $ConfigPath
    $exitCode = $LASTEXITCODE
}
finally {
    Pop-Location
}

Write-Host ""
if ($exitCode -ne 0) {
    Fail-And-Exit "Pipeline failed with exit code $exitCode" $exitCode
}

Write-Host "============================================================"
Write-Host " BIRKDALE QAS COMPLETED OK"
Write-Host " End    : $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')"
Write-Host "============================================================" -ForegroundColor Green