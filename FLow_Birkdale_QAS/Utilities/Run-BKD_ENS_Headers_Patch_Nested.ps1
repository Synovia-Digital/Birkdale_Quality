# ==============================================================================
#  Synovia Digital Ltd  |  Synovia Flow (Fusion Release 4)
#  Script  : Run-BKD_ENS_Headers_Patch_Nested.ps1
#  Purpose : Execute BKD_ENS_Headers_Patch_Nested.py using the Fusion
#            Production virtual environment.
# ==============================================================================

$PythonExe = "D:\Environments\environment_Manager\Fusion_vEnv_Production\Scripts\python.exe"
$Script     = "D:\Applications\Fusion_Release_4\Fusion_TSS\FLow_Birkdale_QAS\Utilities\BKD_ENS_Headers_Patch_Nested.py"
$LogDir     = "D:\Applications\Fusion_Release_4\Fusion_TSS\FLow_Birkdale_QAS\Utilities\Logs"
$Timestamp  = Get-Date -Format "yyyyMMdd_HHmmss"
$LogFile    = "$LogDir\ENS_Patch_$Timestamp.log"

# ── Pre-flight checks ──────────────────────────────────────────────────────────
if (-not (Test-Path $PythonExe)) {
    Write-Host "ERROR: Python executable not found:" -ForegroundColor Red
    Write-Host "  $PythonExe" -ForegroundColor Red
    exit 1
}

if (-not (Test-Path $Script)) {
    Write-Host "ERROR: Script not found:" -ForegroundColor Red
    Write-Host "  $Script" -ForegroundColor Red
    exit 1
}

# Create log directory if it doesn't exist
if (-not (Test-Path $LogDir)) {
    New-Item -ItemType Directory -Path $LogDir -Force | Out-Null
    Write-Host "Created log directory: $LogDir" -ForegroundColor DarkGray
}

# ── Banner ─────────────────────────────────────────────────────────────────────
Write-Host ""
Write-Host "================================================================" -ForegroundColor Cyan
Write-Host "  Synovia Flow  |  BKD ENS Headers -- Nested Field Patch" -ForegroundColor Cyan
Write-Host "  $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" -ForegroundColor Cyan
Write-Host "================================================================" -ForegroundColor Cyan
Write-Host "  Python : $PythonExe" -ForegroundColor DarkGray
Write-Host "  Script : $Script" -ForegroundColor DarkGray
Write-Host "  Log    : $LogFile" -ForegroundColor DarkGray
Write-Host "================================================================" -ForegroundColor Cyan
Write-Host ""

# ── Execute ────────────────────────────────────────────────────────────────────
$StartTime = Get-Date

# Tee-Object mirrors output to both the console and the log file
& $PythonExe $Script 2>&1 | Tee-Object -FilePath $LogFile

$ExitCode = $LASTEXITCODE
$Elapsed  = [math]::Round(((Get-Date) - $StartTime).TotalSeconds, 1)

# ── Result ─────────────────────────────────────────────────────────────────────
Write-Host ""
Write-Host "================================================================" -ForegroundColor Cyan
if ($ExitCode -eq 0) {
    Write-Host "  COMPLETED OK  --  ${Elapsed}s" -ForegroundColor Green
} else {
    Write-Host "  FAILED  (exit code: $ExitCode)  --  ${Elapsed}s" -ForegroundColor Red
    Write-Host "  Review log: $LogFile" -ForegroundColor Yellow
    Write-Host "================================================================" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "  Press any key to continue..." -ForegroundColor Yellow
    $null = $Host.UI.RawUI.ReadKey("NoEcho,IncludeKeyDown")
}
Write-Host "================================================================" -ForegroundColor Cyan
Write-Host ""

exit $ExitCode