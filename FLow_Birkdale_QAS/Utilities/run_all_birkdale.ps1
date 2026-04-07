$ErrorActionPreference = "Stop"

# === CONFIG ===
$PythonExe  = "D:\Environments\environment_Manager\Fusion_vEnv_Production\Scripts\python.exe"
$ConfigPath = "D:\Applications\Fusion_Release_4\Fusion_TSS\FLow_Birkdale_QAS\Utilities\birkdale_qas_config.json"
$SrcPath    = "D:\Applications\Fusion_Release_4\Fusion_TSS\FLow_Birkdale_QAS\Utilities\src"
$DebugLog   = "D:\Birkdale_QAS_Debug.txt"
$TraceFile  = "D:\Birkdale_QAS_Python_Trace.txt"

function Log {
    param([string]$Message, [string]$Level = "INFO")
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    $line = "[$ts][$Level] $Message"
    Write-Host $line
    Add-Content -LiteralPath $DebugLog -Value $line
}

function Die {
    param([string]$Message, [int]$Code = 1)
    Log $Message "ERROR"
    exit $Code
}

# Reset logs
[System.IO.File]::WriteAllText($DebugLog, "", [System.Text.UTF8Encoding]::new($false))
[System.IO.File]::WriteAllText($TraceFile, "", [System.Text.UTF8Encoding]::new($false))

Log "============================================================"
Log "BIRKDALE FULL RUN START"
Log "============================================================"
Log "Python = $PythonExe"
Log "Config = $ConfigPath"
Log "Src    = $SrcPath"
Log "Trace  = $TraceFile"

if (!(Test-Path -LiteralPath $PythonExe))  { Die "Python not found: $PythonExe" }
if (!(Test-Path -LiteralPath $ConfigPath)) { Die "Config not found: $ConfigPath" }
if (!(Test-Path -LiteralPath $SrcPath))    { Die "Src path not found: $SrcPath" }

$env:PYTHONPATH = $SrcPath
Log "PYTHONPATH set to $env:PYTHONPATH"

Log "Checking Python..."
& $PythonExe -c "import sys; print(sys.executable)" *>> $DebugLog
if ($LASTEXITCODE -ne 0) { Die "Python failed to start" }

Log "Ensuring dependencies installed..."
& $PythonExe -m pip install --quiet --upgrade pip *>> $DebugLog
if ($LASTEXITCODE -ne 0) { Die "pip upgrade failed" }

& $PythonExe -m pip install --quiet PyMuPDF Pillow pytesseract *>> $DebugLog
if ($LASTEXITCODE -ne 0) { Die "Dependency install failed" }

Log "Checking OCR imports..."
& $PythonExe -c "import fitz, PIL, pytesseract; print('OK')" *>> $DebugLog
if ($LASTEXITCODE -ne 0) { Die "Missing Python OCR dependencies" }

Log "Checking Tesseract..."
tesseract --version *>> $DebugLog
if ($LASTEXITCODE -ne 0) { Die "Tesseract not available on PATH" }

$tessCmd = Get-Command tesseract -ErrorAction SilentlyContinue
if ($tessCmd) {
    $env:TESSERACT_CMD = $tessCmd.Source
    Log "Tesseract path set: $($tessCmd.Source)"
}

Log "Running pipeline..."

Push-Location $SrcPath
try {
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $PythonExe
    $psi.Arguments = "-m birkdale_qas.cli --config `"$ConfigPath`""
    $psi.WorkingDirectory = $SrcPath
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError  = $true
    $psi.CreateNoWindow = $true

    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi

    [void]$proc.Start()

    $stdout = $proc.StandardOutput.ReadToEnd()
    $stderr = $proc.StandardError.ReadToEnd()

    $proc.WaitForExit()
    $exit = $proc.ExitCode

    if ($stdout) {
        $stdout | Tee-Object -FilePath $DebugLog -Append
    }

    if ($stderr) {
        $stderr | Tee-Object -FilePath $DebugLog -Append | Tee-Object -FilePath $TraceFile -Append
    }

    Log "Pipeline exit code: $exit"

    if ($exit -ne 0) {
        Log "Python traceback written to $TraceFile" "ERROR"
        Die "Pipeline failed. Read: $TraceFile" $exit
    }
}
finally {
    Pop-Location
}

Log "PIPELINE COMPLETED SUCCESSFULLY"
Log "============================================================"