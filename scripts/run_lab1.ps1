param([string]$DriveLetter = 'X')

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$drive = "$DriveLetter`:"
$existing = (subst) | Where-Object { $_ -like "$drive*" }
if ($existing) {
    if (-not (Test-Path "$drive\scripts\lab1_smoke.py")) {
        throw "$drive is already mapped to another directory: $existing"
    }
} else {
    subst $drive $root
    if ($LASTEXITCODE -ne 0) { throw 'subst failed' }
}

$jdk = Get-ChildItem 'C:\Program Files\Eclipse Adoptium' -Directory -Filter 'jdk-17*' |
    Sort-Object Name -Descending | Select-Object -First 1
if (-not $jdk) { throw 'Temurin JDK 17 was not found' }
$env:JAVA_HOME = $jdk.FullName
$env:PATH = "$($jdk.FullName)\bin;$env:PATH"
$env:PYTHONIOENCODING = 'utf-8'
$env:PYTHONUTF8 = '1'
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:SPARK_HOME = "$drive\.venv\Lib\site-packages\pyspark"
$env:PYSPARK_PYTHON = "$drive\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$python = $env:PYSPARK_PYTHON
$report = "$drive\reports\lab1"

# Windows PowerShell 5.1 turns native stderr into a terminating error under Stop.
$ErrorActionPreference = 'Continue'
& $python "$drive\scripts\lab1_smoke.py" --groups 10 *> "$report\smoke_10_terminal.txt"
if ($LASTEXITCODE -ne 0) { throw '10-group smoke test failed; see log' }
Copy-Item "$drive\reports\lab1_environment.json" "$report\smoke_10.json" -Force

& $python "$drive\scripts\lab1_smoke.py" *> "$report\smoke_5_terminal.txt"
if ($LASTEXITCODE -ne 0) { throw '5-group smoke test failed; see log' }
Copy-Item "$drive\reports\lab1_environment.json" "$report\smoke_5.json" -Force

& $python "$drive\scripts\lab1_explore.py" *> "$report\exploration_terminal.txt"
if ($LASTEXITCODE -ne 0) { throw 'CSV exploration failed; see log' }
& $python "$drive\scripts\generate_lab1_report.py"
if ($LASTEXITCODE -ne 0) { throw 'Report generation failed' }
Write-Output "Lab 1 completed. Evidence: $report"
