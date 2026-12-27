param(
    [ValidateSet('preflight', 'integration', 'batch', 'query', 'stream')]
    [string]$Task = 'preflight',
    [ValidateSet(10, 15)]
    [int]$Scale = 10,
    [ValidateSet(1, 2)]
    [int]$MaxFilesPerTrigger = 1,
    [string]$DriveLetter = 'X'
)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$drive = "$DriveLetter`:"
$existing = subst | Where-Object { $_ -like "$drive*" }
if ($existing) {
    if (-not (Test-Path "$drive\scripts\lab2_preflight.py")) {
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
$report = "$drive\reports\lab2"
New-Item -ItemType Directory -Force $report | Out-Null

# PowerShell 5.1 wraps native stderr as errors under Stop, including Spark WARN logs.
$ErrorActionPreference = 'Continue'
switch ($Task) {
    'preflight' { & $python "$drive\scripts\lab2_preflight.py" *> "$report\preflight.log" }
    'integration' { & $python -m unittest discover -s "$drive\tests" -p test_lab2_integration.py -v *> "$report\integration_test.log" }
    'batch' { & $python "$drive\scripts\lab2_batch.py" --scale $Scale *> "$report\batch_$Scale.log" }
    'query' {
        & $python "$drive\scripts\lab2_query.py" *> "$report\query.log"
        if ($LASTEXITCODE -eq 0) {
            & $python "$drive\scripts\lab2_plot.py" *> "$report\plot.log"
        }
    }
    'stream' { & $python "$drive\scripts\lab2_stream.py" --max-files-per-trigger $MaxFilesPerTrigger *> "$report\stream_$MaxFilesPerTrigger.log" }
}
if ($LASTEXITCODE -ne 0) { throw "$Task failed; see reports/lab2 log" }
Write-Output "Lab 2 $Task completed; evidence: $report"
