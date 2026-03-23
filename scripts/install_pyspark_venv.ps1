$ErrorActionPreference = 'Stop'

# Run from repository root or anywhere; this resolves paths relative to this script.
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$projectDir = Split-Path -Parent $scriptDir
$repoRoot = Split-Path -Parent $projectDir
$venvPython = Join-Path $repoRoot ".venv\Scripts\python.exe"

if (-not (Test-Path $venvPython)) {
    Write-Error "Virtual environment python not found at: $venvPython"
}

Write-Host "Using venv python: $venvPython"
& $venvPython -m pip install --upgrade pip
& $venvPython -m pip install pyspark

Write-Host ""
Write-Host "Installed packages:"
& $venvPython -m pip show pyspark
