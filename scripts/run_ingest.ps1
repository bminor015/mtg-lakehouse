# Backup capture: run ingest.py from the project root and append its output to logs\ingest.log.
# The exit code is passed through so Task Scheduler can see a failure and retry.
Set-Location (Split-Path $PSScriptRoot -Parent)
New-Item -ItemType Directory -Force -Path logs | Out-Null
$env:PYTHONIOENCODING = "utf-8"
Add-Content -Path logs\ingest.log -Value "=== start $(Get-Date -Format o) ==="
cmd /c "python ingest.py >> logs\ingest.log 2>&1"
$code = $LASTEXITCODE
Add-Content -Path logs\ingest.log -Value "=== end $(Get-Date -Format o) exit=$code ==="
exit $code