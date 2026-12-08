# Fetch the non-image public products that are due (heliodata.series update; scheduled task 'HELIODATA Series').
# Writes only under D:/raw/series and D:/raw/superseded/series, and appends to the log beside the archive manifests.
$repo=Split-Path $PSScriptRoot -Parent
Set-Location $repo
$log='D:/raw/manifests/operations/series/update.log'
New-Item -ItemType Directory -Path (Split-Path $log) -Force | Out-Null
$env:PYTHONIOENCODING='utf-8'
& (Join-Path $repo '.venv/Scripts/python.exe') -m heliodata.series update *>> $log
exit $LASTEXITCODE
