# Save the NRT collection status table (scheduled task 'HELIODATA NRT status report', hourly).
# Read-only towards the collectors; writes only under <Root>/manifests/operations/status-reports.
# -HtmlRepo names the checkout that renders the HTML page after the table is saved (PHOMAP).
[CmdletBinding()]
param([string]$Root,[string]$HtmlRepo)
$repo=Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'collection-roots.ps1')
$Root=Resolve-CollectionRoot $Root
$folder=Join-Path $Root 'manifests/operations/status-reports'
New-Item -ItemType Directory -Path $folder -Force | Out-Null
Set-Location $repo
# Bounded stages write progress directly, even when a SQLite read stalls.
$ErrorActionPreference='Stop'
$python=Join-Path $repo '.venv/Scripts/python.exe'
$job=@((Join-Path $PSScriptRoot 'nrt_report_job.py'),'--root',$Root)
if ($HtmlRepo) { $job+=@('--html-repo',$HtmlRepo) }
& $python @job
exit $LASTEXITCODE
