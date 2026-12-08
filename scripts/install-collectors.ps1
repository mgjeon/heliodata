# Register one hidden scheduled supervisor per NRT collector plus the raw catalogue sync.
# Repeated triggers recover a terminated supervisor; a running supervisor keeps its mutex, so re-registration
# never duplicates workers. A service is registered only when the PHOMAP task that ran it before is disabled
# (Assert-PhomapTaskDisabled): take services over one by one with -Only (PHOMAP docs/OPERATIONS.md, cutover).
#   & scripts\install-collectors.ps1 -Only phi
[CmdletBinding()]
param([string]$Root,[string[]]$Only=@())
$ErrorActionPreference='Stop'
$repo=Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'collection-roots.ps1')
$Root=Resolve-CollectionRoot $Root
. (Join-Path $PSScriptRoot 'task-runtime.ps1')
if (-not (Test-Path -LiteralPath (Join-Path $repo '.venv\Scripts\python.exe'))) { throw "Missing $repo\.venv; run 'uv sync --locked' first" }
$launcher=Get-HeliodataTaskLauncher
$identity=[Security.Principal.WindowsIdentity]::GetCurrent().Name
$services=[ordered]@{'phi'='HELIODATA NRT 1 PHI-FDT';'eui'='HELIODATA NRT 2 EUI-FSI';'euvi'='HELIODATA NRT 3 STEREO-A EUVI';
                     'hmi'='HELIODATA NRT 4 SDO HMI';'aia'='HELIODATA NRT 5 SDO AIA';'hmimap'='HELIODATA NRT 6 HMI maps';
                     'gong'='HELIODATA NRT 7 GONG maps';'adapt'='HELIODATA NRT 8 ADAPT maps';'raw-catalog'='HELIODATA Raw Catalog'}
$unknown=@($Only | Where-Object { -not $services.Contains($_) })
if ($unknown) { throw "Unknown service: $($unknown -join ', ')" }
$chosen=@($services.Keys | Where-Object { -not $Only -or $Only -contains $_ })
# Check every chosen service before registering any.
foreach ($service in $chosen) { Assert-PhomapTaskDisabled $service }
foreach ($service in $chosen) {
    $name=$services[$service]
    $arguments='-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "'+(Join-Path $PSScriptRoot 'keep-nrt-running.ps1')+'" -Service '+$service+' -Root "'+$Root+'"'
    $action=New-ScheduledTaskAction -Execute $launcher -Argument $arguments -WorkingDirectory $repo
    $triggers=@((New-ScheduledTaskTrigger -AtLogOn -User $identity), (New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 1)))
    $settings=New-ScheduledTaskSettingsSet -Hidden -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1)
    $principal=New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited
    Register-ScheduledTask -TaskName $name -Action $action -Trigger $triggers -Settings $settings -Principal $principal -Force | Out-Null
    Start-ScheduledTask -TaskName $name
    Write-Output "registered and started '$name'"
}
