# Register the hidden task that fetches the due non-image public products every 3 hours at :20, outside the :55-:12
# window of the hourly NRT status report (scripts/update-series.ps1, heliodata.series).
[CmdletBinding()]
param()
$ErrorActionPreference='Stop'
$repo=Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'task-runtime.ps1')
if (-not (Test-Path -LiteralPath (Join-Path $repo '.venv\Scripts\python.exe'))) { throw "Missing $repo\.venv; run 'uv sync --locked' first" }
$launcher=Get-HeliodataTaskLauncher
$identity=[Security.Principal.WindowsIdentity]::GetCurrent().Name
$name='HELIODATA Series'
$arguments='-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "'+(Join-Path $PSScriptRoot 'update-series.ps1')+'"'
$action=New-ScheduledTaskAction -Execute $launcher -Argument $arguments -WorkingDirectory $repo
$now=Get-Date
$trigger=New-ScheduledTaskTrigger -Once -At $now.Date.AddHours($now.Hour+1).AddMinutes(20) -RepetitionInterval (New-TimeSpan -Hours 3)
$settings=New-ScheduledTaskSettingsSet -Hidden -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Hours 2) -MultipleInstances IgnoreNew
$principal=New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited
Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null
Get-ScheduledTask -TaskName $name | Get-ScheduledTaskInfo | Select-Object TaskName, NextRunTime
