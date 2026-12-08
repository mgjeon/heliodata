# Register the hidden hourly task that saves the NRT status table on the hour, so collection delays can be read
# back later (scripts/nrt_status_report.py). Registered only when 'PHOMAP NRT status report' is disabled.
# -HtmlRepo C:\codes\phomap keeps the PHOMAP HTML page rendered after each table.
[CmdletBinding()]
param([string]$Root,[string]$HtmlRepo)
$ErrorActionPreference='Stop'
$repo=Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'collection-roots.ps1')
$Root=Resolve-CollectionRoot $Root
. (Join-Path $PSScriptRoot 'task-runtime.ps1')
Assert-PhomapTaskDisabled 'report'
$launcher=Get-HeliodataTaskLauncher
$identity=[Security.Principal.WindowsIdentity]::GetCurrent().Name
$name='HELIODATA NRT status report'
$arguments='-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "'+(Join-Path $PSScriptRoot 'save-nrt-status.ps1')+'" -Root "'+$Root+'"'
if ($HtmlRepo) { $arguments+=' -HtmlRepo "'+$HtmlRepo+'"' }
$action=New-ScheduledTaskAction -Execute $launcher -Argument $arguments -WorkingDirectory $repo
# Every hour on the hour, from the next full hour.
$now=Get-Date
$trigger=New-ScheduledTaskTrigger -Once -At $now.Date.AddHours($now.Hour+1) -RepetitionInterval (New-TimeSpan -Hours 1)
$settings=New-ScheduledTaskSettingsSet -Hidden -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 20) -MultipleInstances IgnoreNew
$principal=New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited
Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null
Get-ScheduledTask -TaskName $name | Get-ScheduledTaskInfo | Select-Object TaskName, NextRunTime
