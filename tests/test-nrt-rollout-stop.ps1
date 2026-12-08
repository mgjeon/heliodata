# Process selection of scripts/stop-nrt-rollout.ps1 on recorded command lines (this checkout, operational root
# D:/raw/manifests/phomap/nrt; nothing on D: is read), its review list, its PID parsing, and its two-step stop on
# one harmless sleeping process this check starts itself; no other process is stopped.
$ErrorActionPreference = 'Stop'
# Dot sourcing also sets the script's parameters here ($Repo among them), so $repo is set after it.
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'scripts\stop-nrt-rollout.ps1')
$repo = Split-Path $PSScriptRoot -Parent
# scripts/collection-roots.ps1 without its existence checks, so nothing on D: is read: the default is the operational
# root and the legacy spelling maps to it.
function Resolve-CollectionRoot([string]$Path) {
    if (-not $Path) { return 'D:/raw/manifests/phomap/nrt' }
    return ($Path -replace '\\', '/') -replace '^D:/phomap/', 'D:/raw/manifests/phomap/'
}
# Relative paths on a recorded command line must not resolve against this check's directory, the checkout.
Set-Location $repo

function Assert([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Join-Ids([object[]]$Records) { return (@($Records | ForEach-Object ProcessId | Sort-Object) -join ',') }

# A Win32_Process record; its ExecutablePath is the first command-line token unless $Image is given.
# $Created may be $null (a creation time Win32_Process did not report).
function Process-Record([int]$Number, [int]$Parent, $Created, [string]$Command, [string]$Image) {
    if (-not $PSBoundParameters.ContainsKey('Image')) {
        $first = @(Get-RolloutTokens $Command) | Select-Object -First 1
        $Image = if (Test-RolloutAbsolute $first) { $first } else { $null }
    }
    [pscustomobject]@{
        ProcessId = $Number; ParentProcessId = $Parent; CreationDate = $Created; CommandLine = $Command; ExecutablePath = $Image
    }
}

$t = [DateTime]::UtcNow.AddHours(-1)
$u = $t.AddMilliseconds(500)  # a supervisor, started by its launcher just after it
$flags = '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File'
$shellPath = 'C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe'
$shell = "`"$shellPath`" $flags"
$keep = '"' + (Join-Path $repo 'scripts\keep-nrt-running.ps1') + '"'
$python = '"' + (Join-Path $repo '.venv\Scripts\python.exe') + '"'
$runtime = '"C:\Users\someone\AppData\Roaming\uv\python\cpython-3.12-windows-x86_64-none\python.exe"'
$other = 'C:\codes\phomap-other'
$otherKeep = '"' + (Join-Path $other 'scripts\keep-nrt-running.ps1') + '"'
$otherPython = '"' + (Join-Path $other '.venv\Scripts\python.exe') + '"'
$launcherPath = Join-Path $repo '.services-runtime\task-launcher-0123abcd.exe'
$otherLauncherPath = Join-Path $other '.services-runtime\task-launcher-0123abcd.exe'
$launcher = "`"$launcherPath`""
$otherLauncher = "`"$otherLauncherPath`""
$save = '"' + (Join-Path $repo 'scripts\save-nrt-status.ps1') + '"'
$state = '"D:/raw/manifests/phomap/nrt"'

# Registered tasks as install-nrt-watchdogs.ps1 and install-nrt-status-report.ps1 write them (the task launcher of
# the checkout as Execute), a GONG task from before -Root was passed, an ADAPT task with the legacy root spelling,
# the raw catalogue, a trial task on another root, an EUI task whose Execute is not an absolute path and another
# checkout's task.
function Task-Record([string]$Name, [string]$Arguments, [string]$Execute = $launcherPath) {
    [pscustomobject]@{ TaskName = $Name; Actions = @([pscustomobject]@{ Execute = $Execute; Arguments = $Arguments }) }
}
$arguments = [ordered]@{
    phi = "$flags $keep -Service phi -Root $state"; aia = "$flags $keep -Service aia -Root $state"
    hmi = "$flags $keep -Service hmi -Root $state"; gong = "$flags $keep -Service gong"
    adapt = "$flags $keep -Service adapt -Root D:/phomap/nrt"; site = "$flags $keep -Service site -Root $state"
    report = "$flags $save -Root $state"; eui = "$flags $keep -Service eui -Root $state"
    rawCatalog = "$flags $keep -Service raw-catalog -Root $state"; otherPhi = "$flags $otherKeep -Service phi"
}
$tasks = @(
    (Task-Record 'PHOMAP NRT 1 PHI-FDT' $arguments.phi),
    (Task-Record 'PHOMAP NRT 2 EUI-FSI' $arguments.eui 'powershell.exe'),
    (Task-Record 'PHOMAP NRT 4 SDO HMI' $arguments.hmi),
    (Task-Record 'PHOMAP NRT 5 SDO AIA' $arguments.aia),
    (Task-Record 'PHOMAP NRT 7 GONG maps' $arguments.gong),
    (Task-Record 'PHOMAP NRT 8 ADAPT maps' $arguments.adapt),
    (Task-Record 'PHOMAP Site' $arguments.site),
    (Task-Record 'PHOMAP NRT status report' $arguments.report),
    (Task-Record 'PHOMAP Raw Catalog' $arguments.rawCatalog),
    (Task-Record 'PHOMAP trial PHI' "$flags $keep -Service phi -Root C:/temp/nrt-trial"),
    (Task-Record 'PHOMAP relative' "$flags scripts\keep-nrt-running.ps1 -Service eui -Root $state"),
    (Task-Record 'Other PHI' $arguments.otherPhi $otherLauncherPath),
    [pscustomobject]@{ TaskName = 'Unrelated'; Actions = @([pscustomobject]@{ Execute = 'notepad.exe'; Arguments = $null }) }
)
$target = New-RolloutTarget $repo 'D:/raw/manifests/phomap/nrt' $tasks
$kinds = ($target.Actions.Kind | Sort-Object) -join ','
Assert ($kinds -eq 'adapt,aia,gong,hmi,phi,report,site') "Operational actions $kinds"
$skipped = (@($target.Skipped.TaskName) | Sort-Object) -join ','
Assert ($skipped -eq 'PHOMAP NRT 2 EUI-FSI,PHOMAP trial PHI') "Skipped tasks $skipped"
Assert (@($target.Skipped | Where-Object TaskName -eq 'PHOMAP NRT 2 EUI-FSI').Reason -match 'not an absolute path') 'Relative Execute reason'

$processes = @(
    # The parent of the launchers and of the processes started by hand (the Task Scheduler service, a desktop shell).
    (Process-Record 1 0 $t.AddHours(-2) 'C:\Windows\system32\svchost.exe -k netsvcs -p -s Schedule'),
    # The PHI task's launcher (Execute and arguments exactly), the supervisor it starts (each argument quoted
    # again), its venv launcher and the runtime interpreter that holds the queue.
    (Process-Record 9 1 $t "$launcher $($arguments.phi)"),
    (Process-Record 10 9 $u "$shell $keep -Service phi -Root `"D:/raw/manifests/phomap/nrt`""),
    (Process-Record 11 10 $t.AddSeconds(1) "$python -m phomap.nrt_products phi --root `"D:/raw/manifests/phomap/nrt`" --watch --interval 300"),
    (Process-Record 12 11 $t.AddSeconds(2) "$runtime -m phomap.nrt_products phi --root `"D:/raw/manifests/phomap/nrt`" --watch"),
    # Children whose creation time cannot confirm them: the same time as the parent (13) or none (14), and a
    # child of 13; and a launcher without a creation time (160) with its supervisor.
    (Process-Record 13 11 $t.AddSeconds(1) "$runtime -m phomap.nrt_products phi --root `"D:/raw/manifests/phomap/nrt`" --watch"),
    (Process-Record 14 12 $null 'C:\Windows\System32\conhost.exe 0xffffffff -ForceV1'),
    (Process-Record 15 13 $t.AddSeconds(3) 'C:\Windows\System32\conhost.exe 0xffffffff -ForceV1'),
    (Process-Record 160 1 $null "$launcher $($arguments.gong)"),
    (Process-Record 161 160 $u "$shell $keep -Service gong"),
    # AIA with a quoted -Service, and a worker whose supervisor is gone (its parent PID now a younger process).
    (Process-Record 19 1 $t "$launcher $($arguments.aia)"),
    (Process-Record 20 19 $u "`"$shellPath`" `"-NoProfile`" `"-File`" $keep `"-Service`" `"aia`" `"-Root`" `"D:/raw/manifests/phomap/nrt`""),
    (Process-Record 21 70 $t "$python -m phomap.nrt_products aia --root `"D:/raw/manifests/phomap/nrt`" --watch"),
    (Process-Record 22 21 $t.AddSeconds(1) "$runtime -m phomap.nrt_products aia --watch"),
    (Process-Record 70 1 $t.AddMinutes(5) 'unrelated'),
    # The site and its worker (relative script path, working directory the checkout).
    (Process-Record 29 1 $t "$launcher $($arguments.site)"),
    (Process-Record 30 29 $u "$shell $keep -Service site -Root `"D:/raw/manifests/phomap/nrt`""),
    (Process-Record 31 30 $t.AddSeconds(1) "$python scripts/serve-orbits.py --port 8791 --nrt-root `"D:/raw/manifests/phomap/nrt`""),
    # The hourly report and its stages.
    (Process-Record 39 1 $t "$launcher $($arguments.report)"),
    (Process-Record 40 39 $u ($shell + ' "' + (Join-Path $repo 'scripts\save-nrt-status.ps1') + '" -Root "D:/raw/manifests/phomap/nrt"')),
    (Process-Record 41 40 $t.AddSeconds(1) ($python + ' "' + (Join-Path $repo 'scripts\nrt_report_job.py') + '" --root D:/raw/manifests/phomap/nrt')),
    (Process-Record 42 41 $t.AddSeconds(2) "$runtime scripts/nrt_status_report.py --save"),
    # PHOMAP Raw Catalog, its task launcher, worker and child: neither selected nor listed for review.
    (Process-Record 49 1 $t "$launcher $($arguments.rawCatalog)"),
    (Process-Record 50 49 $t "$shell $keep -Service raw-catalog -Root `"D:/raw/manifests/phomap/nrt`""),
    (Process-Record 51 50 $t.AddSeconds(1) "$python -m phomap.raw_catalog watch --interval 300"),
    (Process-Record 52 51 $t.AddSeconds(2) "$runtime -m phomap.raw_catalog watch --interval 300"),
    # Another checkout's task launcher, its supervisor and a CLI run of the same module (parent gone), a site on
    # another port without a root and a module with a similar name.
    (Process-Record 59 1 $t "$otherLauncher $($arguments.otherPhi)"),
    (Process-Record 60 59 $u "$shell $otherKeep -Service phi"),
    (Process-Record 61 1 $t "$otherPython -m phomap.nrt_products phi --root D:/raw/manifests/phomap/nrt"),
    (Process-Record 62 61 $t.AddSeconds(1) "$runtime -m phomap.nrt_products phi --root D:/raw/manifests/phomap/nrt"),
    (Process-Record 63 1 $t "$python scripts/serve-orbits.py --port 8792"),
    (Process-Record 64 1 $t "$python -m phomap.nrt_products_extra phi"),
    # A child whose parent PID matches a selected process but which is older than it (a recycled PID).
    (Process-Record 80 10 $t.AddMinutes(-5) 'older than its recorded parent'),
    # This check's own process, as if it had matched.
    (Process-Record 90 1 $t "$launcher $($arguments.hmi)"),
    # GONG (no -Root, the default) and ADAPT (the legacy spelling of the root).
    (Process-Record 99 1 $t "$launcher $($arguments.gong)"),
    (Process-Record 100 99 $u "$shell $keep -Service gong"),
    (Process-Record 98 1 $t "$launcher $($arguments.adapt)"),
    (Process-Record 101 98 $u "$shell $keep -Service adapt -Root D:/phomap/nrt"),
    # Runs of this checkout on another root: neither selected nor listed. One without a root argument (the default).
    (Process-Record 110 1 $t "$python -m phomap.nrt_products aia --root C:/temp/nrt-trial --once"),
    (Process-Record 111 110 $t.AddSeconds(1) "$runtime -m phomap.nrt_products aia --root C:/temp/nrt-trial --once"),
    (Process-Record 112 1 $t "$python -m phomap.nrt_products aia --root `"C:\temp\nrt-trial`""),
    (Process-Record 113 1 $t "$python -m phomap.nrt_products hmi --once"),
    (Process-Record 114 1 $t "$shell $keep -Service phi -Root C:/temp/nrt-trial"),
    (Process-Record 115 1 $t "$python scripts/serve-orbits.py --port 8791 --nrt-root C:/temp/nrt-trial"),
    (Process-Record 116 1 $t "$python scripts/serve-orbits.py --port 8791"),
    (Process-Record 117 1 $t ($shell + ' "' + (Join-Path $repo 'scripts\save-nrt-status.ps1') + '" -Root C:/temp/nrt-trial')),
    (Process-Record 118 1 $t ($python + ' "' + (Join-Path $repo 'scripts\nrt_report_job.py') + '" --root C:/temp/nrt-trial')),
    (Process-Record 119 1 $t "$runtime scripts/nrt_status_report.py --save --root C:/temp/nrt-trial"),
    # Supervisors started by hand on the operational root (a relative -File, another checkout's worker, a relative
    # interpreter) and one with this checkout's absolute paths but no task's arguments, with its live worker.
    (Process-Record 120 1 $t "powershell -NoProfile -ExecutionPolicy Bypass -File scripts\keep-nrt-running.ps1 -Service phi -Root $state" $shellPath),
    (Process-Record 121 120 $t.AddSeconds(1) "$otherPython -m phomap.nrt_products phi --root $state --watch --interval 300"),
    (Process-Record 122 1 $t ".venv\Scripts\python.exe -m phomap.nrt_products phi --root $state --watch --interval 300"),
    (Process-Record 123 1 $t "$flags scripts\keep-nrt-running.ps1 -Service phi -Root $state"),
    (Process-Record 124 1 $t "$shell $keep -Service site -Root C:/temp/nrt-trial"),
    (Process-Record 125 1 $t "$shell $keep -Service hmimap -Root $state"),
    (Process-Record 126 125 $t.AddSeconds(1) "$python -m phomap.nrt_products hmimap --root $state --watch --interval 300"),
    # Codex reproduction 1: an orphaned one-off AIA run of this checkout on the operational root (--start, no --watch)
    # and its runtime interpreter.
    (Process-Record 135 7777 $t "$python -m phomap.nrt_products aia --root $state --start 2026-11-29T00:00:00"),
    (Process-Record 136 135 $t.AddSeconds(1) "$runtime -m phomap.nrt_products aia --root $state --start 2026-11-29T00:00:00"),
    # Codex reproduction 2: the PHI task's exact arguments from another executable, the launcher's path on the
    # command line of another executable, PowerShell started by hand with them, and the launcher with one more
    # argument; a supervisor that a task with a relative Execute (EUI) would start.
    (Process-Record 130 1 $t "`"C:\Tools\other.exe`" $($arguments.phi)"),
    (Process-Record 131 1 $t "$launcher $($arguments.phi)" 'C:\Tools\other.exe'),
    (Process-Record 132 1 $t "$shell $keep -Service phi -Root $state"),
    (Process-Record 133 1 $t "$launcher $($arguments.phi) -Verbose"),
    (Process-Record 140 1 $t "powershell.exe $($arguments.eui)" $shellPath)
)

# Selected: the launchers with their task's Execute and arguments exactly, and their real descendants.
$selection = @(Get-RolloutSelection $processes $target 90)
$ids = Join-Ids $selection
Assert ($ids -eq '9,10,11,12,19,20,29,30,31,39,40,41,42,98,99,100,101') "Rollout selected $ids"
$launchers = Join-Ids @($selection | Select-Object -Last 6)
Assert ($launchers -eq '9,19,29,39,98,99') "The task launchers must be stopped first, not $launchers"
# Stopped from the end of the list: every selected parent is stopped before its children (a supervisor cannot
# restart a worker).
for ($index = 0; $index -lt $selection.Count; $index++) {
    $parent = [array]::FindIndex([object[]]$selection, [Predicate[object]]{ param($p) $p.ProcessId -eq $selection[$index].ParentProcessId })
    Assert ($parent -lt 0 -or $parent -gt $index) "PID $($selection[$index].ProcessId) would be stopped before its parent"
}

# Listed for review only: the orphaned workers (21 and the one-off AIA 135), the executables with a task's
# arguments that are not its Execute (130-133, 140), supervisors by hand and runs without a root (113, 116, 120-126),
# another checkout's processes on the operational root (59-62) and a site without --nrt-root (63), with children.
$review = @(Get-RolloutReview $processes $target $selection 90)
$reviewIds = Join-Ids $review
$expected = '13,14,15,21,22,59,60,61,62,63,113,116,120,121,122,123,125,126,130,131,132,133,135,136,140,160,161'
Assert ($reviewIds -eq $expected) "Review listed $reviewIds"
Assert (-not @($review | Where-Object { $_.ProcessId -in @($selection.ProcessId) }).Count) 'A selected process was also listed for review'
foreach ($number in 21, 135) {
    $entry = @($review | Where-Object ProcessId -eq $number)[0]
    Assert ($entry.Reason -match 'is gone') "PID $number must be listed as orphaned, not '$($entry.Reason)'"
}
Assert ((@($review | Where-Object ProcessId -eq 136)[0]).Reason -match 'child of review PID 135') 'PID 136 must be the child of 135'
Assert ((@($review | Where-Object ProcessId -eq 130)[0]).Reason -match 'not a launcher') 'PID 130 must name its unconfirmed parent'
foreach ($number in 13, 14) {
    $entry = @($review | Where-Object ProcessId -eq $number)[0]
    Assert ($entry.Reason -match 'same as or missing') "PID $number must be listed for its creation time, not '$($entry.Reason)'"
}
Assert ((@($review | Where-Object ProcessId -eq 15)[0]).Reason -match 'child of review PID 13') 'PID 15 must be the child of 13'
Assert ((@($review | Where-Object ProcessId -eq 160)[0]).Reason -match 'without a creation time') 'PID 160 must be a launcher without a time'
# A supervisor started at its launcher's time is not selected, nor are its workers: all are listed for review.
$sameTime = @(
    (Process-Record 1 0 $t.AddHours(-2) 'C:\Windows\system32\svchost.exe -k netsvcs -p -s Schedule'),
    (Process-Record 200 1 $t "$launcher $($arguments.aia)"),
    (Process-Record 201 200 $t "$shell $keep -Service aia -Root $state"),
    (Process-Record 202 201 $t.AddSeconds(1) "$python -m phomap.nrt_products aia --root $state --watch --interval 300")
)
$sameSelection = @(Get-RolloutSelection $sameTime $target 90)
Assert ((Join-Ids $sameSelection) -eq '200') "A same-time child was selected: $(Join-Ids $sameSelection)"
Assert ((Join-Ids @(Get-RolloutReview $sameTime $target $sameSelection 90)) -eq '201,202') 'Same-time review'

# The two Codex reproductions alone: nothing is selected, both are listed for review.
foreach ($case in @(@(135, 136), @(130, 131, 132, 133))) {
    $alone = @($processes | Where-Object { $_.ProcessId -in $case })
    Assert (@(Get-RolloutSelection $alone $target 90).Count -eq 0) "Selected from $($case -join ',')"
    Assert ((Join-Ids @(Get-RolloutReview $alone $target @() 90)) -eq (($case | Sort-Object) -join ',')) "Review of $($case -join ',')"
}
$unselected = @($processes | Where-Object { $_.ProcessId -notin @($selection.ProcessId) })
$alone = @(Get-RolloutSelection $unselected $target 90)
Assert ($alone.Count -eq 0) "Unrelated processes were selected: $(Join-Ids $alone)"
# The selected trees without their launchers (the launcher killed, the task disabled): nothing is selected and the
# supervisors and workers are listed for review.
$headless = @($processes | Where-Object { $_.ProcessId -in 10, 11, 12, 20, 30, 31, 40, 41, 42, 100, 101 })
Assert (@(Get-RolloutSelection $headless $target 90).Count -eq 0) 'Processes without their launcher were selected'
Assert ((Join-Ids @(Get-RolloutReview $headless $target @() 90)) -eq '10,11,12,20,30,31,40,41,42,100,101') 'Headless review'

# Without a registered task, or for another operational root, nothing is selected; another checkout's task selects
# its own launcher and supervisor, not its worker whose parent is gone (61).
Assert (@(Get-RolloutSelection $processes (New-RolloutTarget $repo 'D:/raw/manifests/phomap/nrt') 90).Count -eq 0) 'Processes were selected without a task'
$otherRoot = New-RolloutTarget $repo 'C:/temp/nrt-elsewhere' $tasks
Assert (@(Get-RolloutSelection $processes $otherRoot 90).Count -eq 0) 'Processes of another root were selected'
$otherRepo = New-RolloutTarget $other 'D:/raw/manifests/phomap/nrt' $tasks
$otherIds = Join-Ids @(Get-RolloutSelection $processes $otherRepo 90)
Assert ($otherIds -eq '59,60') "Another checkout selects only its own task's processes, not $otherIds"

# -ProcessId: an array in the same session and one comma-separated string through powershell -File give the same
# PIDs; anything else is refused before a process is selected.
Assert ((@(ConvertTo-RolloutIds @('101', '202')) -join ',') -eq '101,202') 'An array of PIDs was misread'
Assert ((@(ConvertTo-RolloutIds @('101,202')) -join ',') -eq '101,202') 'A comma-separated PID string was misread'
Assert ((@(ConvertTo-RolloutIds @('101, 202', '303')) -join ',') -eq '101,202,303') 'Mixed PID arguments were misread'
foreach ($bad in '101202x', '-5', '1.5') {
    $refused = $false
    try { $null = ConvertTo-RolloutIds @($bad) } catch { $refused = $_.Exception.Message -match 'Not a PID' }
    Assert $refused "'$bad' must be refused as a PID"
}

# A stop whose selection differs from the listed PIDs stops nothing, and so does one that names a review PID.
foreach ($listed in @(@(10, 11), @(@($selection.ProcessId) + 135))) {
    $refused = $false
    try { Stop-RolloutProcesses $selection $listed } catch { $refused = $_.Exception.Message -match 'nothing was stopped' }
    Assert $refused "Listed $($listed -join ',') must stop nothing"
}

# The stop step ends a listed process (identity checked by its creation time) and leaves a record whose creation
# time differs from the live process with that PID.
$sleeper = Start-Process -FilePath 'powershell.exe' -ArgumentList '-NoProfile', '-Command', 'Start-Sleep -Seconds 120' -WindowStyle Hidden -PassThru
try {
    $live = Get-CimInstance Win32_Process -Filter "ProcessId = $($sleeper.Id)"
    $stale = Process-Record $sleeper.Id 1 $live.CreationDate.AddSeconds(-30) 'a recycled PID'
    Stop-RolloutProcesses @($stale) @($sleeper.Id)
    Assert (-not $sleeper.HasExited) 'A process whose creation time differs must not be stopped'
    Stop-RolloutProcesses @($live) @($sleeper.Id)
    Assert ($sleeper.WaitForExit(10000)) 'The listed process was not stopped'
} finally {
    if (-not $sleeper.HasExited) { $sleeper.Kill() }
}
Write-Output 'ok'
