# Processes that hold the operational NRT queue during a rollout or a cutover (PHOMAP docs/OPERATIONS.md),
# in two steps, both run in one PowerShell session:
#   & <this script> -Repo C:\codes\phomap [-Service phi]
#       lists them and stops nothing;
#   & <this script> -Repo C:\codes\phomap [-Service phi] -Stop -ProcessId @(<the listed PIDs>)
#       selects again and stops exactly those, only when the selection is still the listed one.
# -Repo names the checkout whose processes are stopped (C:\codes\phomap or C:\codes\heliodata); -Service limits
# the selection to the tasks of those services (a collector, 'report' or the site). -ProcessId also accepts
# "101,202" as one string (a -File call).
# Selected (stopped): only processes whose origin is certain, that is what a registered scheduled task of that
# checkout started on its operational root (Resolve-CollectionRoot '' of scripts/collection-roots.ps1):
#   * operational actions: task actions whose Execute is an absolute path and whose -File is the absolute path of
#     its keep-nrt-running.ps1 with -Service a collector (phi eui euvi hmi aia hmimap gong adapt) or the site (site,
#     solar-viewer before R6), or of its save-nrt-status.ps1 (the hourly report), and whose -Root (none: the
#     default) resolves to that root;
#   * the task launcher: a process whose executable (ExecutablePath and the first command-line token) is that
#     action's Execute and whose remaining arguments are exactly the action's arguments;
#   * its descendants, each a real child of its parent (same parent PID and created strictly after the parent, so a
#     recycled PID is not ancestry): the supervisor or report PowerShell, its workers and their interpreters.
#     A launcher without a creation time, or a child created at its parent's time or without one, is listed for
#     review instead.
# Listed for review only (never stopped by this script): other processes that name an NRT entry point
# (keep-nrt-running.ps1, save-nrt-status.ps1, phomap.nrt_products, nrt_report_job.py, nrt_status_report.py,
# serve-orbits.py) on that root or without a root argument (the default), from any checkout, and their
# descendants: an orphaned worker or one-off run (its parent gone), a supervisor started by hand, a process with a
# task's arguments but another executable. The operator decides on each (PHOMAP 935ed7c1^:docs/NRT_COLLECTION.md, step 2).
# Neither: the PHOMAP Raw Catalog (-Service raw-catalog), runs on another root, and this script's own process.
[CmdletBinding(PositionalBinding = $false)]
param([switch]$Stop, [string[]]$ProcessId = @(), [string]$Repo, [string[]]$Service = @())
$ErrorActionPreference = 'Stop'
$RolloutCollectors = @('phi', 'eui', 'euvi', 'hmi', 'aia', 'hmimap', 'gong', 'adapt')
$RolloutServices = $RolloutCollectors + @('site', 'solar-viewer')
$RolloutEntryFiles = @('keep-nrt-running.ps1', 'save-nrt-status.ps1', 'nrt_report_job.py', 'nrt_status_report.py',
    'serve-orbits.py')

function Get-RolloutTokens([string]$CommandLine) {
    @([regex]::Matches($CommandLine, '"[^"]*"|\S+') | ForEach-Object { $_.Value.Trim('"') })
}

function Test-RolloutPath([string]$Left, [string]$Right) {
    try {
        return [IO.Path]::GetFullPath($Left).TrimEnd('\', '/') -ieq [IO.Path]::GetFullPath($Right).TrimEnd('\', '/')
    } catch { return $false }
}

function Get-RolloutTokenAfter([string[]]$Tokens, [string]$Name) {
    for ($index = 0; $index -lt ($Tokens.Count - 1); $index++) {
        if ($Tokens[$index] -ieq $Name) { return $Tokens[$index + 1] }
    }
    return $null
}

# The checkout and the operational root a selection is for; Resolve-CollectionRoot comes from scripts/collection-roots.ps1.
# Its scheduled task actions (Get-RolloutActions of $Tasks) are added as Actions (operational) and Skipped.
function New-RolloutTarget([string]$Checkout, [string]$Root, [object[]]$Tasks = @()) {
    $full = [IO.Path]::GetFullPath($Checkout).TrimEnd('\', '/')
    $target = [pscustomobject]@{
        Repo = $full; Scripts = (Join-Path $full 'scripts'); Root = (Resolve-CollectionRoot $Root); Actions = @(); Skipped = @()
    }
    $actions = @(Get-RolloutActions $Tasks $target)
    $target.Actions = @($actions | Where-Object Operational)
    $target.Skipped = @($actions | Where-Object { -not $_.Operational })
    return $target
}

# A drive-rooted or UNC path; a relative one cannot be resolved without the process's working directory.
function Test-RolloutAbsolute([string]$Path) {
    return $Path -match '^(?:[A-Za-z]:[\\/]|\\\\)'
}

# A root argument that names the target's operational root; the supervisors resolve a legacy spelling the same way.
# $Value is untyped: a missing argument ($null) must not become '' (the default root).
function Test-RolloutRoot($Value, $Target) {
    if ($null -eq $Value) { return $false }
    return Test-RolloutPath (Resolve-CollectionRoot $Value) $Target.Root
}

# The registered task actions that start this checkout's NRT supervisors or hourly report by the absolute path of
# keep-nrt-running.ps1 (-Service a collector or the site) or save-nrt-status.ps1; Operational when their -Root
# (none: the default) resolves to the operational root and their Execute is an absolute path (else Reason says
# why not). $Tasks are Get-ScheduledTask results (TaskName, Actions with Execute and Arguments).
function Get-RolloutActions([object[]]$Tasks, $Target) {
    foreach ($task in $Tasks) {
        foreach ($action in @($task.Actions)) {
            $tokens = @(Get-RolloutTokens ([string]$action.Arguments))
            $file = Get-RolloutTokenAfter $tokens '-File'
            if (-not $file -or -not (Test-RolloutAbsolute $file)) { continue }
            $kind = $null
            if (Test-RolloutPath $file (Join-Path $Target.Scripts 'keep-nrt-running.ps1')) {
                $service = Get-RolloutTokenAfter $tokens '-Service'
                if ($service -and $RolloutServices -contains $service.ToLowerInvariant()) { $kind = $service.ToLowerInvariant() }
            } elseif (Test-RolloutPath $file (Join-Path $Target.Scripts 'save-nrt-status.ps1')) {
                $kind = 'report'
            }
            if (-not $kind) { continue }
            $root = Get-RolloutTokenAfter $tokens '-Root'
            if ($null -eq $root) { $root = '' }
            $execute = [string]$action.Execute
            $reason = if (-not (Test-RolloutRoot $root $Target)) { "-Root $(Resolve-CollectionRoot $root)" }
                elseif (-not (Test-RolloutAbsolute $execute)) { "Execute '$execute' is not an absolute path" }
                else { $null }
            [pscustomobject]@{
                TaskName = [string]$task.TaskName; Kind = $kind; Execute = $execute; Tokens = $tokens
                Arguments = [string]$action.Arguments; Root = (Resolve-CollectionRoot $root); Operational = (-not $reason)
                Reason = $reason
            }
        }
    }
}

# The same argument tokens, case included (the task launcher's command line is its action's arguments verbatim).
function Test-RolloutTokens([string[]]$Left, [string[]]$Right) {
    if ($Left.Count -ne $Right.Count) { return $false }
    for ($index = 0; $index -lt $Left.Count; $index++) {
        if ($Left[$index] -cne $Right[$index]) { return $false }
    }
    return $true
}

# A task launcher: its executable (ExecutablePath, and the first command-line token) is an operational action's
# Execute and its other arguments are exactly that action's arguments.
function Test-RolloutLaunch($Process, $Target) {
    $tokens = @(Get-RolloutTokens ([string]$Process.CommandLine))
    $image = [string]$Process.ExecutablePath
    if ($tokens.Count -lt 2 -or -not (Test-RolloutAbsolute $image) -or -not (Test-RolloutAbsolute $tokens[0])) { return $false }
    $arguments = @($tokens | Select-Object -Skip 1)
    foreach ($action in $Target.Actions) {
        if ((Test-RolloutPath $image $action.Execute) -and (Test-RolloutPath $tokens[0] $action.Execute) -and
            (Test-RolloutTokens $arguments $action.Tokens)) { return $true }
    }
    return $false
}

# The creation time of a child against its recorded parent: 'after' (strictly later: it can be the parent's child),
# 'before' (older: the parent PID was recycled, not ancestry) or 'unknown' (the same time, or either time missing).
function Get-RolloutAge($Child, $Parent) {
    if ($null -eq $Child.CreationDate -or $null -eq $Parent.CreationDate) { return 'unknown' }
    if ($Child.CreationDate -gt $Parent.CreationDate) { return 'after' }
    if ($Child.CreationDate -lt $Parent.CreationDate) { return 'before' }
    return 'unknown'
}

# A process whose parent is gone: no listed process has its parent PID without being younger than it.
function Test-RolloutOrphan($Process, [object[]]$Processes) {
    return -not @($Processes | Where-Object {
        $_.ProcessId -eq $Process.ParentProcessId -and (Get-RolloutAge $Process $_) -ne 'before'
    }).Count
}

# $Roots and their descendants, parents before children (breadth first). A child has its parent's PID and is
# strictly younger than it; -Loose (the review list) also follows a child whose creation time is the parent's or
# missing. $Self and the PIDs in $Exclude are left out.
function Get-RolloutTree([object[]]$Processes, [object[]]$Roots, [int]$Self, [int[]]$Exclude = @(), [switch]$Loose) {
    $follow = if ($Loose) { @('after', 'unknown') } else { @('after') }
    $tree = @($Roots)
    $frontier = @($Roots)
    while ($frontier.Count -gt 0) {
        $children = @()
        foreach ($parent in $frontier) {
            $children += @($Processes | Where-Object {
                $_.ParentProcessId -eq $parent.ProcessId -and $follow -contains (Get-RolloutAge $_ $parent) -and
                $_.ProcessId -ne $Self -and $_.ProcessId -notin $Exclude -and
                $_.ProcessId -notin @($tree.ProcessId) -and $_.ProcessId -notin @($children.ProcessId)
            })
        }
        $tree += $children
        $frontier = $children
    }
    return $tree
}

# The selection: the task launchers of operational actions (with a creation time, which the stop step checks) and
# their descendants, children first and launchers last. Stop-RolloutProcesses stops from the end of the list, so
# a parent always goes before its children (the launcher, then the supervisor, which then cannot restart a worker).
function Get-RolloutSelection([object[]]$Processes, $Target, [int]$Self = $PID) {
    $roots = @($Processes | Where-Object {
        $_.ProcessId -ne $Self -and $null -ne $_.CreationDate -and (Test-RolloutLaunch $_ $Target)
    })
    $tree = @(Get-RolloutTree $Processes $roots $Self)
    [array]::Reverse($tree)
    return $tree
}

# What the selection leaves out because a creation time cannot confirm it: a launcher without one, and a process
# with a selected parent's PID whose creation time is that parent's or missing.
function Get-RolloutUncertain([object[]]$Processes, $Target, [object[]]$Selection = @(), [int]$Self = $PID) {
    $chosen = @($Selection | ForEach-Object ProcessId)
    @($Processes | Where-Object {
        $process = $_
        $process.ProcessId -ne $Self -and $process.ProcessId -notin $chosen -and (
            ($null -eq $process.CreationDate -and (Test-RolloutLaunch $process $Target)) -or
            @($Selection | Where-Object {
                $_.ProcessId -eq $process.ParentProcessId -and (Get-RolloutAge $process $_) -eq 'unknown'
            }).Count)
    })
}

# A process that may hold the operational queue by its own command line: it names an NRT entry point (not the raw
# catalogue) and its root argument resolves to the operational root, or it has none (the default root).
function Test-RolloutSuspect([string[]]$Tokens, $Target) {
    $entry = $false
    foreach ($token in $Tokens) {
        $name = try { [IO.Path]::GetFileName($token) } catch { '' }
        if ($token -ceq 'phomap.nrt_products' -or $token -ceq 'heliodata.nrt_products' -or
            $RolloutEntryFiles -contains $name) { $entry = $true; break }
    }
    if (-not $entry -or (Get-RolloutTokenAfter $Tokens '-Service') -ieq 'raw-catalog') { return $false }
    foreach ($name in '-Root', '--root', '--nrt-root') {
        $value = Get-RolloutTokenAfter $Tokens $name
        if ($null -ne $value) { return Test-RolloutRoot $value $Target }
    }
    return $true
}

# The review list: processes outside the selection that may hold the operational queue (Test-RolloutSuspect), the
# ones a creation time cannot confirm (Get-RolloutUncertain), and their descendants, each with the reason its origin
# is not certain. This script never stops them.
function Get-RolloutReview([object[]]$Processes, $Target, [object[]]$Selection = @(), [int]$Self = $PID) {
    $chosen = @($Selection | ForEach-Object ProcessId)
    $uncertain = @(Get-RolloutUncertain $Processes $Target $Selection $Self)
    $suspects = @($Processes | Where-Object {
        $_.ProcessId -ne $Self -and $_.ProcessId -notin $chosen -and (
            $_.ProcessId -in @($uncertain.ProcessId) -or
            (Test-RolloutSuspect @(Get-RolloutTokens ([string]$_.CommandLine)) $Target))
    })
    $tree = @(Get-RolloutTree $Processes $suspects $Self $chosen -Loose)
    foreach ($process in $tree) {
        $reason = if ($process.ProcessId -in @($uncertain.ProcessId)) {
                if ($process.ParentProcessId -in $chosen) {
                    "creation time the same as or missing beside selected parent PID $($process.ParentProcessId)"
                } else { 'a task launcher without a creation time' }
            }
            elseif (Test-RolloutOrphan $process $Processes) { "parent PID $($process.ParentProcessId) is gone" }
            elseif ($process.ParentProcessId -in @($tree.ProcessId)) { "child of review PID $($process.ParentProcessId)" }
            else { "parent PID $($process.ParentProcessId) is not a launcher of a registered task" }
        $process | Select-Object ProcessId, ParentProcessId, CreationDate, ExecutablePath, CommandLine,
            @{ Name = 'Reason'; Expression = { $reason } }
    }
}

# PIDs from -ProcessId: @(101, 202) in the same session, or "101,202" as one string through powershell -File
# (whose [int[]] conversion would read it as the single PID 101202). Anything but PIDs is refused.
function ConvertTo-RolloutIds([string[]]$Values) {
    $ids = @()
    foreach ($value in $Values) {
        foreach ($part in ([string]$value -split '[,;\s]+')) {
            if ($part -eq '') { continue }
            if ($part -notmatch '^\d{1,10}$') { throw "Not a PID: '$part'; nothing was stopped." }
            $ids += [int]$part
        }
    }
    return $ids
}

# Stops exactly the listed selection: refuses (stopping nothing) when it changed since it was listed.
function Stop-RolloutProcesses([object[]]$Selection, [int[]]$Listed) {
    $selected = @($Selection.ProcessId | Sort-Object -Unique)
    $expected = @($Listed | Sort-Object -Unique)
    if (($selected -join ',') -ne ($expected -join ',')) {
        throw "The selection is now PID $($selected -join ',') (listed: $($expected -join ',')); nothing was stopped. List again."
    }
    for ($index = $Selection.Count - 1; $index -ge 0; $index--) {
        $saved = $Selection[$index]
        try { $handle = [Diagnostics.Process]::GetProcessById([int]$saved.ProcessId) } catch [ArgumentException] { continue }
        try {
            $null = $handle.Handle  # held before the identity check, so the PID cannot be reused in between
            $current = Get-CimInstance Win32_Process -Filter "ProcessId = $($saved.ProcessId)" -ErrorAction Stop
            if ($current -and $current.CreationDate -eq $saved.CreationDate -and -not $handle.HasExited) {
                Write-Host "stop PID $($saved.ProcessId): $($saved.CommandLine)"
                $handle.Kill()
                $null = $handle.WaitForExit(5000)
            }
        } catch [InvalidOperationException] {
            # It exited meanwhile.
        } finally {
            $handle.Dispose()
        }
    }
}

function Invoke-RolloutStop {
    if (-not $Repo) { throw 'Pass -Repo with the checkout whose processes to stop (C:\codes\phomap)' }
    if (-not (Test-Path -LiteralPath (Join-Path $Repo 'scripts\keep-nrt-running.ps1'))) {
        throw "$Repo is not a collection checkout (no scripts\keep-nrt-running.ps1)"
    }
    # A HELIODATA checkout carries its own root rule; a PHOMAP checkout keeps the same rule as scripts\phomap-roots.ps1,
    # so this script's copy (dot-sourced below) serves it.
    $rule = Join-Path $Repo 'scripts\collection-roots.ps1'
    if (Test-Path -LiteralPath $rule) { . $rule }
    $listed = @(ConvertTo-RolloutIds $ProcessId)
    if ($Stop -and -not $listed.Count) { throw 'Pass -ProcessId with the PIDs the list printed' }
    $target = New-RolloutTarget $Repo '' @(Get-ScheduledTask -ErrorAction Stop)
    if ($Service.Count) {
        $target.Skipped += @($target.Actions | Where-Object { $_.Kind -notin $Service } |
            ForEach-Object { $_ | Add-Member -NotePropertyName Reason -NotePropertyValue "not in -Service" -Force -PassThru })
        $target.Actions = @($target.Actions | Where-Object { $_.Kind -in $Service })
    }
    if (-not $target.Actions.Count) { throw "No scheduled task starts $($target.Repo) on $($target.Root); nothing was selected" }
    $processes = @(Get-CimInstance Win32_Process -ErrorAction Stop)
    $selection = @(Get-RolloutSelection $processes $target)
    if (-not $Stop) {
        Write-Output "Checkout $($target.Repo), operational root $($target.Root)"
        $target.Actions | ForEach-Object { Write-Output "task '$($_.TaskName)' ($($_.Kind)): `"$($_.Execute)`" $($_.Arguments)" }
        $target.Skipped | ForEach-Object { Write-Output "not selected: task '$($_.TaskName)' ($($_.Reason))" }
        $selection | Select-Object ProcessId, ParentProcessId, CreationDate, CommandLine | Format-List | Out-String -Width 4096
        if ($selection.Count) {
            $only = if ($Service.Count) { " -Service $($Service -join ',')" } else { '' }
            Write-Output "Check the list, then: & '$PSCommandPath' -Repo '$($target.Repo)'$only -Stop -ProcessId @($(@($selection.ProcessId | Sort-Object) -join ','))"
        } else {
            Write-Output 'No rollout process is running.'
        }
        $review = @(Get-RolloutReview $processes $target $selection)
        if ($review.Count) {
            Write-Output "NEEDS REVIEW, not stopped by this script (origin not certain; PHOMAP 935ed7c1^:docs/NRT_COLLECTION.md, step 2):"
            $review | Format-List | Out-String -Width 4096
        } else {
            Write-Output 'Nothing needs review.'
        }
        return
    }
    Stop-RolloutProcesses $selection $listed
}

# The root rule of the collection checkouts (the same in PHOMAP's scripts/phomap-roots.ps1).
. (Join-Path $PSScriptRoot 'collection-roots.ps1')
# Dot sourcing exposes the selection to its regression check.
if ($MyInvocation.InvocationName -ne '.') { Invoke-RolloutStop }
