# The hidden launcher every HELIODATA scheduled task starts (compiled once per task-launcher.cs revision).
function Get-HeliodataTaskLauncher {
    $repo = Split-Path -Parent $PSScriptRoot
    $source = Join-Path $PSScriptRoot 'task-launcher.cs'
    $runtime = Join-Path $repo '.services-runtime'
    $hash = (Get-FileHash -LiteralPath $source -Algorithm SHA256).Hash.ToLowerInvariant()
    $launcher = Join-Path $runtime "task-launcher-$hash.exe"
    if (-not (Test-Path -LiteralPath $launcher -PathType Leaf)) {
        $compiler = Join-Path $env:WINDIR 'Microsoft.NET\Framework64\v4.0.30319\csc.exe'
        if (-not (Test-Path -LiteralPath $compiler -PathType Leaf)) { throw "Missing compiler: $compiler" }
        New-Item -ItemType Directory -Path $runtime -Force | Out-Null
        & $compiler /nologo /target:winexe /platform:anycpu "/out:$launcher" $source
        if ($LASTEXITCODE -ne 0) { throw "Task launcher compilation failed: $LASTEXITCODE" }
    }
    return $launcher
}

# The PHOMAP task that ran the same service before HELIODATA took it over (PHOMAP docs/OPERATIONS.md).
$PhomapTaskNames = [ordered]@{
    'phi'='PHOMAP NRT 1 PHI-FDT'; 'eui'='PHOMAP NRT 2 EUI-FSI'; 'euvi'='PHOMAP NRT 3 STEREO-A EUVI'
    'hmi'='PHOMAP NRT 4 SDO HMI'; 'aia'='PHOMAP NRT 5 SDO AIA'; 'hmimap'='PHOMAP NRT 6 HMI maps'
    'gong'='PHOMAP NRT 7 GONG maps'; 'adapt'='PHOMAP NRT 8 ADAPT maps'; 'raw-catalog'='PHOMAP Raw Catalog'
    'report'='PHOMAP NRT status report'
}

# Refuse to register a HELIODATA task while the PHOMAP task of the same service is still enabled:
# one service has one owner, and the PHOMAP task must be disabled (and its processes stopped) first.
function Assert-PhomapTaskDisabled([string]$Service) {
    $name = $PhomapTaskNames[$Service]
    $task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
    if ($task -and $task.State -ne 'Disabled') {
        throw "'$name' is $($task.State). Disable it and stop its processes first (PHOMAP docs/OPERATIONS.md, cutover)."
    }
}
