# Fault injection is confined to fake workers in tmp, never the acquisition PIDs.
$ErrorActionPreference='Stop'
$repo=Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'raw-supervisor-runtime.ps1')
$folder=Join-Path $repo ('tmp/raw-supervisor-test/'+[guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $folder -Force | Out-Null
$fake=Join-Path $folder 'fake.ps1'
$marker=Join-Path $folder 'starts.txt'
Set-Content $fake ('Add-Content "'+$marker+'" started; exit 7')
$exe=Join-Path $env:WINDIR 'System32/WindowsPowerShell/v1.0/powershell.exe'
$mutexName='Local\PHOMAP-Test-'+[guid]::NewGuid().ToString('N')
$parameters=@{MutexName=$mutexName;LogDirectory=$folder;Executable=$exe;WorkerArguments=@('-NoProfile','-File',('"'+$fake+'"'));WorkingDirectory=$repo;RetrySeconds=1;MaxStarts=2}
Invoke-RawSupervisor @parameters
if (@(Get-Content $marker).Count -ne 2) {throw 'Child failure was not restarted'}
if (@(Select-String -Path (Join-Path $folder 'supervisor.log') -Pattern 'exit_code=7').Count -ne 2) {throw 'Exit code not recorded'}
$mutex=[Threading.Mutex]::new($false,$mutexName)
$null=$mutex.WaitOne(0)
try {
    # Another process, not this thread (Windows mutexes are recursive).
    $probe=Join-Path $folder 'probe.ps1'
    Set-Content $probe ('. "'+(Join-Path $PSScriptRoot 'raw-supervisor-runtime.ps1')+'"; Invoke-RawSupervisor -MutexName "'+$mutexName+'" -LogDirectory "'+$folder+'" -Executable "'+$exe+'" -WorkerArguments @("-NoProfile","-File",''"'+$fake+'"'') -WorkingDirectory "'+$repo+'" -MaxStarts 1')
    $child=Start-Process $exe -ArgumentList @('-NoProfile','-File',('"'+$probe+'"')) -WindowStyle Hidden -PassThru
    $child.WaitForExit();$child.Dispose()
    if (@(Get-Content $marker).Count -ne 2) {throw 'Mutex allowed duplicate worker'}
} finally {$mutex.ReleaseMutex();$mutex.Dispose()}
Invoke-RawSupervisor -MutexName ($mutexName+'-missing') -LogDirectory $folder -Executable (Join-Path $folder 'missing.exe') -WorkerArguments @('x') -WorkingDirectory $repo -RetrySeconds 1 -MaxStarts 2
if (@(Select-String -Path (Join-Path $folder 'supervisor.log') -Pattern 'supervisor_error=').Count -ne 2) {throw 'Start failure retry missing'}
Write-Output "PASS child crash restart, mutex exclusion, start failure retry: $folder"
