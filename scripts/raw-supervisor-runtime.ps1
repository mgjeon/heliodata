# Shared process loop; callers supply an isolated mutex for validation.
function Invoke-RawSupervisor {
    param([string]$MutexName, [string]$LogDirectory, [string]$Executable,
          [string[]]$WorkerArguments, [string]$WorkingDirectory,
          [int]$RetrySeconds=30, [int]$MaxStarts=0)
    New-Item -ItemType Directory -Path $LogDirectory -Force | Out-Null
    $mutex=[Threading.Mutex]::new($false,$MutexName)
    $acquired=$false
    try {
        try {$acquired=$mutex.WaitOne(0)} catch [Threading.AbandonedMutexException] {$acquired=$true}
        if (-not $acquired) { return }
        $starts=0
        while ($true) {
            $stamp=Get-Date -Format 'yyyyMMdd-HHmmss-fff'
            $child=$null
            try {
                Add-Content (Join-Path $LogDirectory 'supervisor.log') "$(Get-Date -Format o) supervisor=$PID starting executable=$Executable"
                $child=Start-Process -FilePath $Executable -ArgumentList $WorkerArguments -WorkingDirectory $WorkingDirectory -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $LogDirectory "$stamp.stdout.log") -RedirectStandardError (Join-Path $LogDirectory "$stamp.stderr.log")
                $childId=$child.Id
                $null=$child.Handle
                $child.WaitForExit()
                Add-Content (Join-Path $LogDirectory 'supervisor.log') "$(Get-Date -Format o) child=$childId exit_code=$($child.ExitCode); retry_seconds=$RetrySeconds"
            } catch {
                Add-Content (Join-Path $LogDirectory 'supervisor.log') "$(Get-Date -Format o) supervisor_error=$($_.Exception.Message); retry_seconds=$RetrySeconds"
            } finally { if ($child) {$child.Dispose()} }
            $starts++
            if ($MaxStarts -gt 0 -and $starts -ge $MaxStarts) {return}
            Start-Sleep -Seconds $RetrySeconds
        }
    } finally {if($acquired){$mutex.ReleaseMutex()};$mutex.Dispose()}
}
