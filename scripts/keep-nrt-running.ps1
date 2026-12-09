# Hidden supervisor for one NRT collector or the raw catalogue sync.
# Each service owns one mutex; a second launch for the same service exits. The mutex names and log folders are the
# ones the PHOMAP supervisors used, so a PHOMAP and a HELIODATA supervisor of one service can never run together.
[CmdletBinding()]
param([ValidateSet('phi','eui','euvi','hmi','aia','hmimap','gong','adapt','raw-catalog')][string]$Service,[string]$Root)
$ErrorActionPreference='Stop'
$repo=Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'collection-roots.ps1')
$Root=Resolve-CollectionRoot $Root
. (Join-Path $PSScriptRoot 'raw-supervisor-runtime.ps1')
$python=Join-Path $repo '.venv/Scripts/python.exe'
$quotedRoot='"'+$Root+'"'
# Each collector lists its products completely and downloads through the shared
# queue (heliodata.nrt_queue); priorities live in heliodata.nrt_bandwidth.
$arguments=if ($Service -eq 'raw-catalog') {
    # The D:/raw holdings catalogue, kept current from file-system change notifications on D:/raw, E:/raw and F:/raw
    # (heliodata.raw_watch; it replaced the five-minute full walk on 2026-12-09).
    @('-m','heliodata.raw_watch','watch')
} else {
    @('-m','heliodata.nrt_products',$Service,'--root',$quotedRoot,'--watch','--interval','300')
}
Invoke-RawSupervisor -MutexName "Local\PHOMAP-Solar-Raw-$Service" -LogDirectory (Join-Path $Root "manifests/operations/services/solar-raw/$Service") -Executable $python -WorkerArguments $arguments -WorkingDirectory $repo
