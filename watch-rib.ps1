param(
    [string]$RunId,
    [string]$RunDirectory,
    [ValidateRange(1, 3600)]
    [int]$RefreshSeconds = 2,
    [ValidateRange(1, 86400)]
    [int]$StaleSeconds = 30,
    [int]$ProcessId,
    [switch]$NoClear,
    [switch]$NoAnsi,
    [switch]$Compact
)

& (Join-Path $PSScriptRoot 'scripts\RIB_run_watcher.ps1') @PSBoundParameters
