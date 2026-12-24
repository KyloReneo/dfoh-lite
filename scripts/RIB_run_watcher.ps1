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

$RepoRoot = Split-Path $PSScriptRoot -Parent
$script:WatcherWasDotSourced = $MyInvocation.InvocationName -eq '.'
$script:Dashboard = $null
$script:ProcessSamples = @{}
$script:EventStates = @{}

function Get-StatusValue {
    param(
        [AllowNull()]$Status,
        [Parameter(Mandatory = $true)][string]$Name,
        $Default = $null
    )

    if ($null -eq $Status) {
        return $Default
    }
    if ($Status -is [System.Collections.IDictionary]) {
        if ($Status.Contains($Name) -and $null -ne $Status[$Name]) {
            return $Status[$Name]
        }
        return $Default
    }
    $property = $Status.PSObject.Properties[$Name]
    if ($null -ne $property -and $null -ne $property.Value) {
        return $property.Value
    }
    return $Default
}

function Read-RunStatus {
    param([Parameter(Mandatory = $true)][string]$Path)

    $lastError = $null
    for ($attempt = 0; $attempt -lt 6; $attempt++) {
        try {
            $share = [System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete
            $stream = [System.IO.File]::Open(
                $Path,
                [System.IO.FileMode]::Open,
                [System.IO.FileAccess]::Read,
                $share
            )
            try {
                $reader = New-Object System.IO.StreamReader($stream, [System.Text.Encoding]::UTF8, $true)
                try {
                    $json = $reader.ReadToEnd()
                }
                finally {
                    $reader.Dispose()
                }
            }
            finally {
                $stream.Dispose()
            }
            return ConvertFrom-Json -InputObject $json -ErrorAction Stop
        }
        catch {
            $lastError = $_
            if ($attempt -lt 5) {
                Start-Sleep -Milliseconds 100
            }
        }
    }
    throw "Unable to read run status '$Path': $($lastError.Exception.Message)"
}

function Get-HeartbeatAgeSeconds {
    param(
        [AllowNull()]$Status,
        [datetime]$Now = (Get-Date).ToUniversalTime()
    )

    $updatedAt = Get-StatusValue $Status 'updated_at'
    if ([string]::IsNullOrWhiteSpace([string]$updatedAt)) {
        return $null
    }
    try {
        $heartbeat = [datetimeoffset]::Parse(
            [string]$updatedAt,
            [Globalization.CultureInfo]::InvariantCulture
        ).UtcDateTime
        return [Math]::Max(0, ($Now.ToUniversalTime() - $heartbeat).TotalSeconds)
    }
    catch {
        return $null
    }
}

function Get-RunLiveness {
    param(
        [AllowNull()]$Status,
        [AllowNull()]$ProcessInfo,
        [int]$ThresholdSeconds = 30,
        [datetime]$Now = (Get-Date).ToUniversalTime()
    )

    $ageSeconds = Get-HeartbeatAgeSeconds -Status $Status -Now $Now
    $process = Get-StatusValue $ProcessInfo 'Process'
    $lookupAvailable = Get-StatusValue $ProcessInfo 'LookupAvailable' $false
    if ($null -ne $process) {
        return 'PROCESS FOUND'
    }
    if ($null -ne $ageSeconds -and $ageSeconds -le $ThresholdSeconds) {
        return 'PID unavailable | heartbeat ACTIVE'
    }
    if (-not $lookupAvailable) {
        return 'PID unavailable'
    }
    if ($null -ne $ageSeconds -and $ageSeconds -gt $ThresholdSeconds -and
        ([string](Get-StatusValue $Status 'status' '')).ToUpperInvariant() -eq 'RUNNING') {
        return 'STALE'
    }
    return 'PROCESS STOPPED'
}

function New-RunCandidate {
    param(
        [Parameter(Mandatory = $true)][string]$Directory,
        [AllowNull()]$Status,
        [string]$ErrorMessage
    )

    $runId = Get-StatusValue $Status 'run_id'
    if ([string]::IsNullOrWhiteSpace([string]$runId)) {
        $runId = Split-Path $Directory -Leaf
    }
    $statusName = ([string](Get-StatusValue $Status 'status' 'UNKNOWN')).ToUpperInvariant()
    $updatedAt = Get-StatusValue $Status 'updated_at'
    $sortDate = [datetime]::MinValue
    if (-not [string]::IsNullOrWhiteSpace([string]$updatedAt)) {
        try {
            $sortDate = [datetimeoffset]::Parse(
                [string]$updatedAt,
                [Globalization.CultureInfo]::InvariantCulture
            ).UtcDateTime
        }
        catch {
            $sortDate = [datetime]::MinValue
        }
    }
    return [pscustomobject]@{
        RunId       = [string]$runId
        Directory   = $Directory
        StatusName  = $statusName
        UpdatedAt   = $updatedAt
        SortDate    = $sortDate
        Status      = $Status
        Error       = $ErrorMessage
    }
}

function Get-RunCandidates {
    param([Parameter(Mandatory = $true)][string]$SearchRoot)

    if (-not (Test-Path -LiteralPath $SearchRoot -PathType Container)) {
        return @()
    }
    $statuses = Get-ChildItem -LiteralPath $SearchRoot -Filter 'run_status.json' -File -Recurse -ErrorAction Stop
    $candidates = @()
    foreach ($statusFile in $statuses) {
        try {
            $status = Read-RunStatus -Path $statusFile.FullName
            $candidates += New-RunCandidate -Directory $statusFile.DirectoryName -Status $status
        }
        catch {
            $candidates += New-RunCandidate -Directory $statusFile.DirectoryName -Status $null `
                -ErrorMessage $_.Exception.Message
        }
    }
    return $candidates
}

function Select-RunCandidate {
    param(
        [Parameter(Mandatory = $true)][object[]]$Candidates,
        [int]$ThresholdSeconds = 30,
        [scriptblock]$ReadChoice = {
            param($prompt)
            [Console]::Write('{0}: ', $prompt)
            [Console]::ReadLine()
        }
    )

    if ($Candidates.Count -eq 0) {
        throw 'No run_status.json files were found in the selected search directory.'
    }
    $running = @($Candidates | Where-Object { $_.StatusName -eq 'RUNNING' })
    if ($running.Count -eq 1) {
        return $running[0]
    }

    $options = @()
    if ($running.Count -gt 1) {
        $options = $running | Sort-Object SortDate -Descending
    }
    else {
        $options = @($Candidates | Where-Object {
            $_.StatusName -in @('COMPLETE', 'COMPLETED', 'FAILED', 'CANCELLED', 'STALE')
        } | Sort-Object SortDate -Descending)
    }
    if ($options.Count -eq 0) {
        $options = @($Candidates | Sort-Object SortDate -Descending)
    }
    if ($options.Count -eq 1) {
        return $options[0]
    }

    Write-Host 'Select a RIB run:'
    for ($index = 0; $index -lt $options.Count; $index++) {
        $label = $options[$index].StatusName
        Write-Host ('  {0}. {1} [{2}]' -f ($index + 1), $options[$index].RunId, $label)
    }
    while ($true) {
        $answer = & $ReadChoice 'Enter a run number'
        $number = 0
        if ([int]::TryParse([string]$answer, [ref]$number) -and
            $number -ge 1 -and $number -le $options.Count) {
            return $options[$number - 1]
        }
        Write-Host 'Enter one of the listed numbers.'
    }
}

function Get-SelectedRun {
    param(
        [string]$RequestedRunId,
        [string]$RequestedDirectory,
        [string]$ProcessedRoot,
        [int]$ThresholdSeconds = 30
    )

    if (-not [string]::IsNullOrWhiteSpace($RequestedDirectory)) {
        $directory = (Resolve-Path -LiteralPath $RequestedDirectory -ErrorAction Stop).Path
        $statusPath = Join-Path $directory 'run_status.json'
        if (-not (Test-Path -LiteralPath $statusPath -PathType Leaf)) {
            throw "No run_status.json found in '$directory'."
        }
        return New-RunCandidate -Directory $directory -Status (Read-RunStatus -Path $statusPath)
    }

    $candidates = @(Get-RunCandidates -SearchRoot $ProcessedRoot)
    if (-not [string]::IsNullOrWhiteSpace($RequestedRunId)) {
        $matching = @($candidates | Where-Object { $_.RunId -eq $RequestedRunId })
        if ($matching.Count -eq 0) {
            throw "Run ID '$RequestedRunId' was not found under '$ProcessedRoot'."
        }
        if ($matching.Count -eq 1) {
            return $matching[0]
        }
        return Select-RunCandidate -Candidates $matching -ThresholdSeconds $ThresholdSeconds
    }
    return Select-RunCandidate -Candidates $candidates -ThresholdSeconds $ThresholdSeconds
}

function Find-RunProcess {
    param(
        [Parameter(Mandatory = $true)][AllowNull()]$Status,
        [Parameter(Mandatory = $true)][string]$SelectedRunId,
        [int]$RequestedProcessId,
        [int]$ExecutionProcessId = 0
    )

    $lookupAvailable = $true
    $pidCandidates = @()
    $parsedPid = 0
    $statusPid = Get-StatusValue $Status 'process_id'
    if ($null -ne $statusPid -and [int]::TryParse([string]$statusPid, [ref]$parsedPid) -and $parsedPid -gt 0) {
        $pidCandidates += [pscustomobject]@{ Id = $parsedPid; Source = 'run_status.json' }
    }
    if ($RequestedProcessId -gt 0) {
        $pidCandidates += [pscustomobject]@{ Id = $RequestedProcessId; Source = '-ProcessId' }
    }
    foreach ($legacyName in @('pid', 'process_pid')) {
        $legacyPid = Get-StatusValue $Status $legacyName
        $parsedPid = 0
        if ($null -ne $legacyPid -and [int]::TryParse([string]$legacyPid, [ref]$parsedPid) -and
            $parsedPid -gt 0) {
            $pidCandidates += [pscustomobject]@{ Id = $parsedPid; Source = $legacyName }
        }
    }
    if ($ExecutionProcessId -gt 0) {
        $pidCandidates += [pscustomobject]@{ Id = $ExecutionProcessId; Source = 'execution.json' }
    }
    foreach ($candidatePid in $pidCandidates) {
        try {
            $found = Get-Process -Id $candidatePid.Id -ErrorAction Stop
            return [pscustomobject]@{
                Process = $found
                Source = $candidatePid.Source
                LookupAvailable = $true
            }
        }
        catch {
            if ($_.CategoryInfo.Category -ne 'ObjectNotFound') {
                $lookupAvailable = $false
            }
        }
    }
    try {
        $matches = @(Get-CimInstance -ClassName Win32_Process -ErrorAction Stop | Where-Object {
            $_.Name -match '^python(w)?\.exe$' -and
                $null -ne $_.CommandLine -and
                $_.CommandLine.IndexOf($SelectedRunId, [StringComparison]::OrdinalIgnoreCase) -ge 0
        })
        $lookupAvailable = $true
        if ($matches.Count -gt 0) {
            try {
                $found = Get-Process -Id ([int]$matches[0].ProcessId) -ErrorAction Stop
                return [pscustomobject]@{
                    Process = $found
                    Source = 'command line'
                    LookupAvailable = $true
                }
            }
            catch {
                if ($_.CategoryInfo.Category -ne 'ObjectNotFound') {
                    $lookupAvailable = $false
                }
            }
        }
    }
    catch {
        $lookupAvailable = $false
    }
    return [pscustomobject]@{
        Process = $null
        Source = $null
        LookupAvailable = $lookupAvailable
    }
}

function Find-CheckpointPaths {
    param(
        [Parameter(Mandatory = $true)][string]$RunDirectory,
        [Parameter(Mandatory = $true)][string]$SelectedRunId,
        [Parameter(Mandatory = $true)][string]$RepositoryRoot
    )

    $files = @()
    $directCheckpoint = Join-Path $RunDirectory 'checkpoint.json'
    if (Test-Path -LiteralPath $directCheckpoint -PathType Leaf) {
        $files += Get-Item -LiteralPath $directCheckpoint
    }
    $dateDirectory = Split-Path $RunDirectory -Parent
    $interimRoot = Join-Path $RepositoryRoot 'data\interim'
    if (Test-Path -LiteralPath $interimRoot -PathType Container) {
        foreach ($datasetDirectory in (Get-ChildItem -LiteralPath $interimRoot -Directory -ErrorAction SilentlyContinue)) {
            $possibleRunDirectory = Join-Path (Join-Path $datasetDirectory.FullName (Split-Path $dateDirectory -Leaf)) $SelectedRunId
            if (Test-Path -LiteralPath $possibleRunDirectory -PathType Container) {
                $files += Get-ChildItem -LiteralPath $possibleRunDirectory -Filter 'checkpoint.json' -File `
                    -Recurse -ErrorAction SilentlyContinue
            }
        }
    }
    return @($files | ForEach-Object { $_.FullName })
}

function Get-CheckpointAge {
    param([string[]]$CheckpointPaths)

    $files = @()
    foreach ($path in $CheckpointPaths) {
        if (Test-Path -LiteralPath $path -PathType Leaf) {
            $files += Get-Item -LiteralPath $path
        }
    }
    if ($files.Count -eq 0) {
        return $null
    }
    return ($files | Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1).LastWriteTimeUtc
}

function Get-CheckpointSnapshot {
    param([string[]]$CheckpointPaths)

    $files = @()
    foreach ($path in $CheckpointPaths) {
        if (Test-Path -LiteralPath $path -PathType Leaf) {
            $files += Get-Item -LiteralPath $path
        }
    }
    foreach ($file in ($files | Sort-Object LastWriteTimeUtc -Descending)) {
        try {
            return [pscustomobject]@{
                Data = Read-RunStatus -Path $file.FullName
                Path = $file.FullName
                LastWriteTimeUtc = $file.LastWriteTimeUtc
            }
        }
        catch {
            Write-Verbose "Unable to read checkpoint '$($file.FullName)': $($_.Exception.Message)"
        }
    }
    return $null
}

function Get-FirstStatusValue {
    param(
        [AllowNull()]$Status,
        [Parameter(Mandatory = $true)][string[]]$Names,
        $Default = $null
    )

    foreach ($name in $Names) {
        $value = Get-StatusValue -Status $Status -Name $name
        if ($null -ne $value -and -not [string]::IsNullOrWhiteSpace([string]$value)) {
            return $value
        }
    }
    return $Default
}

function Get-RunMetadata {
    param(
        [Parameter(Mandatory = $true)]$Candidate,
        [AllowNull()]$Status,
        [Parameter(Mandatory = $true)][string]$RepositoryRoot
    )

    $execution = $null
    $executionPath = Join-Path $Candidate.Directory 'execution.json'
    if (Test-Path -LiteralPath $executionPath -PathType Leaf) {
        try {
            $execution = Read-RunStatus -Path $executionPath
        }
        catch {
            Write-Verbose "Unable to read execution metadata: $($_.Exception.Message)"
        }
    }
    $startValue = Get-FirstStatusValue -Status $Status -Names @('started_at', 'start_time', 'created_at')
    if ($null -eq $startValue) {
        $startValue = Get-FirstStatusValue -Status $execution -Names @('started_at', 'start_time', 'created_at')
    }
    $startTime = $null
    if ($null -ne $startValue) {
        try {
            $startTime = [datetimeoffset]::Parse(
                [string]$startValue,
                [Globalization.CultureInfo]::InvariantCulture
            ).UtcDateTime
        }
        catch {
            $startTime = $null
        }
    }
    if ($null -eq $startTime -and (Test-Path -LiteralPath $executionPath -PathType Leaf)) {
        $startTime = (Get-Item -LiteralPath $executionPath).CreationTimeUtc
    }

    $config = Get-FirstStatusValue -Status $Status -Names @('config_path', 'config_file')
    if ($null -eq $config) {
        $config = Get-FirstStatusValue -Status $execution -Names @('config_path', 'config_file')
    }
    if ($config -isnot [string]) {
        $config = Get-FirstStatusValue -Status $config -Names @('path', 'file')
    }
    if ([string]::IsNullOrWhiteSpace([string]$config)) {
        $config = 'configs\rib-compact-full.yaml'
    }
    if (-not [System.IO.Path]::IsPathRooted([string]$config)) {
        $config = Join-Path $RepositoryRoot ([string]$config)
    }
    $executionProcessId = 0
    [void][int]::TryParse(
        [string](Get-StatusValue $execution 'pid' 0),
        [ref]$executionProcessId
    )
    return [pscustomobject]@{
        Execution = $execution
        ExecutionProcessId = $executionProcessId
        StartTime = $startTime
        ConfigPath = [string]$config
    }
}

function Format-ByteCount {
    param([AllowNull()]$Bytes)

    $value = 0.0
    if ($null -eq $Bytes -or -not [double]::TryParse(
        [string]$Bytes,
        [Globalization.NumberStyles]::Float,
        [Globalization.CultureInfo]::InvariantCulture,
        [ref]$value
    )) {
        return '-'
    }
    $units = @('B', 'KB', 'MB', 'GB', 'TB')
    $unitIndex = 0
    while ($value -ge 1024 -and $unitIndex -lt ($units.Count - 1)) {
        $value /= 1024
        $unitIndex++
    }
    return ('{0:N1} {1}' -f $value, $units[$unitIndex])
}

function Format-Elapsed {
    param([AllowNull()]$Seconds)

    $value = 0.0
    if ($null -ne $Seconds -and [double]::TryParse(
        [string]$Seconds,
        [Globalization.NumberStyles]::Float,
        [Globalization.CultureInfo]::InvariantCulture,
        [ref]$value
    )) {
        return [TimeSpan]::FromSeconds([Math]::Max(0, $value)).ToString('d\.hh\:mm\:ss')
    }
    return '-'
}

function Add-ImportantEventLine {
    param(
        [string]$Line,
        [hashtable]$State
    )

    if ([string]::IsNullOrWhiteSpace($Line)) {
        return
    }
    try {
        $event = ConvertFrom-Json -InputObject $Line -ErrorAction Stop
        $name = [string](Get-StatusValue $event 'event' 'event')
        if ($name -match 'part_commit|heartbeat|progress') {
            return
        }
        $message = Get-FirstStatusValue -Status $event -Names @('warning', 'error', 'message')
        $level = [string](Get-StatusValue $event 'level' '')
        $important = $name -match 'warn|error|fail|cancel|complet|stage_transition|resume|start|publish|checkpoint|cleanup'
        if ($null -ne $message -or $level -match 'WARN|ERROR|CRITICAL' -or $important) {
            if ($null -eq $message) {
                $message = Get-StatusValue $event 'stage' '-'
            }
            $State.Events = @(('{0}: {1}' -f $name, $message)) + @($State.Events | Select-Object -First 4)
        }
    }
    catch {
        $State.Events = @("Unparsed event: $Line") + @($State.Events | Select-Object -First 4)
    }
}

function Get-LatestRunEvents {
    param([Parameter(Mandatory = $true)][string]$RunDirectory)

    $eventPath = Join-Path $RunDirectory 'events.jsonl'
    if (-not (Test-Path -LiteralPath $eventPath -PathType Leaf)) {
        return @()
    }
    $state = $script:EventStates[$eventPath]
    if ($null -eq $state) {
        $state = @{ Offset = 0L; Pending = ''; Events = @(); CreationTimeUtc = $null }
    }
    try {
        $share = [System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete
        $stream = [System.IO.File]::Open(
            $eventPath,
            [System.IO.FileMode]::Open,
            [System.IO.FileAccess]::Read,
            $share
        )
        try {
            if ($stream.Length -lt $state.Offset) {
                $state.Offset = 0L
                $state.Pending = ''
                $state.Events = @()
            }
            if ($null -ne $state.CreationTimeUtc -and
                (Get-Item -LiteralPath $eventPath).CreationTimeUtc -ne $state.CreationTimeUtc) {
                $state.Offset = 0L
                $state.Pending = ''
                $state.Events = @()
            }
            $state.CreationTimeUtc = (Get-Item -LiteralPath $eventPath).CreationTimeUtc
            [void]$stream.Seek([long]$state.Offset, [System.IO.SeekOrigin]::Begin)
            $reader = New-Object System.IO.StreamReader($stream, [System.Text.Encoding]::UTF8, $true)
            try {
                $chunk = $reader.ReadToEnd()
                $state.Offset = $stream.Position
            }
            finally {
                $reader.Dispose()
            }
        }
        finally {
            $stream.Dispose()
        }
        $combined = $state.Pending + $chunk
        $lastNewline = $combined.LastIndexOf("`n")
        if ($lastNewline -ge 0) {
            $completeText = $combined.Substring(0, $lastNewline)
            $state.Pending = $combined.Substring($lastNewline + 1)
            foreach ($line in ($completeText -split "`n")) {
                Add-ImportantEventLine -Line $line.TrimEnd("`r") -State $state
            }
        }
        else {
            $state.Pending = $combined
        }
        $script:EventStates[$eventPath] = $state
        return @($state.Events)
    }
    catch {
        $script:EventStates[$eventPath] = $state
        return @("Unable to read events: $($_.Exception.Message)") + @($state.Events | Select-Object -First 4)
    }
}

function Get-LiveSystemMetrics {
    param([Parameter(Mandatory = $true)][string]$RunDirectory)

    $freeDisk = $null
    $totalDisk = $null
    $driveRoot = [System.IO.Path]::GetPathRoot($RunDirectory)
    if (-not [string]::IsNullOrWhiteSpace($driveRoot)) {
        try {
            $drive = New-Object -TypeName System.IO.DriveInfo -ArgumentList $driveRoot
            $freeDisk = $drive.AvailableFreeSpace
            $totalDisk = $drive.TotalSize
        }
        catch {
            $freeDisk = $null
            $totalDisk = $null
        }
    }

    $availableRam = $null
    $totalRam = $null
    try {
        $operatingSystem = Get-CimInstance -ClassName Win32_OperatingSystem -ErrorAction Stop
        $availableRam = [double]$operatingSystem.FreePhysicalMemory * 1024
        $totalRam = [double]$operatingSystem.TotalVisibleMemorySize * 1024
    }
    catch {
        $availableRam = $null
        $totalRam = $null
    }
    $diskPercent = $null
    if ($null -ne $freeDisk -and $null -ne $totalDisk -and $totalDisk -gt 0) {
        $diskPercent = 100.0 * [double]$freeDisk / [double]$totalDisk
    }
    return [pscustomobject]@{
        FreeDiskBytes = $freeDisk
        TotalDiskBytes = $totalDisk
        FreeDiskPercent = $diskPercent
        AvailableRamBytes = $availableRam
        TotalRamBytes = $totalRam
    }
}

function Format-ReasonCounts {
    param([AllowNull()]$Counts)

    if ($null -eq $Counts) {
        return '-'
    }
    $values = @()
    if ($Counts -is [System.Collections.IDictionary]) {
        foreach ($key in $Counts.Keys) {
            $values += ('{0}={1}' -f $key, $Counts[$key])
        }
    }
    else {
        foreach ($property in $Counts.PSObject.Properties) {
            $values += ('{0}={1}' -f $property.Name, $property.Value)
        }
    }
    if ($values.Count -eq 0) {
        return '-'
    }
    return ($values -join ', ')
}

function Get-ProcessCpuPercent {
    param([AllowNull()]$Process)

    if ($null -eq $Process -or $null -eq $Process.CPU) {
        return '-'
    }
    $now = [datetime]::UtcNow
    $cpuSeconds = [double]$Process.CPU
    $percent = $null
    if ($script:ProcessSamples.ContainsKey([int]$Process.Id)) {
        $previous = $script:ProcessSamples[[int]$Process.Id]
        $wallSeconds = ($now - $previous.Time).TotalSeconds
        if ($wallSeconds -gt 0) {
            $percent = 100.0 * [Math]::Max(0, $cpuSeconds - $previous.Cpu) /
                $wallSeconds / [Math]::Max(1, [Environment]::ProcessorCount)
        }
    }
    $script:ProcessSamples[[int]$Process.Id] = [pscustomobject]@{ Time = $now; Cpu = $cpuSeconds }
    if ($null -eq $percent) {
        return 'sampling'
    }
    return '{0:N1}%' -f $percent
}

function Get-ResumeCommand {
    param(
        [Parameter(Mandatory = $true)][string]$RunId,
        [Parameter(Mandatory = $true)][string]$ConfigPath
    )

    $safeRunId = $RunId.Replace('"', '\"')
    $safeConfig = $ConfigPath.Replace('"', '\"')
    return ('dfoh resume --run-id "{0}" --config "{1}"' -f $safeRunId, $safeConfig)
}

function Get-DashboardLines {
    param(
        [Parameter(Mandatory = $true)]$Candidate,
        [AllowNull()]$Status,
        [AllowNull()]$StatusError,
        [AllowNull()]$ProcessInfo,
        [AllowNull()]$CheckpointSnapshot,
        [Parameter(Mandatory = $true)]$SystemMetrics,
        [int]$ThresholdSeconds,
        [string]$ConfigPath,
        [int]$RefreshSeconds
    )

    $now = [datetime]::UtcNow
    $statusName = ([string](Get-StatusValue $Status 'status' 'UNKNOWN')).ToUpperInvariant()
    $ageSeconds = Get-HeartbeatAgeSeconds -Status $Status -Now $now
    $process = Get-StatusValue $ProcessInfo 'Process'
    $liveness = Get-RunLiveness -Status $Status -ProcessInfo $ProcessInfo `
        -ThresholdSeconds $ThresholdSeconds -Now $now

    $heartbeat = Get-StatusValue $Status 'updated_at'
    $heartbeatAgeText = if ($null -ne $ageSeconds) {
        '{0:N0}s' -f $ageSeconds
    } else { 'unknown' }
    $startTime = Get-StatusValue $Candidate 'StartTime'
    if ($null -eq $startTime -and $null -ne $process) {
        try {
            $startTime = $process.StartTime.ToUniversalTime()
        }
        catch {
            Write-Verbose "Could not read process start time: $($_.Exception.Message)"
        }
    }
    $startText = if ($null -ne $startTime) {
        ([datetime]$startTime).ToString('yyyy-MM-dd HH:mm:ss') + ' UTC'
    } else { '-' }
    $heartbeatText = if ($null -ne $heartbeat) {
        [string]$heartbeat
    } else { '-' }

    $processed = Get-StatusValue $Status 'processed_elements'
    $processedText = if ($null -ne $processed) { [string]$processed } else { 'collecting...' }
    $exactTotal = Get-StatusValue $Status 'total_elements'
    $estimatedTotal = $null
    if ($null -eq $exactTotal) {
        $estimatedTotal = Get-StatusValue $Status 'estimated_total_elements'
    }
    $total = $exactTotal
    $estimated = $false
    if ($null -eq $total -and $null -ne $estimatedTotal) {
        $total = $estimatedTotal
        $estimated = $true
    }
    $percentage = $null
    if ($null -ne $processed -and $null -ne $total -and [double]$total -gt 0) {
        if (-not $estimated -and $null -ne (Get-StatusValue $Status 'percentage')) {
            $percentage = [double](Get-StatusValue $Status 'percentage')
        }
        else {
            $percentage = 100.0 * [double]$processed / [double]$total
        }
    }
    $barWidth = 30
    $bar = ('[{0}{1}]' -f ('-' * $barWidth), '')
    $percentageText = '-'
    if ($null -ne $percentage) {
        $safePercentage = [Math]::Max(0, [Math]::Min(100, $percentage))
        $filled = [int][Math]::Round($barWidth * $safePercentage / 100)
        $bar = '[{0}{1}]' -f ('#' * $filled), ('-' * ($barWidth - $filled))
        $percentageText = '{0:N1}%' -f $safePercentage
        if ($estimated) {
            $percentageText = 'ESTIMATED ' + $percentageText
        }
    }
    $totalText = if ($null -ne $total) {
        [string]$total + $(if ($estimated) { ' (ESTIMATED)' } else { '' })
    } else { 'unknown' }
    $currentRate = Get-StatusValue $Status 'elements_per_second'
    $elapsedSeconds = $null
    if ($null -ne $startTime) {
        $elapsedSeconds = [Math]::Max(0, ($now - ([datetime]$startTime).ToUniversalTime()).TotalSeconds)
    }
    if ($null -eq $elapsedSeconds) {
        $elapsedSeconds = Get-StatusValue $Status 'elapsed_stage_seconds'
    }
    $averageRate = $null
    if ($null -ne $processed -and $null -ne $elapsedSeconds -and [double]$elapsedSeconds -gt 0) {
        $averageRate = [double]$processed / [double]$elapsedSeconds
    }
    $remaining = $null
    $eta = $null
    $completion = '-'
    if ($null -ne $total -and $null -ne $processed) {
        $remaining = [Math]::Max(0, [double]$total - [double]$processed)
        $rateForEta = $currentRate
        if ($null -eq $rateForEta -or [double]$rateForEta -le 0) {
            $rateForEta = $averageRate
        }
        if ($null -ne $rateForEta -and [double]$rateForEta -gt 0) {
            $eta = $remaining / [double]$rateForEta
        }
        else {
            $eta = Get-StatusValue $Status 'eta_seconds'
        }
        if ($null -ne $eta) {
            $completion = $now.AddSeconds([double]$eta).ToString('yyyy-MM-dd HH:mm:ss') + ' UTC'
        }
    }
    $etaText = if ($null -ne $eta) { Format-Elapsed $eta } else { '-' }
    if ($estimated -and $null -ne $eta) {
        $etaText = 'ESTIMATED ' + $etaText
    }

    $checkpoint = Get-StatusValue $CheckpointSnapshot 'Data'
    $checkpointAge = '-'
    if ($null -ne $CheckpointSnapshot) {
        $checkpointAge = (Format-Elapsed (([datetime]::UtcNow - $CheckpointSnapshot.LastWriteTimeUtc).TotalSeconds)) + ' ago'
    }
    $metrics = Get-StatusValue $checkpoint 'metrics'
    $rejectionCounts = Get-FirstStatusValue -Status $Status -Names @('rejection_counts_by_reason', 'rejected_by_reason')
    if ($null -eq $rejectionCounts) {
        $rejectionCounts = Get-StatusValue $metrics 'rejection_counts_by_reason'
    }
    $parts = @(Get-StatusValue $checkpoint 'parts' @())
    $stagingBytes = Get-FirstStatusValue -Status $Status -Names @('staging_bytes', 'checkpoint_bytes')
    if ($null -eq $stagingBytes -and $parts.Count -gt 0) {
        $stagingBytes = 0
        foreach ($part in $parts) {
            $stagingBytes += [double](Get-StatusValue $part 'size_bytes' 0)
        }
    }
    $committed = Get-FirstStatusValue -Status $Status -Names @('committed_part', 'committed_batch')
    if ($null -eq $committed) {
        $committed = Get-StatusValue $checkpoint 'last_committed_batch' '-'
    }
    $offset = Get-FirstStatusValue -Status $checkpoint -Names @(
        'processed_element_offset', 'last_committed_element_offset', 'committed_element_offset'
    )
    if ($null -eq $offset) {
        $offset = Get-FirstStatusValue -Status $Status -Names @(
            'last_committed_element_offset', 'processed_element_offset'
        ) -Default '-'
    }
    $resumableBatch = $null
    $lastBatch = Get-StatusValue $checkpoint 'last_committed_batch'
    if ($null -ne $lastBatch) {
        $resumableBatch = [int]$lastBatch + 1
    }
    $resumeReady = $null -ne $checkpoint -and
        ($statusName -in @('CANCELLED', 'FAILED') -or $liveness -eq 'STALE')
    $resumeText = '-'
    if ($statusName -in @('CANCELLED', 'FAILED') -or $liveness -eq 'STALE') {
        $resumeText = Get-ResumeCommand -RunId $Candidate.RunId -ConfigPath $ConfigPath
    }

    $ipv4 = Get-FirstStatusValue -Status $Status -Names @(
        'ipv4_elements', 'ipv4_count', 'ipv4_elements_processed'
    )
    $filtered = Get-FirstStatusValue -Status $Status -Names @(
        'filtered_elements', 'filtered_ipv4_elements', 'filtered_count'
    )
    $edgeCount = Get-FirstStatusValue -Status $Status -Names @(
        'compact_edge_count', 'edge_count', 'unique_edges', 'edge_rows', 'edges_written'
    )
    if ($null -eq $edgeCount) {
        $edgeCount = Get-FirstStatusValue -Status $metrics -Names @(
            'compact_edge_count', 'edge_count', 'unique_edges', 'edge_rows', 'edges_written'
        )
    }
    $pathCount = Get-FirstStatusValue -Status $Status -Names @(
        'compact_path_count', 'path_count', 'unique_paths', 'path_rows', 'paths_written'
    )
    if ($null -eq $pathCount) {
        $pathCount = Get-FirstStatusValue -Status $metrics -Names @(
            'compact_path_count', 'path_count', 'unique_paths', 'path_rows', 'paths_written'
        )
    }
    $diskReserve = Get-FirstStatusValue -Status $Status -Names @(
        'configured_disk_reserve_bytes', 'disk_reserve_bytes', 'min_free_disk_bytes', 'reserve_bytes'
    )
    if ($null -eq $diskReserve) {
        $diskReserve = Get-FirstStatusValue -Status $checkpoint -Names @(
            'configured_disk_reserve_bytes', 'disk_reserve_bytes', 'min_free_disk_bytes', 'reserve_bytes'
        )
    }
    $spillBytes = Get-FirstStatusValue -Status $Status -Names @(
        'duckdb_spill_bytes', 'spill_bytes', 'peak_spill_bytes', 'peak_merge_spill_bytes'
    )
    if ($null -eq $spillBytes) {
        $spillBytes = Get-FirstStatusValue -Status $metrics -Names @(
            'duckdb_spill_bytes', 'spill_bytes', 'peak_spill_bytes', 'peak_merge_spill_bytes'
        )
    }
    $events = @(Get-LatestRunEvents -RunDirectory $Candidate.Directory)

    $processText = if ($null -ne $process) { 'found' } else { 'unavailable' }
    $processStartText = '-'
    $rss = Get-StatusValue $Status 'process_rss_bytes'
    $peakRss = Get-FirstStatusValue -Status $Status -Names @('process_peak_rss_bytes', 'peak_rss_bytes')
    $cpuText = Get-StatusValue $Status 'process_cpu_percent' '-'
    if ($null -ne $process) {
        $processIdText = 'found'
        try {
            $processIdText = [string]$process.Id
        }
        catch {
            Write-Verbose "Could not read the process ID: $($_.Exception.Message)"
        }
        $processText = '{0} ({1})' -f $processIdText, (Get-StatusValue $ProcessInfo 'Source' 'PID')
        try {
            $processStartText = $process.StartTime.ToUniversalTime().ToString('yyyy-MM-dd HH:mm:ss') + ' UTC'
        }
        catch {
            Write-Verbose "Could not read process start time: $($_.Exception.Message)"
        }
        try {
            $rss = $process.WorkingSet64
        }
        catch {
            Write-Verbose "Could not read process RSS: $($_.Exception.Message)"
        }
        try {
            $peakRss = $process.PeakWorkingSet64
        }
        catch {
            Write-Verbose "Could not read process peak RSS: $($_.Exception.Message)"
        }
        try {
            $cpuText = Get-ProcessCpuPercent -Process $process
        }
        catch {
            Write-Verbose "Could not read process CPU usage: $($_.Exception.Message)"
        }
    }
    $memoryText = '{0} / {1} available' -f `
        (Format-ByteCount (Get-FirstStatusValue -Status $SystemMetrics -Names @('AvailableRamBytes') -Default `
            (Get-StatusValue $Status 'available_ram_bytes'))), `
        (Format-ByteCount $SystemMetrics.TotalRamBytes)
    $diskText = '{0} / {1} free ({2}) | reserve {3}' -f `
        (Format-ByteCount (Get-FirstStatusValue -Status $SystemMetrics -Names @('FreeDiskBytes') -Default `
            (Get-StatusValue $Status 'free_disk_bytes'))), `
        (Format-ByteCount $SystemMetrics.TotalDiskBytes), `
        $(if ($null -ne $SystemMetrics.FreeDiskPercent) {
            '{0:N1}%' -f $SystemMetrics.FreeDiskPercent
        } else { '-' }), (Format-ByteCount $diskReserve)
    $resourceWarnings = @()
    $availableRam = Get-FirstStatusValue -Status $SystemMetrics -Names @('AvailableRamBytes') -Default `
        (Get-StatusValue $Status 'available_ram_bytes')
    $freeDisk = Get-FirstStatusValue -Status $SystemMetrics -Names @('FreeDiskBytes') -Default `
        (Get-StatusValue $Status 'free_disk_bytes')
    if ($null -ne $availableRam -and [double]$availableRam -lt 1GB) {
        $resourceWarnings += 'available RAM below 1 GiB'
    }
    if ($null -ne $freeDisk -and $null -ne $diskReserve -and [double]$freeDisk -lt [double]$diskReserve) {
        $resourceWarnings += 'free disk below configured reserve'
    }
    $resourceWarningText = if ($resourceWarnings.Count -gt 0) {
        'WARNING: ' + ($resourceWarnings -join '; ')
    } else { '-' }
    $progressSummary = '{0} / {1} | {2}' -f $processedText, $totalText, $percentageText
    $rateText = 'current {0}/s | average {1}/s' -f `
        $(if ($null -ne $currentRate) { '{0:N1}' -f [double]$currentRate } else { '-' }), `
        $(if ($null -ne $averageRate) { '{0:N1}' -f [double]$averageRate } else { '-' })
    $timeText = 'elapsed {0} | ETA {1} | completion {2}' -f `
        $(if ($null -ne $elapsedSeconds) { Format-Elapsed $elapsedSeconds } else { '-' }), $etaText, $completion
    $resumeReadyText = if ($resumeReady) { 'READY' } elseif ($null -ne $checkpoint) { 'checkpoint available' } else { 'not available' }
    $eventsText = @('-')
    if ($events.Count -gt 0) {
        $eventsText = @($events | ForEach-Object { [string]$_ })
    }
    while ($eventsText.Count -lt 5) {
        $eventsText += '-'
    }
    if ($eventsText.Count -gt 5) {
        $eventsText = @($eventsText | Select-Object -First 5)
    }
    $errorText = if ($StatusError) { "Status read: $StatusError" } else { '' }
    $resumeCommandLines = @()
    if ($resumeText.Length -eq 0) {
        $resumeCommandLines = @('-')
    }
    else {
        for ($offsetInCommand = 0; $offsetInCommand -lt $resumeText.Length; $offsetInCommand += 72) {
            $length = [Math]::Min(72, $resumeText.Length - $offsetInCommand)
            $resumeCommandLines += $resumeText.Substring($offsetInCommand, $length)
        }
    }
    $resumeCommandRows = @($resumeCommandLines | ForEach-Object { '    ' + $_ })

    $lines = @(
        'RUN',
        ('  {0} | status {1} | liveness {2}' -f $Candidate.RunId, $statusName, $liveness),
        ('  stage {0} | source {1}' -f (Get-StatusValue $Status 'stage' '-'), (Get-StatusValue $Status 'source_file' '-')),
        ('  started {0} | heartbeat {1} | age {2}' -f $startText, $heartbeatText, $heartbeatAgeText),
        'PROGRESS',
        ('  processed {0} | total {1}' -f $processedText, $totalText),
        ('  {0} {1}' -f $bar, $percentageText),
        ('  {0}' -f $rateText),
        ('  {0}' -f $timeText),
        ('  remaining {0} | committed batch/part {1}' -f $(if ($null -ne $remaining) { $remaining } else { '-' }), $committed),
        'DATA',
        ('  IPv4 {0} | filtered {1} | accepted {2} | rejected {3}' -f `
            $(if ($null -ne $ipv4) { $ipv4 } else { '-' }), `
            $(if ($null -ne $filtered) { $filtered } else { '-' }), `
            (Get-StatusValue $Status 'accepted' '-'), (Get-StatusValue $Status 'rejected' '-')),
        ('  rejection counts: {0}' -f (Format-ReasonCounts $rejectionCounts)),
        ('  compact edges {0} | paths {1}' -f `
            $(if ($null -ne $edgeCount) { $edgeCount } else { '-' }), `
            $(if ($null -ne $pathCount) { $pathCount } else { '-' })),
        ('  output {0} | staging/checkpoint {1}' -f `
            (Format-ByteCount (Get-StatusValue $Status 'output_bytes')), (Format-ByteCount $stagingBytes)),
        'RESOURCES',
        ('  PID {0} | RSS {1} | peak RSS {2} | CPU {3}' -f `
            $processText, (Format-ByteCount $rss), (Format-ByteCount $peakRss), $cpuText),
        ('  RAM {0}' -f $memoryText),
        ('  disk {0}' -f $diskText),
        ('  {0}' -f $resourceWarningText),
        ('  DuckDB spill {0}' -f (Format-ByteCount $spillBytes)),
        ('  process start {0}' -f $processStartText),
        'RECOVERY',
        ('  committed offset {0} | resumable batch {1} | checkpoint age {2}' -f `
            $offset, $(if ($null -ne $resumableBatch) { $resumableBatch } else { '-' }), $checkpointAge),
        ('  resume readiness: {0}' -f $resumeReadyText),
        '  resume command:'
    ) + $resumeCommandRows + @(
        'EVENTS (latest warnings/errors/important events)',
        ('  {0}' -f $eventsText[0]),
        ('  {0}' -f $eventsText[1]),
        ('  {0}' -f $eventsText[2]),
        ('  {0}' -f $eventsText[3]),
        ('  {0}' -f $eventsText[4]),
        ('Refresh {0}s | Ctrl+C stops the watcher. {1}' -f $RefreshSeconds, $errorText)
    )
    $compactLines = @(
        ('RUN | {0} | {1} | {2}' -f $Candidate.RunId, $statusName, $liveness),
        ('  {0} | {1} | started {2}' -f (Get-StatusValue $Status 'stage' '-'), (Get-StatusValue $Status 'source_file' '-'), $startText),
        ('  heartbeat {0} | age {1}' -f $heartbeatText, $heartbeatAgeText),
        ('PROGRESS | {0}' -f $progressSummary),
        ('  {0} {1}' -f $bar, $percentageText),
        ('  {0} | {1}' -f $rateText, $timeText),
        ('  remaining {0} | committed {1}' -f $(if ($null -ne $remaining) { $remaining } else { '-' }), $committed),
        ('DATA | IPv4 {0} | filtered {1} | accepted {2} | rejected {3}' -f `
            $(if ($null -ne $ipv4) { $ipv4 } else { '-' }), `
            $(if ($null -ne $filtered) { $filtered } else { '-' }), `
            (Get-StatusValue $Status 'accepted' '-'), (Get-StatusValue $Status 'rejected' '-')),
        ('  rejection counts: {0}' -f (Format-ReasonCounts $rejectionCounts)),
        ('  edges {0} | paths {1} | output {2} | staging {3}' -f `
            $(if ($null -ne $edgeCount) { $edgeCount } else { '-' }), `
            $(if ($null -ne $pathCount) { $pathCount } else { '-' }), `
            (Format-ByteCount (Get-StatusValue $Status 'output_bytes')), (Format-ByteCount $stagingBytes)),
        ('RESOURCES | PID {0} | RSS {1} | peak {2} | CPU {3} | started {4}' -f `
            $processText, (Format-ByteCount $rss), (Format-ByteCount $peakRss), $cpuText, $processStartText),
        ('  RAM {0} | disk {1} | spill {2} | {3}' -f `
            $memoryText, $diskText, (Format-ByteCount $spillBytes), $resourceWarningText),
        ('RECOVERY | offset {0} | batch {1} | checkpoint {2} | {3}' -f `
            $offset, $(if ($null -ne $resumableBatch) { $resumableBatch } else { '-' }), $checkpointAge, $resumeReadyText),
        '  resume:'
    ) + $resumeCommandRows + @(
        'EVENTS (latest important events)',
        ('  {0}' -f $eventsText[0]),
        ('  {0}' -f $eventsText[1]),
        ('  {0}' -f $eventsText[2]),
        ('  {0}' -f $eventsText[3]),
        ('  {0}' -f $eventsText[4]),
        ('Refresh {0}s | Ctrl+C stops the watcher. {1}' -f $RefreshSeconds, $errorText)
    )
    return [pscustomobject]@{ Full = $lines; Compact = $compactLines }
}

function Get-ConsolePosition {
    return [pscustomobject]@{
        Left = [Console]::CursorLeft
        Top = [Console]::CursorTop
    }
}

function Get-ConsoleDimensions {
    return [pscustomobject]@{
        WindowWidth = [Console]::WindowWidth
        WindowLeft = [Console]::WindowLeft
        BufferHeight = [Console]::BufferHeight
    }
}

function Set-ConsolePosition {
    param([int]$Left, [int]$Top)
    [Console]::SetCursorPosition($Left, $Top)
}

function Get-ConsoleCursorVisible {
    return [Console]::CursorVisible
}

function Set-ConsoleCursorVisible {
    param([bool]$Visible)
    [Console]::CursorVisible = $Visible
}

function Initialize-Dashboard {
    param([int]$LineCount)

    $state = @{
        Mode = 'Append'
        OriginalCursorVisible = $null
        OriginalPosition = $null
        CursorHidden = $false
        OriginTop = 0
        OriginLeft = 0
        Width = 0
        WindowWidth = 0
        WindowLeft = 0
        BufferHeight = 0
        LineCount = $LineCount
        PreviousFrameCount = 0
        PositionCaptured = $false
    }
    try {
        $state.OriginalCursorVisible = Get-ConsoleCursorVisible
        $state.OriginalPosition = Get-ConsolePosition
        $state.PositionCaptured = $true
        if ([Console]::IsOutputRedirected) {
            throw 'Console output is redirected.'
        }
        $dimensions = Get-ConsoleDimensions
        $top = $state.OriginalPosition.Top
        $left = $state.OriginalPosition.Left
        $visibleRight = $dimensions.WindowLeft + $dimensions.WindowWidth
        $availableWidth = $visibleRight - $left
        if ($availableWidth -lt 20 -or ($top + $LineCount) -ge $dimensions.BufferHeight) {
            throw 'Dashboard does not fit in the console window.'
        }
        Set-ConsoleCursorVisible -Visible $false
        $state.CursorHidden = $true
        $state.Mode = 'Cursor'
        $state.OriginTop = $top
        $state.OriginLeft = $left
        $state.Width = $availableWidth
        $state.WindowWidth = $dimensions.WindowWidth
        $state.WindowLeft = $dimensions.WindowLeft
        $state.BufferHeight = $dimensions.BufferHeight
    }
    catch {
        $state.Mode = 'Append'
    }
    $script:Dashboard = $state
}

function Format-DashboardLine {
    param(
        [AllowNull()][string]$Text,
        [Parameter(Mandatory = $true)][int]$Width
    )

    if ($Width -lt 1) {
        return ''
    }
    $line = [string]$Text
    if ($line.Length -gt $Width) {
        $line = $line.Substring(0, $Width)
    }
    return $line.PadRight($Width)
}

function Write-AppendDashboard {
    param([string[]]$Lines)

    Write-Host 'RIB run watcher - append-only compact mode'
    foreach ($line in $Lines) {
        Write-Host $line
    }
}

function Write-ConsoleLine {
    param([string]$Text)
    [Console]::Write($Text)
}

function Write-DashboardFrame {
    param(
        [string[]]$Lines,
        [string[]]$CompactLines
    )

    if ($null -eq $script:Dashboard) {
        Initialize-Dashboard -LineCount $Lines.Count
    }
    if ($script:Dashboard.Mode -eq 'Cursor') {
        try {
            $dimensions = Get-ConsoleDimensions
            $currentWidth = $dimensions.WindowLeft + $dimensions.WindowWidth - $script:Dashboard.OriginLeft
            if ($currentWidth -lt $script:Dashboard.Width -or
                $dimensions.WindowWidth -ne $script:Dashboard.WindowWidth -or
                $dimensions.WindowLeft -ne $script:Dashboard.WindowLeft -or
                $dimensions.BufferHeight -ne $script:Dashboard.BufferHeight) {
                throw 'Console dimensions changed.'
            }
            $frameCount = [Math]::Max($script:Dashboard.PreviousFrameCount, $Lines.Count)
            if (($script:Dashboard.OriginTop + $frameCount) -ge $dimensions.BufferHeight) {
                throw 'Dashboard no longer fits in the console buffer.'
            }
            for ($index = 0; $index -lt $frameCount; $index++) {
                Set-ConsolePosition -Left $script:Dashboard.OriginLeft `
                    -Top ($script:Dashboard.OriginTop + $index)
                $line = if ($index -lt $Lines.Count) { $Lines[$index] } else { '' }
                Write-ConsoleLine (Format-DashboardLine -Text $line -Width $script:Dashboard.Width)
            }
            Set-ConsolePosition -Left $script:Dashboard.OriginLeft -Top $script:Dashboard.OriginTop
            $script:Dashboard.PreviousFrameCount = $frameCount
            $script:Dashboard.LineCount = $frameCount
            return
        }
        catch {
            try {
                Set-ConsolePosition -Left $script:Dashboard.OriginLeft -Top $script:Dashboard.OriginTop
            }
            catch {
                Write-Verbose "Could not return to dashboard origin before compact fallback: $($_.Exception.Message)"
            }
            if ($script:Dashboard.CursorHidden -and $null -ne $script:Dashboard.OriginalCursorVisible) {
                try {
                    Set-ConsoleCursorVisible -Visible ([bool]$script:Dashboard.OriginalCursorVisible)
                    $script:Dashboard.CursorHidden = $false
                }
                catch {
                    Write-Verbose "Could not restore cursor before compact fallback: $($_.Exception.Message)"
                }
            }
            $script:Dashboard.Mode = 'Append'
        }
    }
    Write-AppendDashboard -Lines $CompactLines
}

function Restore-DashboardConsole {
    if ($null -eq $script:Dashboard) {
        return
    }
    if ($script:Dashboard.CursorHidden -and $null -ne $script:Dashboard.OriginalCursorVisible) {
        try {
            Set-ConsoleCursorVisible -Visible ([bool]$script:Dashboard.OriginalCursorVisible)
        }
        catch {
            Write-Verbose "Could not restore console cursor visibility: $($_.Exception.Message)"
        }
    }
    if ($script:Dashboard.PositionCaptured -and $null -ne $script:Dashboard.OriginalPosition) {
        try {
            Set-ConsolePosition -Left $script:Dashboard.OriginalPosition.Left `
                -Top $script:Dashboard.OriginalPosition.Top
        }
        catch {
            Write-Verbose "Could not restore console cursor position: $($_.Exception.Message)"
        }
    }
    $script:Dashboard = $null
}

function Show-RunSnapshot {
    param(
        [Parameter(Mandatory = $true)]$Candidate,
        [int]$RequestedProcessId,
        [Parameter(Mandatory = $true)][string]$RepositoryRoot,
        [int]$ThresholdSeconds,
        [int]$IntervalSeconds,
        [switch]$UseCompact
    )

    $status = $null
    $statusError = $null
    $statusPath = Join-Path $Candidate.Directory 'run_status.json'
    try {
        $status = Read-RunStatus -Path $statusPath
    }
    catch {
        $statusError = $_.Exception.Message
    }
    $processInfo = Find-RunProcess -Status $status -SelectedRunId $Candidate.RunId `
        -RequestedProcessId $RequestedProcessId -ExecutionProcessId $Candidate.ExecutionProcessId
    $checkpoint = Get-CheckpointSnapshot -CheckpointPaths $Candidate.CheckpointPaths
    $systemMetrics = Get-LiveSystemMetrics -RunDirectory $Candidate.Directory
    $views = Get-DashboardLines -Candidate $Candidate -Status $status -StatusError $statusError `
        -ProcessInfo $processInfo -CheckpointSnapshot $checkpoint -SystemMetrics $systemMetrics `
        -ThresholdSeconds $ThresholdSeconds -ConfigPath $Candidate.ConfigPath -RefreshSeconds $IntervalSeconds
    $frameLines = $views.Full
    if ($UseCompact) {
        $frameLines = $views.Compact
    }
    Write-DashboardFrame -Lines $frameLines -CompactLines $views.Compact
}

function Invoke-RibRunWatcher {
    param(
        [string]$RequestedRunId,
        [string]$RequestedDirectory,
        [int]$IntervalSeconds,
        [int]$ThresholdSeconds,
        [int]$RequestedProcessId,
        [switch]$KeepScreen,
        [switch]$DisableAnsi,
        [switch]$UseCompact
    )

    $processedRoot = Join-Path $RepoRoot 'data\processed\rib-compact-full'
    $candidate = Get-SelectedRun -RequestedRunId $RequestedRunId `
        -RequestedDirectory $RequestedDirectory -ProcessedRoot $processedRoot `
        -ThresholdSeconds $ThresholdSeconds
    $candidate | Add-Member -NotePropertyName CheckpointPaths -NotePropertyValue @(
        Find-CheckpointPaths -RunDirectory $candidate.Directory -SelectedRunId $candidate.RunId `
            -RepositoryRoot $RepoRoot
    ) -Force
    $metadata = Get-RunMetadata -Candidate $candidate -Status $candidate.Status -RepositoryRoot $RepoRoot
    $candidate | Add-Member -NotePropertyName StartTime -NotePropertyValue $metadata.StartTime -Force
    $candidate | Add-Member -NotePropertyName ConfigPath -NotePropertyValue $metadata.ConfigPath -Force
    $candidate | Add-Member -NotePropertyName ExecutionProcessId `
        -NotePropertyValue $metadata.ExecutionProcessId -Force

    try {
        while ($true) {
            Show-RunSnapshot -Candidate $candidate -RequestedProcessId $RequestedProcessId `
                -RepositoryRoot $RepoRoot -ThresholdSeconds $ThresholdSeconds `
                -IntervalSeconds $IntervalSeconds -UseCompact:$UseCompact
            Start-Sleep -Seconds $IntervalSeconds
        }
    }
    finally {
        Restore-DashboardConsole
    }
}

if (-not $script:WatcherWasDotSourced) {
    Invoke-RibRunWatcher -RequestedRunId $RunId -RequestedDirectory $RunDirectory `
        -IntervalSeconds $RefreshSeconds -ThresholdSeconds $StaleSeconds `
        -RequestedProcessId $ProcessId -KeepScreen:$NoClear -DisableAnsi:$NoAnsi -UseCompact:$Compact
}
