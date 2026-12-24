$watcherPath = Join-Path (Split-Path $PSScriptRoot -Parent) 'scripts\RIB_run_watcher.ps1'
. $watcherPath

Describe 'RIB run watcher helpers' {
    It 'discovers the repository root from the script location' {
        $RepoRoot | Should Be (Split-Path (Split-Path $watcherPath -Parent) -Parent)
    }

    It 'automatically selects the only RUNNING run' {
        $finishedId = [guid]::NewGuid().ToString()
        $activeId = [guid]::NewGuid().ToString()
        $temporaryRoot = [System.IO.Path]::GetTempPath()
        $runs = @(
            New-RunCandidate -Directory (Join-Path $temporaryRoot $finishedId) -Status @{
                run_id = $finishedId; status = 'COMPLETE'
            }
            New-RunCandidate -Directory (Join-Path $temporaryRoot $activeId) -Status @{
                run_id = $activeId; status = 'RUNNING'
            }
        )

        (Select-RunCandidate -Candidates $runs).RunId | Should Be $activeId
    }

    It 'uses the numbered menu when multiple runs need a choice' {
        $firstId = [guid]::NewGuid().ToString()
        $secondId = [guid]::NewGuid().ToString()
        $temporaryRoot = [System.IO.Path]::GetTempPath()
        $now = [datetime]::UtcNow
        $runs = @(
            New-RunCandidate -Directory (Join-Path $temporaryRoot $firstId) -Status @{
                run_id = $firstId; status = 'RUNNING'; updated_at = $now.AddMinutes(-2).ToString('o')
            }
            New-RunCandidate -Directory (Join-Path $temporaryRoot $secondId) -Status @{
                run_id = $secondId; status = 'RUNNING'; updated_at = $now.ToString('o')
            }
        )
        $choice = { param($prompt) '1' }

        (Select-RunCandidate -Candidates $runs -ReadChoice $choice).RunId | Should Be $secondId
    }

    It 'keeps a fresh heartbeat active when process lookup is unavailable' {
        $now = [datetime]::UtcNow
        $status = @{ status = 'RUNNING'; updated_at = $now.AddSeconds(-10).ToString('o') }
        $processInfo = [pscustomobject]@{ Process = $null; LookupAvailable = $false }

        (Get-RunLiveness -Status $status -ProcessInfo $processInfo -Now $now) |
            Should Be 'PID unavailable | heartbeat ACTIVE'
    }

    It 'marks an old heartbeat stale when process lookup finds no process' {
        $now = [datetime]::UtcNow
        $status = @{ status = 'RUNNING'; updated_at = $now.AddSeconds(-31).ToString('o') }
        $processInfo = [pscustomobject]@{ Process = $null; LookupAvailable = $true }

        (Get-RunLiveness -Status $status -ProcessInfo $processInfo -Now $now) | Should Be 'STALE'
    }

    It 'pads each dashboard line to erase the prior line contents' {
        $line = Format-DashboardLine -Text 'short' -Width 12

        $line.Length | Should Be 12
        $line | Should Be 'short       '
    }

    It 'safely defaults null and missing status fields' {
        (Get-StatusValue -Status $null -Name 'status' -Default 'UNKNOWN') | Should Be 'UNKNOWN'
        (Get-StatusValue -Status @{ status = $null } -Name 'status' -Default 'UNKNOWN') | Should Be 'UNKNOWN'
        (Get-StatusValue -Status ([pscustomobject]@{}) -Name 'status' -Default 'UNKNOWN') | Should Be 'UNKNOWN'
        $processInfo = [pscustomobject]@{ Process = $null; LookupAvailable = $true }
        (Get-RunLiveness -Status ([pscustomobject]@{}) -ProcessInfo $processInfo) |
            Should Be 'PROCESS STOPPED'
    }

    It 'prefers process_id from run_status.json for process lookup' {
        Mock Get-Process { [pscustomobject]@{ Id = 4242 } }

        $result = Find-RunProcess -Status @{ process_id = 4242 } `
            -SelectedRunId 'synthetic-run' -RequestedProcessId 5151

        $result.Process.Id | Should Be 4242
        $result.Source | Should Be 'run_status.json'
        Assert-MockCalled Get-Process -Times 1 -ParameterFilter { $Id -eq 4242 }
    }

    It 'overwrites and clears the previous frame when the new frame is shorter' {
        $script:WrittenFrameLines = @()
        $script:FramePositions = @()
        function Get-ConsoleDimensions {
            [pscustomobject]@{ WindowWidth = 80; WindowLeft = 0; BufferHeight = 100 }
        }
        function Set-ConsolePosition {
            param([int]$Left, [int]$Top)
            $script:FramePositions += "$Left,$Top"
        }
        function Write-ConsoleLine {
            param([string]$Text)
            $script:WrittenFrameLines += $Text
        }
        $script:Dashboard = @{
            Mode = 'Cursor'
            OriginLeft = 0
            OriginTop = 10
            Width = 12
            WindowWidth = 80
            WindowLeft = 0
            BufferHeight = 100
            LineCount = 4
            PreviousFrameCount = 4
        }

        Write-DashboardFrame -Lines @('short') -CompactLines @('short')

        $script:WrittenFrameLines.Count | Should Be 4
        $script:WrittenFrameLines[0] | Should Be 'short       '
        $script:WrittenFrameLines[1] | Should Be '            '
        $script:FramePositions[-1] | Should Be '0,10'
        $script:Dashboard.PreviousFrameCount | Should Be 4
    }

    It 'restores cursor visibility when dashboard rendering fails' {
        $script:RestoredCursor = $null
        $script:RestoredPosition = $null
        function Set-ConsoleCursorVisible {
            param([bool]$Visible)
            $script:RestoredCursor = $Visible
        }
        function Set-ConsolePosition {
            param([int]$Left, [int]$Top)
            $script:RestoredPosition = "$Left,$Top"
        }
        $script:Dashboard = @{
            CursorHidden = $true
            OriginalCursorVisible = $true
            OriginalPosition = [pscustomobject]@{ Left = 7; Top = 9 }
            PositionCaptured = $true
            Mode = 'Append'
        }

        { try { throw 'injected dashboard error' } finally { Restore-DashboardConsole } } |
            Should Throw 'injected dashboard error'
        $script:RestoredCursor | Should Be $true
        $script:RestoredPosition | Should Be '7,9'
    }
}
