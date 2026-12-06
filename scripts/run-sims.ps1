#Requires -Version 5.1
<#
.SYNOPSIS
    Starts (or stops) the three exchange simulators used by the Aggregator.

.DESCRIPTION
    start (default): builds the solution ONCE, then launches three Simulator
    processes straight from the built dll - so the recorded PID is the real
    simulator process, not a `dotnet run` wrapper:
        alpha -> 9001, beta -> 9002, gamma -> 9003
    Each PID is appended to scripts/sims.pids; output goes to scripts/logs/.

    stop: kills every PID listed in scripts/sims.pids and removes the file.

.EXAMPLE
    ./scripts/run-sims.ps1

.EXAMPLE
    ./scripts/run-sims.ps1 -Stop
    ./scripts/run-sims.ps1 stop
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet('start', 'stop')]
    [string]$Command = 'start',

    [switch]$Stop,

    [string]$Configuration = 'Debug',

    [ValidateRange(1, 1000000)]
    [int]$Rate = 300,

    # Prints the commands it would run without building or launching anything.
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
$solution = Join-Path $root 'QuoteAggregator.slnx'
$pidFile = Join-Path $PSScriptRoot 'sims.pids'
$logDir = Join-Path $PSScriptRoot 'logs'

$feeds = @(
    [pscustomobject]@{ Format = 'alpha'; Port = 9001 }
    [pscustomobject]@{ Format = 'beta'; Port = 9002 }
    [pscustomobject]@{ Format = 'gamma'; Port = 9003 }
)

function Resolve-SimulatorDll {
    $binRoot = Join-Path $root "src/Simulator/bin/$Configuration"
    if (-not (Test-Path -LiteralPath $binRoot)) {
        throw "Simulator output not found: $binRoot. Build the solution first."
    }

    $dll = Get-ChildItem -LiteralPath $binRoot -Filter 'Simulator.dll' -File -Recurse |
        Sort-Object -Property LastWriteTimeUtc -Descending |
        Select-Object -First 1

    if (-not $dll) {
        throw "Simulator.dll not found under $binRoot. Build the solution first."
    }

    return $dll.FullName
}

function Stop-Simulators {
    if (-not (Test-Path -LiteralPath $pidFile)) {
        Write-Host "No simulators to stop ($pidFile not found)."
        return
    }

    $pids = Get-Content -LiteralPath $pidFile | Where-Object { $_.Trim() -match '^\d+$' }
    if (-not $pids) {
        Write-Host "$pidFile contains no PIDs; removing it."
        Remove-Item -LiteralPath $pidFile -Force
        return
    }

    foreach ($line in $pids) {
        $processId = [int]$line.Trim()
        $process = Get-Process -Id $processId -ErrorAction SilentlyContinue
        if (-not $process) {
            Write-Host "PID $processId is no longer running."
            continue
        }

        # Simulators keep no state worth draining, so a forced stop is fine.
        try {
            Stop-Process -Id $processId -Force -ErrorAction Stop
            Write-Host "Stopped PID $processId ($($process.ProcessName))."
        }
        catch {
            Write-Host "Failed to stop PID ${processId}: $($_.Exception.Message)"
        }
    }

    Remove-Item -LiteralPath $pidFile -Force
}

function Start-Simulators {
    if (Test-Path -LiteralPath $pidFile) {
        Write-Host "Stopping previously started simulators ($pidFile)."
        Stop-Simulators
    }

    if (-not $DryRun) {
        Write-Host "Building solution ($Configuration) ..."
        dotnet build $solution -c $Configuration -v q --nologo
        if ($LASTEXITCODE -ne 0) {
            throw "dotnet build failed with exit code $LASTEXITCODE."
        }

        New-Item -ItemType Directory -Path $logDir -Force | Out-Null
    }

    $dll = Resolve-SimulatorDll
    $dotnetCommand = Get-Command -Name 'dotnet' -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    if (-not $dotnetCommand) {
        throw "'dotnet' was not found on PATH."
    }

    $dotnet = $dotnetCommand.Source

    try {
        foreach ($feed in $feeds) {
            $simArgs = @($dll, '--format', $feed.Format, '--port', $feed.Port.ToString(), '--rate', $Rate.ToString())

            if ($DryRun) {
                Write-Host "dotnet $($simArgs -join ' ')  # dry run"
                continue
            }

            $process = Start-Process -FilePath $dotnet `
                -ArgumentList $simArgs `
                -PassThru `
                -RedirectStandardOutput (Join-Path $logDir "$($feed.Format).out.log") `
                -RedirectStandardError (Join-Path $logDir "$($feed.Format).err.log")
            Add-Content -LiteralPath $pidFile -Value $process.Id
            Write-Host "Started $($feed.Format) on port $($feed.Port) (PID $($process.Id))"
        }
    }
    catch {
        Write-Host "Launching simulators failed, stopping the ones already started: $($_.Exception.Message)"
        if (-not $DryRun) {
            Stop-Simulators
        }

        throw
    }

    if ($DryRun) {
        Write-Host "Dry run: nothing was built or started."
        return
    }

    Write-Host "PIDs recorded in $pidFile"
    Write-Host "Logs: $logDir"
    Write-Host "Stop with: ./scripts/run-sims.ps1 -Stop"
}

if ($Stop -or $Command -eq 'stop') {
    Stop-Simulators
    exit 0
}

try {
    Start-Simulators
}
catch {
    Write-Host "ERROR: $($_.Exception.Message)"
    exit 1
}
