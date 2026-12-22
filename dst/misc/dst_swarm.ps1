param(
    [int]$Instances = [Environment]::ProcessorCount,
    [string]$ProjectDir = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path,
    [string]$Duration = "600",        # Seconds or s/m/h/d suffix (e.g. 600, 10m, 1h)
    [int]$Count = 0,                  # 0 = infinite
    [string]$Timeout = "",            # Empty = disabled; seconds or s/m/h/d suffix
    [string]$SeedFile = ""            # Optional seed list file (first token per line is u64 seed; # comments ignored)
)

$ErrorActionPreference = "Stop"

$seedQueue = $null
if ($SeedFile) {
    $resolvedSeedFile = (Resolve-Path $SeedFile).Path
    $seedQueue = [System.Collections.Concurrent.ConcurrentQueue[string]]::new()
    $lineNo = 0
    foreach ($raw in [System.IO.File]::ReadLines($resolvedSeedFile)) {
        $lineNo++
        $line = ($raw -replace '#.*$', '').Trim()
        if (-not $line) { continue }
        $seedToken = ($line -split '\s+', 2)[0]
        $parsed = [uint64]0
        if (-not [uint64]::TryParse($seedToken, [ref]$parsed)) {
            throw "Invalid seed at ${resolvedSeedFile}:${lineNo}: '$seedToken' (expected u64)"
        }
        $seedQueue.Enqueue($parsed.ToString())
    }
    if ($seedQueue.IsEmpty) {
        throw "No seeds found in '$resolvedSeedFile'"
    }
    $Instances = [Math]::Min($Instances, $seedQueue.Count)
}

# Build once upfront so compile errors or a locked binary fail fast instead of across all workers.
Push-Location $ProjectDir
try {
    & cargo build --profile dst --bin tiwi-dst
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }
}
finally {
    Pop-Location
}

$baseArgs = if ($null -ne $seedQueue) {
    @("-q", "dst", "--duration", $Duration, "--count", "1")
} else {
    @("-q", "dst", "--duration", $Duration, "--count", $(if ($Count -gt 0) { $Count } else { "infinite" }))
}
if ($Timeout -and $Timeout -ne "0") { $baseArgs += @("--timeout", $Timeout) }

$stopFlag = [hashtable]::Synchronized(@{ Stop = $false })
$failedFlag = [hashtable]::Synchronized(@{ Failed = $false })
$workers = [System.Collections.Generic.List[hashtable]]::new()

try {
    for ($id = 1; $id -le $Instances; $id++) {
        $procBox = [hashtable]::Synchronized(@{ Proc = $null })
        $ps = [powershell]::Create()
        $null = $ps.AddScript({
            param($WorkerId, $WorkDir, $ArgsList, $SeedQueue, $ProcBox, $StopFlag, $FailedFlag)

            while (-not $StopFlag.Stop) {
                $runArgs = [string[]]$ArgsList
                if ($null -ne $SeedQueue) {
                    $seed = $null
                    if (-not $SeedQueue.TryDequeue([ref]$seed)) { break }
                    $runArgs = [string[]]($ArgsList + @("--seed", $seed))
                }

                $psi = [System.Diagnostics.ProcessStartInfo]::new("cargo")
                $psi.WorkingDirectory = $WorkDir
                foreach ($a in $runArgs) { [void]$psi.ArgumentList.Add([string]$a) }
                $psi.UseShellExecute = $false
                $psi.RedirectStandardOutput = $true
                $psi.RedirectStandardError = $true

                $proc = [System.Diagnostics.Process]::Start($psi)
                $ProcBox.Proc = $proc

                # Handle Ctrl+C arriving between the pre-start check and assigning ProcBox.Proc
                if ($StopFlag.Stop) {
                    try { if (-not $proc.HasExited) { $proc.Kill($true) } } catch {}
                    $proc.Dispose()
                    $ProcBox.Proc = $null
                    return
                }

                $outTask = $proc.StandardOutput.ReadLineAsync()
                $errTask = $proc.StandardError.ReadLineAsync()

                while ($null -ne $outTask -or $null -ne $errTask) {
                    $pending = [System.Threading.Tasks.Task[]]@($outTask, $errTask).Where({ $null -ne $_ })
                    $idx = [System.Threading.Tasks.Task]::WaitAny($pending, 100)
                    if ($idx -lt 0) { continue }

                    $done = $pending[$idx]
                    if ($null -ne $outTask -and [object]::ReferenceEquals($done, $outTask)) {
                        $line = $outTask.Result
                        if ($null -eq $line) {
                            $outTask = $null
                        } else {
                            [Console]::WriteLine("[w$WorkerId] $line")
                            $outTask = $proc.StandardOutput.ReadLineAsync()
                        }
                    } else {
                        $line = $errTask.Result
                        if ($null -eq $line) {
                            $errTask = $null
                        } else {
                            [Console]::Error.WriteLine("[w$WorkerId] $line")
                            $errTask = $proc.StandardError.ReadLineAsync()
                        }
                    }
                }

                $proc.WaitForExit()
                if ($proc.ExitCode -ne 0) {
                    $FailedFlag.Failed = $true
                }
                $proc.Dispose()
                $ProcBox.Proc = $null

                if ($null -eq $SeedQueue) { break }
            }
        }).AddArgument($id).AddArgument($ProjectDir).AddArgument($baseArgs).AddArgument($seedQueue).AddArgument($procBox).AddArgument($stopFlag).AddArgument($failedFlag)

        $workers.Add(@{ Ps = $ps; Handle = $ps.BeginInvoke(); ProcBox = $procBox })
    }

    while ($workers.Count -gt 0) {
        Start-Sleep -Milliseconds 250
        for ($i = $workers.Count - 1; $i -ge 0; $i--) {
            $w = $workers[$i]
            if ($w.Handle.IsCompleted) {
                try { $w.Ps.EndInvoke($w.Handle) } catch {}
                $w.Ps.Dispose()
                $workers.RemoveAt($i)
            }
        }
    }
}
finally {
    # Use .NET calls only here: PowerShell cmdlets abort immediately when the pipeline is stopping on Ctrl+C.
    $stopFlag.Stop = $true

    # Give children (which share this console and receive CTRL_C_EVENT directly) up to 3s to exit cleanly
    $deadline = [DateTime]::UtcNow.AddSeconds(3)
    foreach ($w in $workers) {
        $remainingMs = [int][Math]::Max(0, ($deadline - [DateTime]::UtcNow).TotalMilliseconds)
        try { [void]$w.Handle.AsyncWaitHandle.WaitOne($remainingMs) } catch {}
    }

    # Force-kill any stragglers and wait for their runspaces to finish writing before closing the log
    foreach ($w in $workers) {
        $proc = $w.ProcBox.Proc
        if ($null -ne $proc) {
            try {
                if (-not $proc.HasExited) { $proc.Kill($true) }
            } catch {}
        }
    }
    foreach ($w in $workers) {
        try { [void]$w.Handle.AsyncWaitHandle.WaitOne(2000) } catch {}
        if (-not $w.Handle.IsCompleted) {
            try { $w.Ps.Stop() } catch {}
        }
        try { $w.Ps.Dispose() } catch {}
    }

    $workers.Clear()
}

if ($failedFlag.Failed) {
    exit 1
}
