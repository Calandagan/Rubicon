$ErrorActionPreference = 'Stop'

$RepoRoot = Split-Path -Parent $PSScriptRoot
$WorkerBin = Join-Path $RepoRoot 'bin\compute-worker.exe'
if (-not (Test-Path $WorkerBin)) {
    throw "Worker binary not found at $WorkerBin. Run scripts\build.ps1 first."
}

$TempRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("rc-bench-" + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Force -Path $TempRoot | Out-Null

$Token = 'bench-token-1234567890'
$Port = 18765
$Bind = "127.0.0.1:$Port"

$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = $WorkerBin
$psi.Arguments = "--bind $Bind --data-dir `"$TempRoot`" --token $Token"
$psi.UseShellExecute = $false
$psi.RedirectStandardOutput = $true
$psi.RedirectStandardError = $true
$psi.CreateNoWindow = $true

$proc = [System.Diagnostics.Process]::Start($psi)
try {
    $headers = @{ Authorization = "Bearer $Token" }
    $health = $null
    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Milliseconds 150
        try {
            $health = Invoke-RestMethod -Uri "http://$Bind/v1/health" -Headers $headers -TimeoutSec 2
            break
        }
        catch {
            if ($proc.HasExited) {
                throw "Worker exited prematurely with code $($proc.ExitCode): $($proc.StandardError.ReadToEnd())"
            }
        }
    }
    if (-not $health) {
        throw "Worker did not respond on /v1/health"
    }

    # Stabilize and measure idle CPU across 3 seconds
    Start-Sleep -Seconds 1
    $p1 = Get-Process -Id $proc.Id
    $cpu1 = $p1.TotalProcessorTime.TotalMilliseconds
    Start-Sleep -Seconds 3
    $p2 = Get-Process -Id $proc.Id
    $cpu2 = $p2.TotalProcessorTime.TotalMilliseconds

    $cpuPct = [Math]::Round((($cpu2 - $cpu1) / 3000.0) * 100.0, 4)
    $wsMB = [Math]::Round($p2.WorkingSet64 / 1MB, 2)
    $privMB = [Math]::Round($p2.PrivateMemorySize64 / 1MB, 2)

    Write-Host "=== compute-worker Idle Resource Benchmark ==="
    Write-Host "PID:               $($proc.Id)"
    Write-Host "Health Status:     $($health.status) (OS=$($health.os), Accels=$($health.accelerators -join ','))"
    Write-Host "Working Set (RSS): $wsMB MB"
    Write-Host "Private Memory:    $privMB MB"
    Write-Host "Idle CPU (3s avg): $cpuPct %"
}
finally {
    if (-not $proc.HasExited) {
        $proc.Kill()
        $proc.WaitForExit(3000) | Out-Null
    }
    Remove-Item -Recurse -Force $TempRoot -ErrorAction SilentlyContinue
}
