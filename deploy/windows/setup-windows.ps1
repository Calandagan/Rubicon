param(
    [string]$BinaryPath = '',
    [string]$BindAddr = '0.0.0.0:8765',
    [string]$DataDir = 'D:\compute',
    [string]$AllowFromIP = '192.168.1.0/24',
    [string]$Token = ''
)

$ErrorActionPreference = 'Stop'

if (-not $BinaryPath) {
    $BinaryPath = Join-Path $PSScriptRoot '..\..\bin\compute-worker.exe'
}

$resolvedBin = (Resolve-Path $BinaryPath).Path
if (-not $Token) {
    $bytes = New-Object byte[] 32
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $Token = ($bytes | ForEach-Object { $_.ToString('x2') }) -join ''
}

New-Item -ItemType Directory -Force -Path $DataDir, (Join-Path $DataDir 'workspaces'), (Join-Path $DataDir 'datasets'), (Join-Path $DataDir 'runs') | Out-Null

$installDir = Join-Path $env:LOCALAPPDATA 'remote-compute'
New-Item -ItemType Directory -Force -Path $installDir | Out-Null
$destBin = Join-Path $installDir 'compute-worker.exe'
Copy-Item -Force $resolvedBin $destBin

$runnerCmd = @"
@echo off
set WORKER_BIND=$BindAddr
set WORKER_DATA_DIR=$DataDir
set REMOTE_DATASETS_DIR=$DataDir\datasets
set WORKER_TOKEN=$Token
"$destBin"
"@
$cmdPath = Join-Path $installDir 'start-worker.cmd'
Set-Content -Path $cmdPath -Value $runnerCmd -Encoding ASCII

$action = New-ScheduledTaskAction -Execute 'cmd.exe' -Argument "/c `"$cmdPath`""
$trigger = New-ScheduledTaskTrigger -AtLogOn
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
Register-ScheduledTask -TaskName 'RemoteComputeWorker' -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null

$port = ($BindAddr -split ':')[-1]
try {
    $ruleName = 'RemoteComputeWorker-PC1'
    Remove-NetFirewallRule -DisplayName $ruleName -ErrorAction SilentlyContinue
    New-NetFirewallRule -DisplayName $ruleName -Direction Inbound -Protocol TCP -LocalPort $port -RemoteAddress $AllowFromIP -Action Allow | Out-Null
    Write-Host "Firewall rule '$ruleName' created for $AllowFromIP -> TCP $port"
}
catch {
    Write-Warning "Could not create Windows Firewall rule (run PowerShell as Administrator to add rule for $AllowFromIP port $port): $_"
}

Write-Host ""
Write-Host "Installed compute-worker.exe to $destBin"
Write-Host "Scheduled Task 'RemoteComputeWorker' registered."
Write-Host "WORKER_TOKEN: $Token"
Write-Host "Start now with: Start-ScheduledTask -TaskName 'RemoteComputeWorker'"
