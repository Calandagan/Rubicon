$ErrorActionPreference = 'Stop'

$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot 'env.ps1')

$BinDir = Join-Path $RepoRoot 'bin'
New-Item -ItemType Directory -Force -Path $BinDir | Out-Null

Push-Location $RepoRoot
try {
    Write-Host 'Building remote-compute-mcp.exe (windows/amd64)...'
    $env:GOOS = 'windows'
    $env:GOARCH = 'amd64'
    go build -trimpath '-ldflags=-s -w' -o (Join-Path $BinDir 'remote-compute-mcp.exe') ./cmd/remote-compute-mcp
    if ($LASTEXITCODE -ne 0) { throw "Failed building remote-compute-mcp.exe" }

    Write-Host 'Building compute-worker.exe (windows/amd64)...'
    go build -trimpath '-ldflags=-s -w' -o (Join-Path $BinDir 'compute-worker.exe') ./cmd/compute-worker
    if ($LASTEXITCODE -ne 0) { throw "Failed building compute-worker.exe" }

    Write-Host 'Building compute-worker-linux-amd64 (linux/amd64)...'
    $env:GOOS = 'linux'
    $env:GOARCH = 'amd64'
    go build -trimpath '-ldflags=-s -w' -o (Join-Path $BinDir 'compute-worker-linux-amd64') ./cmd/compute-worker
    if ($LASTEXITCODE -ne 0) { throw "Failed building compute-worker-linux-amd64" }

    Get-ChildItem $BinDir | Select-Object Name, Length | Format-Table -AutoSize
}
finally {
    Remove-Item Env:GOOS -ErrorAction SilentlyContinue
    Remove-Item Env:GOARCH -ErrorAction SilentlyContinue
    Pop-Location
}
