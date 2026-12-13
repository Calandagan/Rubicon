$ErrorActionPreference = 'Stop'

$RepoRoot = Split-Path -Parent $PSScriptRoot
$ToolsRoot = Join-Path $RepoRoot '.tools'

$env:GOROOT = Join-Path $ToolsRoot 'go'
$env:GOPATH = Join-Path $ToolsRoot 'gopath'
$env:GOCACHE = Join-Path $ToolsRoot 'gocache'
$env:GOMODCACHE = Join-Path $ToolsRoot 'gomodcache'
$env:GOTMPDIR = Join-Path $ToolsRoot 'tmp'
$env:CGO_ENABLED = '0'

$goBin = Join-Path $env:GOROOT 'bin'
if (-not ($env:Path -split ';' | Where-Object { $_ -eq $goBin })) {
    $env:Path = "$goBin;$env:Path"
}
