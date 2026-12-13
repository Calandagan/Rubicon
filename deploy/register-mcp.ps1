param(
    [Parameter(Mandatory = $true)]
    [string]$Token,
    [string]$WorkerUrl = 'http://192.168.1.50:8765',
    [string]$WorkerMac = '',
    [string]$Broadcast = '255.255.255.255:9',
    [string]$ConfigPath = '',
    [string]$BinaryPath = ''
)

$ErrorActionPreference = 'Stop'

if (-not $ConfigPath) {
    $ConfigPath = Join-Path $env:USERPROFILE '.gemini\config\mcp_config.json'
}
if (-not $BinaryPath) {
    $BinaryPath = Join-Path $PSScriptRoot '..\bin\remote-compute-mcp.exe'
}

$resolvedBin = (Resolve-Path $BinaryPath).Path
$cfgDir = Split-Path -Parent $ConfigPath
New-Item -ItemType Directory -Force -Path $cfgDir | Out-Null

$data = [ordered]@{}
if (Test-Path $ConfigPath) {
    $raw = Get-Content -Raw -Path $ConfigPath
    if ($raw.Trim()) {
        $parsed = $raw | ConvertFrom-Json
        foreach ($p in $parsed.PSObject.Properties) {
            $data[$p.Name] = $p.Value
        }
    }
}

$servers = [ordered]@{}
if ($data.Contains('mcpServers') -and $null -ne $data['mcpServers']) {
    foreach ($p in $data['mcpServers'].PSObject.Properties) {
        $servers[$p.Name] = $p.Value
    }
}

$envCfg = [ordered]@{
    WORKER_URL       = $WorkerUrl
    WORKER_TOKEN     = $Token
    WORKER_BROADCAST = $Broadcast
}
if ($WorkerMac) {
    $envCfg['WORKER_MAC'] = $WorkerMac
}

$servers['remote-compute'] = [ordered]@{
    command = $resolvedBin
    args    = @()
    env     = $envCfg
}
$data['mcpServers'] = $servers

$json = $data | ConvertTo-Json -Depth 10
Set-Content -Path $ConfigPath -Value $json -Encoding UTF8
Write-Host "Registered 'remote-compute' in $ConfigPath"
