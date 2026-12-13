# remote-compute-mcp

Lightweight, low-footprint remote compute orchestrator connecting **PC 1** (`remote-compute-mcp` stdio server for Antigravity / MCP clients) to **PC 2** (`compute-worker` daemon on Linux/ROCm or Windows).

## Architecture Overview

- **PC 1 (`remote-compute-mcp.exe`):** Pure-Go MCP stdio server with zero external runtime dependencies. Exposes 9 tools: `worker_status`, `wake_worker`, `sync_project`, `run_job`, `get_job`, `list_jobs`, `cancel_job`, `list_artifacts`, and `fetch_artifacts`.
- **PC 2 (`compute-worker` / `compute-worker.exe`):** Event-driven HTTP/1.1 daemon backed by SQLite WAL (`worker.db`).
  - **0 MB VRAM overhead:** never imports ML libraries; reads AMD Radeon GPU telemetry directly from Linux `sysfs` (`/sys/class/drm/card*/device` + `hwmon`).
  - **Two-lane scheduler:** `gpu` lane (concurrency 1) prevents VRAM OOM collisions; `cpu` lane (concurrency 2) runs lightweight CPU tasks in parallel.
  - **Process-tree cleanup:** `Setpgid` + `SIGTERM` -> `SIGKILL` on Linux; Win32 Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) on Windows.
  - **Delta sync:** SHA-256 manifest diff + selective `gzip` level-1 streaming with pooled 64 KB buffers, built-in ML exclusions (`.venv`, `.git`, `datasets`, `*.pt`, `*.safetensors`, etc.), and `.remoteignore`.

## Build (Portable Go Toolchain)

If Go is placed in `.\.tools\go` (or installed globally), build all binaries from the repository root with:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\build.ps1
```

Outputs in `bin/`:
- `bin/remote-compute-mcp.exe` (Windows amd64)
- `bin/compute-worker.exe` (Windows amd64)
- `bin/compute-worker-linux-amd64` (Linux amd64)

## Verification & Benchmarks

```powershell
# Load portable Go env (if using .\.tools\go) and run all unit + E2E tests:
$t = Resolve-Path '.\.tools'; $env:GOROOT="$t\go"; $env:GOPATH="$t\gopath"; $env:GOCACHE="$t\gocache"; $env:GOMODCACHE="$t\gomodcache"; $env:GOTMPDIR="$t\tmp"; $env:CGO_ENABLED='0'; $env:Path="$t\go\bin;$env:Path"
go test -v ./...

# Idle RAM / CPU benchmark on localhost:
powershell -ExecutionPolicy Bypass -File .\tests\bench_resources.ps1
```

## Deploy to PC 2 (Linux / CachyOS)

1. Copy `bin/compute-worker-linux-amd64`, `deploy/cachyos/compute-worker.service`, and `deploy/cachyos/setup-cachyos.sh` to PC 2 (for example into `~/compute/`).
2. Run `bash ~/compute/setup-cachyos.sh` on PC 2 and apply the printed `usermod`, `loginctl enable-linger`, and `ufw` firewall commands (restricting port `8765/tcp` to PC 1's LAN/Tailscale IP).
3. On PC 1, register the MCP server in `~/.gemini/config/mcp_config.json`:

```powershell
powershell -ExecutionPolicy Bypass -File .\deploy\register-mcp.ps1 -WorkerUrl "http://<WORKER_IP>:8765" -Token "<WORKER_TOKEN>"
```
