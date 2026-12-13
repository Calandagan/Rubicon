#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." 2>/dev/null && pwd || echo "$SCRIPT_DIR")"

BIN_SRC="${1:-}"
if [[ -z "$BIN_SRC" ]]; then
  for cand in \
    "$SCRIPT_DIR/compute-worker-linux-amd64" \
    "$REPO_ROOT/compute-worker-linux-amd64" \
    "$REPO_ROOT/bin/compute-worker-linux-amd64" \
    "$HOME/compute/compute-worker-linux-amd64"; do
    if [[ -f "$cand" ]]; then
      BIN_SRC="$cand"
      break
    fi
  done
fi

if [[ -z "$BIN_SRC" || ! -f "$BIN_SRC" ]]; then
  echo "Binary compute-worker-linux-amd64 not found." >&2
  echo "Pass it as first argument or place it next to setup-cachyos.sh." >&2
  exit 1
fi

WORKER_BIND="${WORKER_BIND:-0.0.0.0:8765}"
RAW_DATA_DIR="${WORKER_DATA_DIR:-$HOME/compute}"
mkdir -p "$RAW_DATA_DIR"
if command -v readlink >/dev/null 2>&1; then
  WORKER_DATA_DIR="$(readlink -f "$RAW_DATA_DIR")"
else
  WORKER_DATA_DIR="$RAW_DATA_DIR"
fi

ENV_DIR="$HOME/.config/remote-compute"
ENV_FILE="$ENV_DIR/worker.env"

if [[ -z "${WORKER_TOKEN:-}" && -f "$ENV_FILE" ]]; then
  EXISTING_TOKEN="$(grep -E '^WORKER_TOKEN=' "$ENV_FILE" | head -n1 | cut -d= -f2- || true)"
  if [[ -n "$EXISTING_TOKEN" ]]; then
    WORKER_TOKEN="$EXISTING_TOKEN"
  fi
fi

if [[ -z "${WORKER_TOKEN:-}" ]]; then
  if command -v openssl >/dev/null 2>&1; then
    WORKER_TOKEN="$(openssl rand -hex 32)"
  else
    WORKER_TOKEN="$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  fi
fi

if [[ -z "${WORKER_DEFAULT_PYTHON:-}" && -x "$WORKER_DATA_DIR/envs/ml/bin/python" ]]; then
  WORKER_DEFAULT_PYTHON="$WORKER_DATA_DIR/envs/ml/bin/python"
fi

mkdir -p "$HOME/.local/bin" "$ENV_DIR" "$HOME/.config/systemd/user"
mkdir -p "$WORKER_DATA_DIR/workspaces" "$WORKER_DATA_DIR/datasets" "$WORKER_DATA_DIR/runs" "$WORKER_DATA_DIR/sync-cache"

install -m 0755 "$BIN_SRC" "$HOME/.local/bin/compute-worker"
install -m 0644 "$SCRIPT_DIR/compute-worker.service" "$HOME/.config/systemd/user/compute-worker.service"

{
  echo "WORKER_BIND=$WORKER_BIND"
  echo "WORKER_DATA_DIR=$WORKER_DATA_DIR"
  echo "REMOTE_DATASETS_DIR=$WORKER_DATA_DIR/datasets"
  echo "WORKER_TOKEN=$WORKER_TOKEN"
  if [[ -n "${WORKER_DEFAULT_PYTHON:-}" ]]; then
    echo "WORKER_DEFAULT_PYTHON=$WORKER_DEFAULT_PYTHON"
  fi
  echo "WORKER_GPU_CONCURRENCY=1"
  echo "WORKER_CPU_CONCURRENCY=2"
  echo "WORKER_MAX_RUNS=30"
  echo "WORKER_MAX_RUNS_GB=20"
} > "$ENV_FILE"
chmod 0600 "$ENV_FILE"

systemctl --user daemon-reload
systemctl --user enable --now compute-worker.service
systemctl --user restart compute-worker.service

echo ""
echo "=== compute-worker installed and running ==="
echo "Data dir:       $WORKER_DATA_DIR"
if [[ -n "${WORKER_DEFAULT_PYTHON:-}" ]]; then
  echo "Default Python: $WORKER_DEFAULT_PYTHON"
fi
echo "ENV file:       $ENV_FILE"
echo "WORKER_TOKEN:   $WORKER_TOKEN"
echo ""
echo "If not already configured on this host, run:"
echo "  sudo usermod -aG render,video $USER"
echo "  sudo loginctl enable-linger $USER"
echo "  sudo ufw allow from <CLIENT_IP> to any port 8765 proto tcp comment 'remote-compute-mcp'"
