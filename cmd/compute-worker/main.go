package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"remote-compute-mcp/internal/runner"
	"remote-compute-mcp/internal/server"
	"remote-compute-mcp/internal/store"
	"remote-compute-mcp/internal/telemetry"
)

func main() {
	var (
		bindAddr       = flag.String("bind", envOrDefault("WORKER_BIND", "127.0.0.1:8765"), "HTTP listen address")
		dataDirFlag    = flag.String("data-dir", envOrDefault("WORKER_DATA_DIR", "./data"), "Root directory for worker.db, workspaces, and runs")
		datasetsDir    = flag.String("datasets-dir", envOrDefault("REMOTE_DATASETS_DIR", ""), "Persistent datasets directory (defaults to <data-dir>/datasets)")
		token          = flag.String("token", envOrDefault("WORKER_TOKEN", ""), "Bearer authentication token")
		accelerators   = flag.String("accelerators", envOrDefault("WORKER_ACCELERATORS", ""), "Comma-separated accelerator override (e.g. rocm,cpu)")
		defaultPython  = flag.String("default-python", envOrDefault("WORKER_DEFAULT_PYTHON", ""), "Fallback Python executable or venv directory")
		jobEnvRaw      = flag.String("job-env", envOrDefault("WORKER_JOB_ENV", ""), "Comma-separated KEY=VAL defaults injected into every job")
		gpuConcurrency = flag.Int("gpu-concurrency", envOrInt("WORKER_GPU_CONCURRENCY", 1), "Max concurrent GPU lane jobs")
		cpuConcurrency = flag.Int("cpu-concurrency", envOrInt("WORKER_CPU_CONCURRENCY", 2), "Max concurrent CPU lane jobs")
		maxRuns        = flag.Int("max-runs", envOrInt("WORKER_MAX_RUNS", 30), "Max completed runs retained on disk")
		maxRunsGB      = flag.Int("max-runs-gb", envOrInt("WORKER_MAX_RUNS_GB", 20), "Max disk usage (GiB) for completed runs")
		maxLogMB       = flag.Int("max-log-mb", envOrInt("WORKER_MAX_LOG_MB", 50), "Max run.log size (MiB) per job")
		maxSyncMB      = flag.Int("max-sync-mb", envOrInt("WORKER_MAX_SYNC_MB", 512), "Max payload size (MiB) per sync request")
	)
	flag.Parse()

	if strings.TrimSpace(*token) == "" {
		log.Fatal("WORKER_TOKEN (or --token) must be set")
	}

	runner.LowerSelfPriority()

	dataDir, err := resolveDataDir(*dataDirFlag)
	if err != nil {
		log.Fatalf("resolve data-dir: %v", err)
	}
	for _, sub := range []string{"workspaces", "runs", "datasets", "sync-cache"} {
		if err := os.MkdirAll(filepath.Join(dataDir, sub), 0o755); err != nil {
			log.Fatalf("create dir %s: %v", sub, err)
		}
	}

	dsDir := strings.TrimSpace(*datasetsDir)
	if dsDir == "" {
		dsDir = filepath.Join(dataDir, "datasets")
	} else if resolved, err := resolveDataDir(dsDir); err == nil {
		dsDir = resolved
	}

	st, err := store.Open(filepath.Join(dataDir, "worker.db"))
	if err != nil {
		log.Fatalf("open sqlite store: %v", err)
	}
	defer st.Close()

	if n, err := st.MarkInterruptedJobs(time.Now().Unix()); err == nil && n > 0 {
		log.Printf("marked %d interrupted job(s) from prior run as failed", n)
	}

	var accelList []string
	if strings.TrimSpace(*accelerators) != "" {
		accelList = strings.Split(*accelerators, ",")
	}
	tel := telemetry.NewCollector(accelList)

	sched := runner.NewScheduler(runner.Config{
		DataDir:        dataDir,
		DatasetsDir:    dsDir,
		GPUConcurrency: *gpuConcurrency,
		CPUConcurrency: *cpuConcurrency,
		MaxLogBytes:    int64(*maxLogMB) * 1024 * 1024,
		MaxRuns:        *maxRuns,
		MaxRunsBytes:   int64(*maxRunsGB) * 1024 * 1024 * 1024,
		DefaultPython:  *defaultPython,
		DefaultEnv:     parseKeyValueCSV(*jobEnvRaw),
	}, st, tel)

	handler := server.NewHandler(server.ServerConfig{
		DataDir:      dataDir,
		Token:        *token,
		MaxSyncBytes: int64(*maxSyncMB) * 1024 * 1024,
	}, st, tel, sched)

	ln, err := net.Listen("tcp", *bindAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", *bindAddr, err)
	}

	httpSrv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	log.Printf("compute-worker listening on %s (data=%s, datasets=%s)", ln.Addr().String(), dataDir, dsDir)

	errCh := make(chan error, 1)
	go func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case sig := <-sigCh:
		log.Printf("received signal %s, shutting down...", sig)
	case err := <-errCh:
		if err != nil {
			log.Fatalf("http server error: %v", err)
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sched.Shutdown(ctx)
	if err := httpSrv.Shutdown(ctx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}
}

func resolveDataDir(raw string) (string, error) {
	if strings.HasPrefix(raw, "~/") || raw == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			if raw == "~" {
				raw = home
			} else {
				raw = filepath.Join(home, raw[2:])
			}
		}
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	return abs, nil
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envOrInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}

func parseKeyValueCSV(raw string) map[string]string {
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		if k, v, ok := strings.Cut(pair, "="); ok {
			k = strings.TrimSpace(k)
			if k != "" {
				out[k] = strings.TrimSpace(v)
			}
		}
	}
	return out
}

var _ = fmt.Sprintf
