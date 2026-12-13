package tests

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"remote-compute-mcp/internal/mcpserver"
	"remote-compute-mcp/internal/protocol"
	"remote-compute-mcp/internal/runner"
	"remote-compute-mcp/internal/server"
	"remote-compute-mcp/internal/store"
	"remote-compute-mcp/internal/telemetry"
)

type rpcResp struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Result  struct {
		Tools   []map[string]any `json:"tools"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	} `json:"result"`
	Error any `json:"error"`
}

func invokeMCP(t *testing.T, srv *mcpserver.Server, id int, method string, params any) rpcResp {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		t.Fatal(err)
	}
	outBytes, ok := srv.HandleMessage(t.Context(), payload)
	if !ok {
		t.Fatalf("expected response for method %s", method)
	}
	var resp rpcResp
	if err := json.Unmarshal(outBytes, &resp); err != nil {
		t.Fatalf("unmarshal rpcResp: %v (%s)", err, string(outBytes))
	}
	if resp.Error != nil {
		t.Fatalf("unexpected JSON-RPC error: %v", resp.Error)
	}
	return resp
}

func callTool(t *testing.T, srv *mcpserver.Server, id int, name string, args map[string]any) (string, bool) {
	t.Helper()
	resp := invokeMCP(t, srv, id, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if len(resp.Result.Content) == 0 {
		t.Fatalf("tool %s returned empty content", name)
	}
	return resp.Result.Content[0].Text, resp.Result.IsError
}

func TestE2ELoopbackMCPToWorker(t *testing.T) {
	dataDir := t.TempDir()
	datasetsDir := filepath.Join(dataDir, "datasets")
	for _, sub := range []string{"workspaces", "runs", "datasets", "sync-cache"} {
		if err := os.MkdirAll(filepath.Join(dataDir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	st, err := store.Open(filepath.Join(dataDir, "worker.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Force CPU-only accelerators so we can test require_gpu rejection deterministically.
	tel := telemetry.NewCollector([]string{"cpu"})
	sched := runner.NewScheduler(runner.Config{
		DataDir:        dataDir,
		DatasetsDir:    datasetsDir,
		GPUConcurrency: 1,
		CPUConcurrency: 2,
		MaxLogBytes:    5 * 1024 * 1024,
		MaxRuns:        10,
		MaxRunsBytes:   100 * 1024 * 1024,
	}, st, tel)
	defer sched.Shutdown(t.Context())

	const token = "loopback-test-token-256"
	handler := server.NewHandler(server.ServerConfig{
		DataDir:      dataDir,
		Token:        token,
		MaxSyncBytes: 64 * 1024 * 1024,
	}, st, tel, sched)

	ts := httptest.NewServer(handler)
	defer ts.Close()

	// 1) Verify auth enforcement (401) and path traversal rejection (400).
	unauthResp, err := http.Get(ts.URL + "/v1/health")
	if err != nil {
		t.Fatal(err)
	}
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated health, got %d", unauthResp.StatusCode)
	}

	travReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/jobs/job_1/artifacts/..%2F..%2Fsecret.txt", nil)
	travReq.Header.Set("Authorization", "Bearer "+token)
	travResp, err := http.DefaultClient.Do(travReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = travResp.Body.Close()
	if travResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for path traversal, got %d", travResp.StatusCode)
	}

	mcpSrv := mcpserver.NewServer(mcpserver.ServerConfig{
		WorkerURL: ts.URL,
		Token:     token,
	})

	// 2) MCP initialize + tools/list
	initResp := invokeMCP(t, mcpSrv, 1, "initialize", map[string]any{})
	if initResp.Result.Tools != nil {
		t.Fatal("unexpected tools in initialize")
	}
	listResp := invokeMCP(t, mcpSrv, 2, "tools/list", map[string]any{})
	if len(listResp.Result.Tools) != 9 {
		t.Fatalf("expected 9 MCP tools, got %d", len(listResp.Result.Tools))
	}

	// 3) worker_status
	statusText, isErr := callTool(t, mcpSrv, 3, "worker_status", map[string]any{})
	if isErr {
		t.Fatalf("worker_status failed: %s", statusText)
	}
	var health protocol.HealthResponse
	if err := json.Unmarshal([]byte(statusText), &health); err != nil {
		t.Fatal(err)
	}
	if health.Status != "ok" {
		t.Fatalf("unexpected health status: %+v", health)
	}

	// 4) sync_project with > 1,000 files + ignored .venv + .remoteignore, then 1-file delta re-sync < 1s
	projDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(projDir, ".remoteignore"), []byte("ignored_dir/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(projDir, ".venv", "lib"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, ".venv", "lib", "huge.py"), []byte("ignored"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(projDir, "ignored_dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "ignored_dir", "skip.txt"), []byte("ignored"), 0o644); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1050; i++ {
		sub := filepath.Join(projDir, "pkg", fmt.Sprintf("b%d", i/100))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, fmt.Sprintf("f_%04d.py", i)), []byte(fmt.Sprintf("X=%d\n", i)), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	sync1Text, isErr := callTool(t, mcpSrv, 4, "sync_project", map[string]any{
		"local_path":   projDir,
		"project_name": "demo_net",
	})
	if isErr {
		t.Fatalf("sync_project 1 failed: %s", sync1Text)
	}
	var sync1 mcpserver.SyncResult
	_ = json.Unmarshal([]byte(sync1Text), &sync1)
	if sync1.UploadedCount != 1051 {
		t.Fatalf("expected 1051 uploaded files (1050 + .remoteignore), got %+v", sync1)
	}

	// Edit 1 file and re-sync, verifying delta upload == 1 and duration < 1000ms.
	if err := os.WriteFile(filepath.Join(projDir, "pkg", "b0", "f_0000.py"), []byte("X=999\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	resyncStart := time.Now()
	sync2Text, isErr := callTool(t, mcpSrv, 5, "sync_project", map[string]any{
		"local_path":   projDir,
		"project_name": "demo_net",
	})
	resyncElapsed := time.Since(resyncStart)
	if isErr {
		t.Fatalf("sync_project 2 failed: %s", sync2Text)
	}
	var sync2 mcpserver.SyncResult
	_ = json.Unmarshal([]byte(sync2Text), &sync2)
	if sync2.UploadedCount != 1 {
		t.Fatalf("expected delta sync of 1 file, got %+v", sync2)
	}
	if resyncElapsed >= time.Second {
		t.Fatalf("expected delta re-sync < 1s, took %s", resyncElapsed)
	}

	// 5) require_gpu=true rejection when worker has no GPU accelerator
	gpuErrText, isErr := callTool(t, mcpSrv, 6, "run_job", map[string]any{
		"project_name": "demo_net",
		"command":      "python --version",
		"lane":         "gpu",
		"require_gpu":  true,
	})
	if !isErr || !strings.Contains(gpuErrText, "gpu_unavailable") {
		t.Fatalf("expected gpu_unavailable error, got isErr=%v text=%s", isErr, gpuErrText)
	}

	// 6) run_job with Python: ANSI + \r progress bar log cleaning + COMPUTE_ARTIFACTS_DIR + fetch_artifacts
	pyCmd, err := exec.LookPath("python")
	if err != nil {
		pyCmd, err = exec.LookPath("python3")
		if err != nil {
			t.Skip("python not available for E2E python subprocess test")
		}
	}
	_ = pyCmd

	trainScript := `
import os, sys, json
sys.stdout.write("\x1b[36mepoch 1\x1b[0m\n")
sys.stdout.write("10%|\r100%|done|\n")
out_dir = os.environ["COMPUTE_ARTIFACTS_DIR"]
with open(os.path.join(out_dir, "metrics.json"), "w") as f:
    json.dump({"loss": 0.123}, f)
`
	if err := os.WriteFile(filepath.Join(projDir, "train_ok.py"), []byte(trainScript), 0o644); err != nil {
		t.Fatal(err)
	}
	spawnScript := `
import os, subprocess, sys, time
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
pid_file = os.environ["PID_FILE"]
with open(pid_file, "w") as f:
    f.write(f"{os.getpid()},{child.pid}")
print("SPAWNED", os.getpid(), child.pid, flush=True)
time.sleep(60)
`
	if err := os.WriteFile(filepath.Join(projDir, "spawn_tree.py"), []byte(spawnScript), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, isErr := callTool(t, mcpSrv, 7, "sync_project", map[string]any{
		"local_path":   projDir,
		"project_name": "demo_net",
	}); isErr {
		t.Fatal("failed syncing test python scripts")
	}

	runOkText, isErr := callTool(t, mcpSrv, 8, "run_job", map[string]any{
		"project_name": "demo_net",
		"command":      "python train_ok.py",
		"lane":         "cpu",
		"require_gpu":  false,
		"wait_seconds": 15,
	})
	if isErr {
		t.Fatalf("run_job train_ok failed: %s", runOkText)
	}
	var jobOk protocol.Job
	_ = json.Unmarshal([]byte(runOkText), &jobOk)
	if jobOk.Status != "succeeded" || jobOk.ExitCode != 0 {
		t.Fatalf("expected succeeded job, got %+v", jobOk)
	}
	if strings.Contains(jobOk.LogTail, "\x1b[") || strings.Contains(jobOk.LogTail, "10%|") {
		t.Fatalf("expected cleaned ANSI/tqdm log tail, got %q", jobOk.LogTail)
	}

	artsText, isErr := callTool(t, mcpSrv, 9, "list_artifacts", map[string]any{"job_id": jobOk.ID})
	if isErr || !strings.Contains(artsText, "metrics.json") {
		t.Fatalf("list_artifacts unexpected: isErr=%v text=%s", isErr, artsText)
	}

	dlDir := t.TempDir()
	fetchText, isErr := callTool(t, mcpSrv, 10, "fetch_artifacts", map[string]any{
		"job_id":   jobOk.ID,
		"dest_dir": dlDir,
		"patterns": []string{"*.json"},
	})
	if isErr || !strings.Contains(fetchText, "metrics.json") {
		t.Fatalf("fetch_artifacts failed: isErr=%v text=%s", isErr, fetchText)
	}
	if _, err := os.Stat(filepath.Join(dlDir, "metrics.json")); err != nil {
		t.Fatalf("expected metrics.json downloaded: %v", err)
	}

	// 7) Process-tree cancellation: spawn parent + child sleep process, cancel_job, verify 0 orphans.
	pidFile := filepath.Join(t.TempDir(), "pids.txt")
	runTreeText, isErr := callTool(t, mcpSrv, 11, "run_job", map[string]any{
		"project_name": "demo_net",
		"command":      "python spawn_tree.py",
		"lane":         "cpu",
		"require_gpu":  false,
		"wait_seconds": 0,
		"env":          map[string]string{"PID_FILE": pidFile},
	})
	if isErr {
		t.Fatalf("run_job spawn_tree failed: %s", runTreeText)
	}
	var treeJob protocol.Job
	_ = json.Unmarshal([]byte(runTreeText), &treeJob)

	deadline := time.Now().Add(10 * time.Second)
	var pidContent string
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(pidFile); err == nil && strings.Contains(string(b), ",") {
			pidContent = strings.TrimSpace(string(b))
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if pidContent == "" {
		t.Fatalf("timed out waiting for child process pid file")
	}
	parts := strings.Split(pidContent, ",")
	parentPID, _ := strconv.Atoi(parts[0])
	childPID, _ := strconv.Atoi(parts[1])

	cancelText, isErr := callTool(t, mcpSrv, 12, "cancel_job", map[string]any{"job_id": treeJob.ID})
	if isErr {
		t.Fatalf("cancel_job failed: %s", cancelText)
	}
	var canceledJob protocol.Job
	_ = json.Unmarshal([]byte(cancelText), &canceledJob)
	if canceledJob.Status != "canceled" {
		t.Fatalf("expected canceled status, got %+v", canceledJob)
	}

	// Give OS brief moment to reap handles, then verify both parent & child PIDs are gone.
	time.Sleep(250 * time.Millisecond)
	if isPIDAlive(parentPID) {
		t.Fatalf("parent PID %d still alive after cancel_job", parentPID)
	}
	if isPIDAlive(childPID) {
		t.Fatalf("orphan child PID %d still alive after cancel_job", childPID)
	}
}

func isPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	out, err := exec.Command("tasklist", "/FI", fmt.Sprintf("PID eq %d", pid), "/FO", "CSV", "/NH").Output()
	if err != nil {
		return false
	}
	return strings.Contains(string(out), fmt.Sprintf(`"%d"`, pid))
}
