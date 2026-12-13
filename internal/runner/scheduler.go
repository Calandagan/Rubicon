package runner

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"remote-compute-mcp/internal/auth"
	"remote-compute-mcp/internal/protocol"
	"remote-compute-mcp/internal/store"
	"remote-compute-mcp/internal/syncer"
	"remote-compute-mcp/internal/telemetry"
)

var (
	// ErrNoGPU is returned when require_gpu=true on a host with no active GPU ML accelerator.
	ErrNoGPU = errors.New("no GPU ML accelerator available on worker")
	// ErrProjectNotFound is returned when a job targets a project that has not been synced yet.
	ErrProjectNotFound = errors.New("project workspace not found")
	// ErrInvalidRequest indicates invalid job parameters.
	ErrInvalidRequest = errors.New("invalid job request")
)

// Config configures the two-lane job scheduler.
type Config struct {
	DataDir        string
	DatasetsDir    string
	GPUConcurrency int
	CPUConcurrency int
	MaxLogBytes    int64
	MaxRuns        int
	MaxRunsBytes   int64
	DefaultPython  string
	DefaultEnv     map[string]string
}

type activeJob struct {
	mu       sync.Mutex
	job      protocol.Job
	ring     *RingBuffer
	managed  *ManagedProcess
	waitDone chan struct{}
	done     chan struct{}
	cancelCh chan struct{}
	canceled bool
}

// Scheduler manages GPU and CPU execution lanes with zero-polling waits and full process-tree cancellation.
type Scheduler struct {
	cfg       Config
	store     *store.Store
	telemetry *telemetry.Collector

	gpuSem chan struct{}
	cpuSem chan struct{}

	mu         sync.RWMutex
	active     map[string]*activeJob
	gpuRunning int32
	gpuQueued  int32
	cpuRunning int32
	cpuQueued  int32
}

// NewScheduler initializes the two-lane scheduler.
func NewScheduler(cfg Config, st *store.Store, tel *telemetry.Collector) *Scheduler {
	if cfg.GPUConcurrency <= 0 {
		cfg.GPUConcurrency = 1
	}
	if cfg.CPUConcurrency <= 0 {
		cfg.CPUConcurrency = 2
	}
	if cfg.MaxLogBytes <= 0 {
		cfg.MaxLogBytes = 50 * 1024 * 1024
	}
	if cfg.MaxRuns <= 0 {
		cfg.MaxRuns = 30
	}
	if cfg.MaxRunsBytes <= 0 {
		cfg.MaxRunsBytes = 20 * 1024 * 1024 * 1024
	}

	return &Scheduler{
		cfg:       cfg,
		store:     st,
		telemetry: tel,
		gpuSem:    make(chan struct{}, cfg.GPUConcurrency),
		cpuSem:    make(chan struct{}, cfg.CPUConcurrency),
		active:    make(map[string]*activeJob),
	}
}

// QueueInfo returns a snapshot of running and queued job counts per lane.
func (s *Scheduler) QueueInfo() protocol.QueueInfo {
	return protocol.QueueInfo{
		GPURunning:     int(atomic.LoadInt32(&s.gpuRunning)),
		GPUQueued:      int(atomic.LoadInt32(&s.gpuQueued)),
		CPURunning:     int(atomic.LoadInt32(&s.cpuRunning)),
		CPUQueued:      int(atomic.LoadInt32(&s.cpuQueued)),
		GPUConcurrency: s.cfg.GPUConcurrency,
		CPUConcurrency: s.cfg.CPUConcurrency,
	}
}

// Submit validates, persists, and schedules a compute job, optionally waiting up to wait for completion.
func (s *Scheduler) Submit(ctx context.Context, req protocol.CreateJobRequest, wait time.Duration) (protocol.Job, error) {
	if err := auth.ValidateProjectName(req.Project); err != nil {
		return protocol.Job{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	req.Command = strings.TrimSpace(req.Command)
	if req.Command == "" {
		return protocol.Job{}, fmt.Errorf("%w: command must not be empty", ErrInvalidRequest)
	}

	lane := strings.ToLower(strings.TrimSpace(req.Lane))
	if lane == "" {
		lane = "gpu"
	}
	if lane != "gpu" && lane != "cpu" {
		return protocol.Job{}, fmt.Errorf("%w: lane must be 'gpu' or 'cpu'", ErrInvalidRequest)
	}

	requireGPU := lane == "gpu"
	if req.RequireGPU != nil {
		requireGPU = *req.RequireGPU
	}

	if requireGPU && !s.telemetry.HasGPU() {
		snap := s.telemetry.Snapshot(s.QueueInfo())
		return protocol.Job{}, fmt.Errorf(
			"%w: worker booted in %s (%s) with accelerators %v; reboot to CachyOS or set require_gpu=false",
			ErrNoGPU, snap.OS, snap.Distro, snap.Accelerators,
		)
	}

	workspaceDir := filepath.Join(s.cfg.DataDir, "workspaces", req.Project)
	if info, err := os.Stat(workspaceDir); err != nil || !info.IsDir() {
		return protocol.Job{}, fmt.Errorf("%w: %s (run sync_project first)", ErrProjectNotFound, req.Project)
	}

	timeoutSec := req.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = 3600
	}

	jobID := newJobID()
	now := time.Now().Unix()
	job := protocol.Job{
		ID:         jobID,
		Project:    req.Project,
		Command:    req.Command,
		Lane:       lane,
		RequireGPU: requireGPU,
		Status:     "queued",
		CreatedAt:  now,
	}

	if err := s.store.CreateJob(job); err != nil {
		return protocol.Job{}, err
	}

	aj := &activeJob{
		job:      job,
		ring:     NewRingBuffer(64 * 1024),
		waitDone: make(chan struct{}),
		done:     make(chan struct{}),
		cancelCh: make(chan struct{}),
	}

	s.mu.Lock()
	s.active[jobID] = aj
	s.mu.Unlock()

	if lane == "gpu" {
		atomic.AddInt32(&s.gpuQueued, 1)
	} else {
		atomic.AddInt32(&s.cpuQueued, 1)
	}

	go s.runLifecycle(aj, workspaceDir, req, time.Duration(timeoutSec)*time.Second)

	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-aj.done:
		case <-timer.C:
		case <-ctx.Done():
		}
	}

	return s.GetJob(jobID, 80)
}

func (s *Scheduler) runLifecycle(aj *activeJob, workspaceDir string, req protocol.CreateJobRequest, timeout time.Duration) {
	defer func() {
		close(aj.done)
		s.mu.Lock()
		delete(s.active, aj.job.ID)
		s.mu.Unlock()
		_, _ = s.store.PruneOldRuns(filepath.Join(s.cfg.DataDir, "runs"), s.cfg.MaxRuns, s.cfg.MaxRunsBytes)
	}()

	lane := aj.job.Lane
	sem := s.gpuSem
	if lane == "cpu" {
		sem = s.cpuSem
	}

	// Event-driven wait for lane slot or early cancellation.
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
		if lane == "gpu" {
			atomic.AddInt32(&s.gpuQueued, -1)
			atomic.AddInt32(&s.gpuRunning, 1)
			defer atomic.AddInt32(&s.gpuRunning, -1)
		} else {
			atomic.AddInt32(&s.cpuQueued, -1)
			atomic.AddInt32(&s.cpuRunning, 1)
			defer atomic.AddInt32(&s.cpuRunning, -1)
		}
	case <-aj.cancelCh:
		if lane == "gpu" {
			atomic.AddInt32(&s.gpuQueued, -1)
		} else {
			atomic.AddInt32(&s.cpuQueued, -1)
		}
		aj.mu.Lock()
		aj.job.Status = "canceled"
		aj.job.FinishedAt = time.Now().Unix()
		aj.job.Error = "canceled while queued"
		j := aj.job
		aj.mu.Unlock()
		_ = s.store.UpdateJob(j)
		return
	}

	runDir := filepath.Join(s.cfg.DataDir, "runs", aj.job.ID)
	artifactsDir := filepath.Join(runDir, "artifacts")
	if err := os.MkdirAll(artifactsDir, 0o755); err != nil {
		s.finishError(aj, fmt.Errorf("create run dir: %w", err))
		return
	}

	logPath := filepath.Join(runDir, "run.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		s.finishError(aj, fmt.Errorf("open run.log: %w", err))
		return
	}
	defer logFile.Close()

	writer := newCappedLogWriter(logFile, aj.ring, s.cfg.MaxLogBytes)
	cmd := buildShellCommand(req.Command)
	cmd.Dir = workspaceDir
	cmd.Env = s.buildJobEnv(workspaceDir, artifactsDir, aj.job.ID, req)
	cmd.Stdout = writer
	cmd.Stderr = writer

	startedAt := time.Now()
	aj.mu.Lock()
	aj.job.Status = "running"
	aj.job.StartedAt = startedAt.Unix()
	if aj.canceled {
		aj.mu.Unlock()
		s.finishCanceled(aj, startedAt, 0, writer.written)
		return
	}
	jRunning := aj.job
	aj.mu.Unlock()
	_ = s.store.UpdateJob(jRunning)

	managed, err := StartManaged(cmd)
	if err != nil {
		s.finishError(aj, fmt.Errorf("start process: %w", err))
		return
	}
	defer managed.Cleanup()

	aj.mu.Lock()
	aj.managed = managed
	alreadyCanceled := aj.canceled
	aj.mu.Unlock()

	waitErrCh := make(chan error, 1)
	go func() {
		waitErrCh <- cmd.Wait()
		close(aj.waitDone)
	}()

	if alreadyCanceled {
		managed.KillTree(3*time.Second, aj.waitDone)
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	var waitErr error
	var timedOut bool
	var canceled bool

	select {
	case waitErr = <-waitErrCh:
	case <-aj.cancelCh:
		canceled = true
		managed.KillTree(3*time.Second, aj.waitDone)
		waitErr = <-waitErrCh
	case <-timer.C:
		timedOut = true
		managed.KillTree(3*time.Second, aj.waitDone)
		waitErr = <-waitErrCh
	}

	// Re-check cancel flag in case Cancel raced just as the process exited.
	aj.mu.Lock()
	if aj.canceled {
		canceled = true
	}
	aj.mu.Unlock()

	finishedAt := time.Now()
	exitCode := extractExitCode(waitErr)

	arts, _ := indexArtifacts(artifactsDir)
	_ = s.store.ReplaceArtifacts(aj.job.ID, arts)

	aj.mu.Lock()
	aj.job.FinishedAt = finishedAt.Unix()
	aj.job.DurationMs = finishedAt.Sub(startedAt).Milliseconds()
	aj.job.LogBytes = writer.BytesWritten()
	aj.job.ExitCode = exitCode
	aj.job.Artifacts = arts

	switch {
	case canceled:
		aj.job.Status = "canceled"
		aj.job.Error = "job canceled"
	case timedOut:
		aj.job.Status = "timed_out"
		aj.job.Error = fmt.Sprintf("job exceeded timeout of %s", timeout)
	case waitErr != nil:
		aj.job.Status = "failed"
		aj.job.Error = waitErr.Error()
	default:
		aj.job.Status = "succeeded"
	}
	finalJob := aj.job
	aj.mu.Unlock()

	_ = s.store.UpdateJob(finalJob)
}

func (s *Scheduler) finishError(aj *activeJob, err error) {
	now := time.Now().Unix()
	aj.mu.Lock()
	aj.job.Status = "failed"
	aj.job.FinishedAt = now
	aj.job.ExitCode = -1
	aj.job.Error = err.Error()
	j := aj.job
	aj.mu.Unlock()
	_ = s.store.UpdateJob(j)
}

func (s *Scheduler) finishCanceled(aj *activeJob, started time.Time, exitCode int, logBytes int64) {
	now := time.Now()
	aj.mu.Lock()
	aj.job.Status = "canceled"
	aj.job.FinishedAt = now.Unix()
	aj.job.DurationMs = now.Sub(started).Milliseconds()
	aj.job.ExitCode = exitCode
	aj.job.LogBytes = logBytes
	aj.job.Error = "job canceled"
	j := aj.job
	aj.mu.Unlock()
	_ = s.store.UpdateJob(j)
}

// Cancel aborts a queued or running job and terminates its entire process tree.
func (s *Scheduler) Cancel(jobID string) (protocol.Job, error) {
	if err := auth.ValidateJobID(jobID); err != nil {
		return protocol.Job{}, err
	}

	s.mu.RLock()
	aj := s.active[jobID]
	s.mu.RUnlock()

	if aj == nil {
		return s.store.GetJob(jobID)
	}

	aj.mu.Lock()
	if !aj.canceled {
		aj.canceled = true
		close(aj.cancelCh)
	}
	aj.mu.Unlock()

	<-aj.done
	return s.GetJob(jobID, 80)
}

// Shutdown cancels all active and queued jobs during worker termination.
func (s *Scheduler) Shutdown(ctx context.Context) {
	s.mu.RLock()
	jobs := make([]*activeJob, 0, len(s.active))
	for _, aj := range s.active {
		jobs = append(jobs, aj)
	}
	s.mu.RUnlock()

	for _, aj := range jobs {
		aj.mu.Lock()
		if !aj.canceled {
			aj.canceled = true
			close(aj.cancelCh)
		}
		aj.mu.Unlock()
	}

	for _, aj := range jobs {
		select {
		case <-aj.done:
		case <-ctx.Done():
			return
		}
	}
}

// GetJob returns job metadata plus an optional log tail.
func (s *Scheduler) GetJob(jobID string, tailLines int) (protocol.Job, error) {
	if err := auth.ValidateJobID(jobID); err != nil {
		return protocol.Job{}, err
	}

	s.mu.RLock()
	aj := s.active[jobID]
	s.mu.RUnlock()

	if aj != nil {
		aj.mu.Lock()
		j := aj.job
		if tailLines > 0 {
			j.LogTail = aj.ring.TailLines(tailLines)
		}
		aj.mu.Unlock()
		if j.StartedAt > 0 && j.FinishedAt == 0 {
			j.DurationMs = time.Since(time.Unix(j.StartedAt, 0)).Milliseconds()
		}
		return j, nil
	}

	j, err := s.store.GetJob(jobID)
	if err != nil {
		return j, err
	}
	if tailLines > 0 {
		lr, err := s.ReadLogs(jobID, 0, 64*1024, tailLines)
		if err == nil {
			j.LogTail = lr.Content
		}
	}
	return j, nil
}

// ReadLogs returns incremental bytes from offset or the last tailLines of run.log.
func (s *Scheduler) ReadLogs(jobID string, offset int64, limit int, tailLines int) (protocol.LogsResponse, error) {
	if err := auth.ValidateJobID(jobID); err != nil {
		return protocol.LogsResponse{}, err
	}
	if limit <= 0 {
		limit = 64 * 1024
	}
	if limit > 512*1024 {
		limit = 512 * 1024
	}

	status := ""
	var ring *RingBuffer
	s.mu.RLock()
	if aj := s.active[jobID]; aj != nil {
		aj.mu.Lock()
		status = aj.job.Status
		ring = aj.ring
		aj.mu.Unlock()
	}
	s.mu.RUnlock()

	if status == "" {
		j, err := s.store.GetJob(jobID)
		if err != nil {
			return protocol.LogsResponse{}, err
		}
		status = j.Status
	}

	logPath := filepath.Join(s.cfg.DataDir, "runs", jobID, "run.log")
	f, err := os.Open(logPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return protocol.LogsResponse{JobID: jobID, Status: status}, nil
		}
		return protocol.LogsResponse{}, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return protocol.LogsResponse{}, err
	}
	totalBytes := info.Size()

	// Fast path: when querying tail of an active job without explicit offset, read from 64 KB ring buffer.
	if tailLines > 0 && offset <= 0 && ring != nil {
		return protocol.LogsResponse{
			JobID:      jobID,
			Status:     status,
			Offset:     totalBytes,
			NextOffset: totalBytes,
			TotalBytes: totalBytes,
			Truncated:  totalBytes > int64(ring.cap),
			Content:    ring.TailLines(tailLines),
		}, nil
	}

	if tailLines > 0 && offset <= 0 {
		start := totalBytes - int64(limit)
		truncated := false
		if start < 0 {
			start = 0
		} else if start > 0 {
			truncated = true
		}
		if _, err := f.Seek(start, io.SeekStart); err != nil {
			return protocol.LogsResponse{}, err
		}
		data, err := io.ReadAll(io.LimitReader(f, int64(limit)))
		if err != nil {
			return protocol.LogsResponse{}, err
		}
		lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
		if len(lines) > 0 && lines[len(lines)-1] == "" {
			lines = lines[:len(lines)-1]
		}
		if len(lines) > tailLines {
			lines = lines[len(lines)-tailLines:]
			truncated = true
		}
		return protocol.LogsResponse{
			JobID:      jobID,
			Status:     status,
			Offset:     start,
			NextOffset: totalBytes,
			TotalBytes: totalBytes,
			Truncated:  truncated,
			Content:    strings.Join(lines, "\n"),
		}, nil
	}

	if offset < 0 {
		offset = 0
	}
	if offset >= totalBytes {
		return protocol.LogsResponse{
			JobID:      jobID,
			Status:     status,
			Offset:     totalBytes,
			NextOffset: totalBytes,
			TotalBytes: totalBytes,
		}, nil
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return protocol.LogsResponse{}, err
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)))
	if err != nil {
		return protocol.LogsResponse{}, err
	}
	nextOffset := offset + int64(len(data))
	return protocol.LogsResponse{
		JobID:      jobID,
		Status:     status,
		Offset:     offset,
		NextOffset: nextOffset,
		TotalBytes: totalBytes,
		Truncated:  nextOffset < totalBytes,
		Content:    string(data),
	}, nil
}

func (s *Scheduler) buildJobEnv(workspaceDir, artifactsDir, jobID string, req protocol.CreateJobRequest) []string {
	envMap := make(map[string]string)
	var envOrder []string
	setEnv := func(k, v string) {
		if _, exists := envMap[k]; !exists {
			envOrder = append(envOrder, k)
		}
		envMap[k] = v
	}

	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			setEnv(k, v)
		}
	}

	for k, v := range s.cfg.DefaultEnv {
		setEnv(k, v)
	}

	// Auto-detect project virtual environment or use explicit python_env / WORKER_DEFAULT_PYTHON.
	if venvDir, binDir := s.resolvePythonVenv(workspaceDir, req.Project, req.PythonEnv); binDir != "" {
		if venvDir != "" {
			setEnv("VIRTUAL_ENV", venvDir)
		}
		curPath := envMap["PATH"]
		if curPath == "" {
			curPath = envMap["Path"]
		}
		newPath := binDir
		if curPath != "" {
			newPath = binDir + string(os.PathListSeparator) + curPath
		}
		setEnv("PATH", newPath)
		if runtime.GOOS == "windows" {
			setEnv("Path", newPath)
		}
	}

	setEnv("PYTHONUNBUFFERED", "1")
	setEnv("COMPUTE_JOB_ID", jobID)
	setEnv("COMPUTE_ARTIFACTS_DIR", artifactsDir)
	if s.cfg.DatasetsDir != "" {
		setEnv("COMPUTE_DATASETS_DIR", s.cfg.DatasetsDir)
	}

	for k, v := range req.Env {
		setEnv(k, v)
	}

	out := make([]string, 0, len(envOrder))
	for _, k := range envOrder {
		out = append(out, k+"="+envMap[k])
	}
	return out
}

func (s *Scheduler) resolvePythonVenv(workspaceDir, projectName, reqPythonEnv string) (venvRoot, binDir string) {
	candidates := make([]string, 0, 5)
	if strings.TrimSpace(reqPythonEnv) != "" {
		candidates = append(candidates, reqPythonEnv)
	}
	if p, err := s.store.GetProject(projectName); err == nil && p.PythonBin != "" {
		candidates = append(candidates, p.PythonBin)
	}
	candidates = append(candidates,
		filepath.Join(workspaceDir, ".venv"),
		filepath.Join(workspaceDir, "venv"),
	)
	if strings.TrimSpace(s.cfg.DefaultPython) != "" {
		candidates = append(candidates, s.cfg.DefaultPython)
	}

	for _, cand := range candidates {
		cand = strings.TrimSpace(cand)
		if cand == "" {
			continue
		}
		if !filepath.IsAbs(cand) {
			if joined, err := auth.SafeJoin(workspaceDir, cand); err == nil {
				cand = joined
			}
		}

		// Direct python executable path.
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			dir := filepath.Dir(cand)
			parent := filepath.Dir(dir)
			base := strings.ToLower(filepath.Base(dir))
			if base == "bin" || base == "scripts" {
				return parent, dir
			}
			return "", dir
		}

		// Venv root directory.
		sub := "bin"
		pyName := "python"
		if runtime.GOOS == "windows" {
			sub = "Scripts"
			pyName = "python.exe"
		}
		bDir := filepath.Join(cand, sub)
		if info, err := os.Stat(filepath.Join(bDir, pyName)); err == nil && !info.IsDir() {
			return cand, bDir
		}
		if runtime.GOOS != "windows" {
			if info, err := os.Stat(filepath.Join(bDir, "python3")); err == nil && !info.IsDir() {
				return cand, bDir
			}
		}
	}
	return "", ""
}

func buildShellCommand(command string) *exec.Cmd {
	if runtime.GOOS == "windows" {
		return exec.Command("cmd", "/C", command)
	}
	return exec.Command("sh", "-c", command)
}

func extractExitCode(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

func indexArtifacts(artifactsDir string) ([]protocol.ArtifactInfo, error) {
	out := make([]protocol.ArtifactInfo, 0)
	buf := syncer.GetBuffer()
	defer syncer.PutBuffer(buf)

	err := filepath.WalkDir(artifactsDir, func(fullPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || fullPath == artifactsDir {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		rel, err := filepath.Rel(artifactsDir, fullPath)
		if err != nil {
			return nil
		}
		sum, err := hashArtifact(fullPath, *buf)
		if err != nil {
			sum = ""
		}
		out = append(out, protocol.ArtifactInfo{
			RelPath: filepath.ToSlash(rel),
			Size:    info.Size(),
			SHA256:  sum,
		})
		return nil
	})
	sort.Slice(out, func(i, j int) bool {
		return out[i].RelPath < out[j].RelPath
	})
	return out, err
}

func hashArtifact(path string, buf []byte) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func newJobID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("job_%s_%s", time.Now().Format("20060102_150405"), hex.EncodeToString(b[:]))
}

type cappedLogWriter struct {
	mu          sync.Mutex
	file        *os.File
	ring        *RingBuffer
	maxBytes    int64
	written     int64
	truncatedMsg bool
}

func newCappedLogWriter(file *os.File, ring *RingBuffer, maxBytes int64) *cappedLogWriter {
	return &cappedLogWriter{
		file:     file,
		ring:     ring,
		maxBytes: maxBytes,
	}
}

func (w *cappedLogWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	origLen := len(p)
	if w.maxBytes > 0 && w.written >= w.maxBytes {
		return origLen, nil
	}

	slice := p
	hitCap := false
	if w.maxBytes > 0 && w.written+int64(len(p)) > w.maxBytes {
		rem := w.maxBytes - w.written
		slice = p[:rem]
		hitCap = true
	}

	if len(slice) > 0 {
		_, _ = w.file.Write(slice)
		_, _ = w.ring.Write(slice)
		w.written += int64(len(slice))
	}
	if hitCap && !w.truncatedMsg {
		w.truncatedMsg = true
		notice := []byte("\n[remote-compute-worker] run.log size limit reached; further output suppressed\n")
		_, _ = w.file.Write(notice)
		_, _ = w.ring.Write(notice)
	}
	return origLen, nil
}

func (w *cappedLogWriter) BytesWritten() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written
}
