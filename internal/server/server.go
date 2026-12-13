package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"remote-compute-mcp/internal/auth"
	"remote-compute-mcp/internal/protocol"
	"remote-compute-mcp/internal/runner"
	"remote-compute-mcp/internal/store"
	"remote-compute-mcp/internal/syncer"
	"remote-compute-mcp/internal/telemetry"
)

// ServerConfig configures the worker HTTP REST handler.
type ServerConfig struct {
	DataDir      string
	Token        string
	MaxSyncBytes int64
}

// NewHandler constructs the authenticated /v1/* HTTP router.
func NewHandler(cfg ServerConfig, st *store.Store, tel *telemetry.Collector, sched *runner.Scheduler) http.Handler {
	if cfg.MaxSyncBytes <= 0 {
		cfg.MaxSyncBytes = 512 * 1024 * 1024 // 512 MiB default per sync request
	}
	s := &workerHTTP{
		cfg:   cfg,
		store: st,
		tel:   tel,
		sched: sched,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health", s.handleHealth)
	mux.HandleFunc("POST /v1/projects/{name}/manifest", s.handleProjectManifest)
	mux.HandleFunc("POST /v1/projects/{name}/sync", s.handleProjectSync)
	mux.HandleFunc("POST /v1/jobs", s.handleCreateJob)
	mux.HandleFunc("GET /v1/jobs", s.handleListJobs)
	mux.HandleFunc("GET /v1/jobs/{id}", s.handleGetJob)
	mux.HandleFunc("GET /v1/jobs/{id}/logs", s.handleGetLogs)
	mux.HandleFunc("POST /v1/jobs/{id}/cancel", s.handleCancelJob)
	mux.HandleFunc("GET /v1/jobs/{id}/artifacts", s.handleListArtifacts)
	mux.HandleFunc("GET /v1/jobs/{id}/artifacts/{path...}", s.handleDownloadArtifact)
	mux.HandleFunc("DELETE /v1/jobs/{id}", s.handleDeleteJob)

	return auth.Middleware(cfg.Token, mux)
}

type workerHTTP struct {
	cfg   ServerConfig
	store *store.Store
	tel   *telemetry.Collector
	sched *runner.Scheduler
}

func (s *workerHTTP) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.tel.Snapshot(s.sched.QueueInfo()))
}

func (s *workerHTTP) handleProjectManifest(w http.ResponseWriter, r *http.Request) {
	project := r.PathValue("name")
	if err := auth.ValidateProjectName(project); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_project", err.Error())
		return
	}

	var req protocol.ManifestRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32*1024*1024))
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", err.Error())
		return
	}
	for _, f := range req.Files {
		if _, err := auth.SafeJoin(s.workspaceDir(project), f.Path); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_path", err.Error())
			return
		}
	}

	resp, err := syncer.DiffRemote(s.workspaceDir(project), s.syncCachePath(project), req.Files)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "manifest_diff_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *workerHTTP) handleProjectSync(w http.ResponseWriter, r *http.Request) {
	project := r.PathValue("name")
	if err := auth.ValidateProjectName(project); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_project", err.Error())
		return
	}

	start := time.Now()
	wsDir := s.workspaceDir(project)
	writtenCount, deletedCount, bytesRecvd, bytesWritten, err := syncer.ApplySyncStream(
		r.Body,
		wsDir,
		s.syncCachePath(project),
		s.cfg.MaxSyncBytes,
	)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, auth.ErrInvalidPath) {
			status = http.StatusBadRequest
		}
		writeError(w, status, "sync_failed", err.Error())
		return
	}

	_ = s.store.UpsertProject(store.ProjectRecord{
		Name:      project,
		RootPath:  wsDir,
		UpdatedAt: time.Now().Unix(),
	})

	writeJSON(w, http.StatusOK, protocol.SyncResponse{
		Project:       project,
		FilesWritten:  writtenCount,
		FilesDeleted:  deletedCount,
		BytesReceived: bytesRecvd,
		BytesWritten:  bytesWritten,
		DurationMs:    time.Since(start).Milliseconds(),
	})
}

func (s *workerHTTP) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req protocol.CreateJobRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024*1024))
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", err.Error())
		return
	}

	waitSec := 0
	if raw := r.URL.Query().Get("wait"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			writeError(w, http.StatusBadRequest, "invalid_wait", "wait must be a non-negative integer")
			return
		}
		if v > 120 {
			v = 120
		}
		waitSec = v
	}

	job, err := s.sched.Submit(r.Context(), req, time.Duration(waitSec)*time.Second)
	if err != nil {
		switch {
		case errors.Is(err, runner.ErrInvalidRequest):
			writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		case errors.Is(err, runner.ErrProjectNotFound):
			writeError(w, http.StatusNotFound, "project_not_found", err.Error())
		case errors.Is(err, runner.ErrNoGPU):
			writeError(w, http.StatusConflict, "gpu_unavailable", err.Error())
		default:
			writeError(w, http.StatusInternalServerError, "submit_failed", err.Error())
		}
		return
	}

	code := http.StatusAccepted
	if job.Status != "queued" && job.Status != "running" {
		code = http.StatusOK
	}
	writeJSON(w, code, job)
}

func (s *workerHTTP) handleListJobs(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	limit := 20
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			limit = v
		}
	}
	jobs, err := s.store.ListJobs(status, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list_jobs_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, protocol.JobListResponse{Jobs: jobs})
}

func (s *workerHTTP) handleGetJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	tailLines := 80
	if raw := r.URL.Query().Get("tail"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			tailLines = v
		}
	}

	job, err := s.sched.GetJob(jobID, tailLines)
	if err != nil {
		mapLookupErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *workerHTTP) handleGetLogs(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	var offset int64
	if raw := r.URL.Query().Get("offset"); raw != "" {
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil && v >= 0 {
			offset = v
		}
	}
	limit := 64 * 1024
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			limit = v
		}
	}
	tailLines := 0
	if raw := r.URL.Query().Get("tail"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			tailLines = v
		}
	}

	resp, err := s.sched.ReadLogs(jobID, offset, limit, tailLines)
	if err != nil {
		mapLookupErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *workerHTTP) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	job, err := s.sched.Cancel(jobID)
	if err != nil {
		mapLookupErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *workerHTTP) handleListArtifacts(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	if err := auth.ValidateJobID(jobID); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_job_id", err.Error())
		return
	}
	if _, err := s.sched.GetJob(jobID, 0); err != nil {
		mapLookupErr(w, err)
		return
	}
	arts, err := s.store.ListArtifacts(jobID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list_artifacts_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, protocol.ArtifactsListResponse{
		JobID:     jobID,
		Artifacts: arts,
	})
}

func (s *workerHTTP) handleDownloadArtifact(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	if err := auth.ValidateJobID(jobID); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_job_id", err.Error())
		return
	}
	relPath := r.PathValue("path")
	artifactsDir := filepath.Join(s.cfg.DataDir, "runs", jobID, "artifacts")
	target, err := auth.SafeJoin(artifactsDir, relPath)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_path", err.Error())
		return
	}

	f, err := os.Open(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			writeError(w, http.StatusNotFound, "artifact_not_found", "artifact not found")
			return
		}
		writeError(w, http.StatusInternalServerError, "open_artifact_failed", err.Error())
		return
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil || info.IsDir() {
		writeError(w, http.StatusNotFound, "artifact_not_found", "artifact is not a file")
		return
	}

	http.ServeContent(w, r, filepath.Base(target), info.ModTime(), f)
}

func (s *workerHTTP) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	if err := auth.ValidateJobID(jobID); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_job_id", err.Error())
		return
	}
	job, err := s.sched.GetJob(jobID, 0)
	if err != nil {
		mapLookupErr(w, err)
		return
	}
	if job.Status == "queued" || job.Status == "running" {
		writeError(w, http.StatusConflict, "job_active", "cannot delete an active job; cancel it first")
		return
	}
	_ = os.RemoveAll(filepath.Join(s.cfg.DataDir, "runs", jobID))
	if err := s.store.DeleteJob(jobID); err != nil {
		mapLookupErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": jobID})
}

func (s *workerHTTP) workspaceDir(project string) string {
	return filepath.Join(s.cfg.DataDir, "workspaces", project)
}

func (s *workerHTTP) syncCachePath(project string) string {
	return filepath.Join(s.cfg.DataDir, "sync-cache", project+".json")
}

func mapLookupErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, auth.ErrInvalidPath):
		writeError(w, http.StatusBadRequest, "invalid_id", err.Error())
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, protocol.ErrorResponse{
		Code:  code,
		Error: strings.TrimSpace(msg),
	})
}
