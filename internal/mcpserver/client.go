package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"remote-compute-mcp/internal/auth"
	"remote-compute-mcp/internal/protocol"
	"remote-compute-mcp/internal/syncer"
)

// Client communicates with compute-worker over HTTP using streaming I/O.
type Client struct {
	baseURL    string
	token      string
	httpClient *http.Client
}

// WorkerHTTPError captures a structured HTTP error response from compute-worker.
type WorkerHTTPError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *WorkerHTTPError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("worker HTTP %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("worker HTTP %d: %s", e.StatusCode, e.Message)
}

// NewClient constructs a worker HTTP client.
func NewClient(baseURL, token string) *Client {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	return &Client{
		baseURL: baseURL,
		token:   token,
		httpClient: &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:        8,
				IdleConnTimeout:     60 * time.Second,
				DisableCompression:  true,
				ResponseHeaderTimeout: 130 * time.Second,
			},
		},
	}
}

func (c *Client) Health(ctx context.Context) (protocol.HealthResponse, error) {
	var resp protocol.HealthResponse
	err := c.doJSON(ctx, http.MethodGet, "/v1/health", nil, &resp)
	return resp, err
}

// SyncResult summarizes an incremental sync_project operation.
type SyncResult struct {
	Project        string   `json:"project"`
	TotalLocal     int      `json:"total_local"`
	Unchanged      int      `json:"unchanged"`
	UploadedCount  int      `json:"uploaded_count"`
	UploadedFiles  []string `json:"uploaded_files,omitempty"`
	DeletedCount   int      `json:"deleted_count"`
	BytesSent      int64    `json:"bytes_sent"`
	BytesWritten   int64    `json:"bytes_written"`
	DurationMs     int64    `json:"duration_ms"`
}

func (c *Client) SyncProject(ctx context.Context, localDir, projectName string, deleteExtra bool) (SyncResult, error) {
	if err := auth.ValidateProjectName(projectName); err != nil {
		return SyncResult{}, err
	}
	absLocal, err := filepath.Abs(localDir)
	if err != nil {
		return SyncResult{}, err
	}
	info, err := os.Stat(absLocal)
	if err != nil || !info.IsDir() {
		return SyncResult{}, fmt.Errorf("local_path %q is not an accessible directory", absLocal)
	}

	start := time.Now()
	localFiles, err := syncer.BuildLocalManifest(absLocal)
	if err != nil {
		return SyncResult{}, fmt.Errorf("scan local project: %w", err)
	}

	var manifestResp protocol.ManifestResponse
	err = c.doJSON(ctx, http.MethodPost, "/v1/projects/"+url.PathEscape(projectName)+"/manifest", protocol.ManifestRequest{
		Files: localFiles,
	}, &manifestResp)
	if err != nil {
		return SyncResult{}, err
	}

	byPath := make(map[string]protocol.ManifestFile, len(localFiles))
	for _, f := range localFiles {
		byPath[f.Path] = f
	}
	neededFiles := make([]protocol.ManifestFile, 0, len(manifestResp.Needed))
	for _, p := range manifestResp.Needed {
		if mf, ok := byPath[p]; ok {
			neededFiles = append(neededFiles, mf)
		}
	}

	var deletes []string
	if deleteExtra {
		deletes = manifestResp.Extra
	}

	if len(neededFiles) == 0 && len(deletes) == 0 {
		// Still ensure project record exists if workspace wasn't registered yet.
		if manifestResp.TotalLocal == 0 {
			var syncResp protocol.SyncResponse
			_ = c.streamSync(ctx, projectName, absLocal, nil, nil, &syncResp)
		}
		return SyncResult{
			Project:    projectName,
			TotalLocal: manifestResp.TotalLocal,
			Unchanged:  manifestResp.Unchanged,
			DurationMs: time.Since(start).Milliseconds(),
		}, nil
	}

	var syncResp protocol.SyncResponse
	if err := c.streamSync(ctx, projectName, absLocal, neededFiles, deletes, &syncResp); err != nil {
		return SyncResult{}, err
	}

	uploadedSample := manifestResp.Needed
	if len(uploadedSample) > 25 {
		uploadedSample = append(append([]string(nil), uploadedSample[:25]...), fmt.Sprintf("... (+%d more)", len(uploadedSample)-25))
	}

	return SyncResult{
		Project:       projectName,
		TotalLocal:    manifestResp.TotalLocal,
		Unchanged:     manifestResp.Unchanged,
		UploadedCount: syncResp.FilesWritten,
		UploadedFiles: uploadedSample,
		DeletedCount:  syncResp.FilesDeleted,
		BytesSent:     syncResp.BytesReceived,
		BytesWritten:  syncResp.BytesWritten,
		DurationMs:    time.Since(start).Milliseconds(),
	}, nil
}

func (c *Client) streamSync(ctx context.Context, projectName, localRoot string, files []protocol.ManifestFile, deletes []string, out *protocol.SyncResponse) error {
	pr, pw := io.Pipe()
	go func() {
		_, err := syncer.WriteSyncStream(pw, localRoot, files, deletes)
		_ = pw.CloseWithError(err)
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/projects/"+url.PathEscape(projectName)+"/sync", pr)
	if err != nil {
		_ = pr.Close()
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/x-remote-compute-sync")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return wrapNetErr(c.baseURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return decodeWorkerError(resp)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *Client) RunJob(ctx context.Context, req protocol.CreateJobRequest, waitSeconds int) (protocol.Job, error) {
	path := "/v1/jobs"
	if waitSeconds > 0 {
		path += "?wait=" + strconv.Itoa(waitSeconds)
	}
	var job protocol.Job
	err := c.doJSON(ctx, http.MethodPost, path, req, &job)
	if err == nil && job.LogTail != "" {
		job.LogTail = CleanLogs(job.LogTail)
	}
	return job, err
}

func (c *Client) GetJob(ctx context.Context, jobID string, logOffset int64, tailLines int) (protocol.Job, *protocol.LogsResponse, error) {
	if err := auth.ValidateJobID(jobID); err != nil {
		return protocol.Job{}, nil, err
	}
	var job protocol.Job
	q := ""
	if tailLines > 0 {
		q = "?tail=" + strconv.Itoa(tailLines)
	} else {
		q = "?tail=0"
	}
	if err := c.doJSON(ctx, http.MethodGet, "/v1/jobs/"+url.PathEscape(jobID)+q, nil, &job); err != nil {
		return protocol.Job{}, nil, err
	}
	if job.LogTail != "" {
		job.LogTail = CleanLogs(job.LogTail)
	}

	if logOffset > 0 {
		var logs protocol.LogsResponse
		logPath := fmt.Sprintf("/v1/jobs/%s/logs?offset=%d&limit=65536", url.PathEscape(jobID), logOffset)
		if err := c.doJSON(ctx, http.MethodGet, logPath, nil, &logs); err != nil {
			return job, nil, err
		}
		logs.Content = CleanLogs(logs.Content)
		return job, &logs, nil
	}
	return job, nil, nil
}

func (c *Client) ListJobs(ctx context.Context, status string, limit int) (protocol.JobListResponse, error) {
	v := url.Values{}
	if status != "" {
		v.Set("status", status)
	}
	if limit > 0 {
		v.Set("limit", strconv.Itoa(limit))
	}
	p := "/v1/jobs"
	if enc := v.Encode(); enc != "" {
		p += "?" + enc
	}
	var out protocol.JobListResponse
	err := c.doJSON(ctx, http.MethodGet, p, nil, &out)
	return out, err
}

func (c *Client) CancelJob(ctx context.Context, jobID string) (protocol.Job, error) {
	if err := auth.ValidateJobID(jobID); err != nil {
		return protocol.Job{}, err
	}
	var job protocol.Job
	err := c.doJSON(ctx, http.MethodPost, "/v1/jobs/"+url.PathEscape(jobID)+"/cancel", map[string]any{}, &job)
	if err == nil && job.LogTail != "" {
		job.LogTail = CleanLogs(job.LogTail)
	}
	return job, err
}

func (c *Client) ListArtifacts(ctx context.Context, jobID string) (protocol.ArtifactsListResponse, error) {
	if err := auth.ValidateJobID(jobID); err != nil {
		return protocol.ArtifactsListResponse{}, err
	}
	var out protocol.ArtifactsListResponse
	err := c.doJSON(ctx, http.MethodGet, "/v1/jobs/"+url.PathEscape(jobID)+"/artifacts", nil, &out)
	return out, err
}

// FetchArtifactsResult summarizes artifact downloads onto PC 1.
type FetchArtifactsResult struct {
	JobID      string   `json:"job_id"`
	DestDir    string   `json:"dest_dir"`
	Downloaded []string `json:"downloaded"`
	Skipped    []string `json:"skipped,omitempty"`
	TotalBytes int64    `json:"total_bytes"`
}

func (c *Client) FetchArtifacts(ctx context.Context, jobID, destDir string, patterns []string, maxFileMB int) (FetchArtifactsResult, error) {
	if err := auth.ValidateJobID(jobID); err != nil {
		return FetchArtifactsResult{}, err
	}
	if len(patterns) == 0 {
		patterns = []string{"*"}
	}
	if maxFileMB <= 0 {
		maxFileMB = 500
	}
	maxBytes := int64(maxFileMB) * 1024 * 1024

	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return FetchArtifactsResult{}, err
	}
	if err := os.MkdirAll(absDest, 0o755); err != nil {
		return FetchArtifactsResult{}, err
	}

	listed, err := c.ListArtifacts(ctx, jobID)
	if err != nil {
		return FetchArtifactsResult{}, err
	}

	res := FetchArtifactsResult{
		JobID:      jobID,
		DestDir:    absDest,
		Downloaded: make([]string, 0),
		Skipped:    make([]string, 0),
	}

	buf := syncer.GetBuffer()
	defer syncer.PutBuffer(buf)

	for _, art := range listed.Artifacts {
		if !matchAnyPattern(art.RelPath, patterns) {
			continue
		}
		if art.Size > maxBytes {
			res.Skipped = append(res.Skipped, fmt.Sprintf("%s (%.1f MiB > limit %d MiB)", art.RelPath, float64(art.Size)/(1024*1024), maxFileMB))
			continue
		}

		localTarget, err := auth.SafeJoin(absDest, art.RelPath)
		if err != nil {
			return res, err
		}
		if err := os.MkdirAll(filepath.Dir(localTarget), 0o755); err != nil {
			return res, err
		}

		escapedSegs := strings.Split(art.RelPath, "/")
		for i := range escapedSegs {
			escapedSegs[i] = url.PathEscape(escapedSegs[i])
		}
		dlURL := fmt.Sprintf("%s/v1/jobs/%s/artifacts/%s", c.baseURL, url.PathEscape(jobID), strings.Join(escapedSegs, "/"))

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
		if err != nil {
			return res, err
		}
		req.Header.Set("Authorization", "Bearer "+c.token)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return res, wrapNetErr(c.baseURL, err)
		}
		if resp.StatusCode >= 400 {
			werr := decodeWorkerError(resp)
			_ = resp.Body.Close()
			return res, werr
		}

		tmp, err := os.CreateTemp(filepath.Dir(localTarget), ".dl-tmp-*")
		if err != nil {
			_ = resp.Body.Close()
			return res, err
		}
		tmpName := tmp.Name()
		n, copyErr := io.CopyBuffer(tmp, io.LimitReader(resp.Body, maxBytes+1), *buf)
		_ = resp.Body.Close()
		closeErr := tmp.Close()
		if copyErr != nil || closeErr != nil || n > maxBytes {
			_ = os.Remove(tmpName)
			if copyErr != nil {
				return res, copyErr
			}
			if closeErr != nil {
				return res, closeErr
			}
			res.Skipped = append(res.Skipped, fmt.Sprintf("%s (exceeded %d MiB during download)", art.RelPath, maxFileMB))
			continue
		}
		if err := os.Rename(tmpName, localTarget); err != nil {
			_ = os.Remove(tmpName)
			return res, err
		}
		res.Downloaded = append(res.Downloaded, art.RelPath)
		res.TotalBytes += n
	}

	return res, nil
}

func matchAnyPattern(relSlash string, patterns []string) bool {
	base := path.Base(relSlash)
	for _, p := range patterns {
		p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
		if p == "" {
			continue
		}
		if p == "*" || p == "**" {
			return true
		}
		if ok, _ := path.Match(p, relSlash); ok {
			return true
		}
		if !strings.Contains(p, "/") {
			if ok, _ := path.Match(p, base); ok {
				return true
			}
		}
	}
	return false
}

func (c *Client) doJSON(ctx context.Context, method, relPath string, body any, out any) error {
	var bodyReader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+relPath, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return wrapNetErr(c.baseURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return decodeWorkerError(resp)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func decodeWorkerError(resp *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
	var er protocol.ErrorResponse
	if json.Unmarshal(b, &er) == nil && er.Error != "" {
		return &WorkerHTTPError{
			StatusCode: resp.StatusCode,
			Code:       er.Code,
			Message:    er.Error,
		}
	}
	return &WorkerHTTPError{
		StatusCode: resp.StatusCode,
		Message:    strings.TrimSpace(string(b)),
	}
}

func wrapNetErr(baseURL string, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("worker unreachable at %s (request timed out): %w", baseURL, err)
	}
	return fmt.Errorf("worker offline or unreachable at %s: %w", baseURL, err)
}
