package protocol

// WorkerVersion identifies the compute-worker protocol build.
const WorkerVersion = "0.1.0"

// HealthResponse is returned by GET /v1/health.
type HealthResponse struct {
	Status        string      `json:"status"`
	OS            string      `json:"os"`
	Distro        string      `json:"distro,omitempty"`
	Arch          string      `json:"arch"`
	Hostname      string      `json:"hostname"`
	Accelerators  []string    `json:"accelerators"`
	GPU           *GPUInfo    `json:"gpu,omitempty"`
	Memory        MemoryInfo  `json:"memory"`
	Queue         QueueInfo   `json:"queue"`
	UptimeSec     int64       `json:"uptime_sec"`
	WorkerVersion string      `json:"worker_version"`
}

// GPUInfo holds on-demand GPU telemetry without holding a GPU context.
type GPUInfo struct {
	Name        string  `json:"name,omitempty"`
	PCIID       string  `json:"pci_id,omitempty"`
	VRAMUsedMB  float64 `json:"vram_used_mb"`
	VRAMTotalMB float64 `json:"vram_total_mb"`
	VRAMFreeMB  float64 `json:"vram_free_mb"`
	BusyPercent int     `json:"busy_percent"`
	TempC       float64 `json:"temp_c"`
	PowerW      float64 `json:"power_w"`
}

// MemoryInfo holds host RAM statistics in MiB.
type MemoryInfo struct {
	TotalMB     int64 `json:"total_mb"`
	AvailableMB int64 `json:"available_mb"`
	UsedMB      int64 `json:"used_mb"`
}

// QueueInfo reports live scheduler occupancy and limits.
type QueueInfo struct {
	GPURunning     int `json:"gpu_running"`
	GPUQueued      int `json:"gpu_queued"`
	CPURunning     int `json:"cpu_running"`
	CPUQueued      int `json:"cpu_queued"`
	GPUConcurrency int `json:"gpu_concurrency"`
	CPUConcurrency int `json:"cpu_concurrency"`
}

// ManifestFile describes a single file in a project tree.
// Path always uses '/' forward slashes relative to the project root.
type ManifestFile struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	MTime  int64  `json:"mtime"`
	SHA256 string `json:"sha256"`
	Mode   uint32 `json:"mode"`
}

// ManifestRequest is sent to POST /v1/projects/{name}/manifest.
type ManifestRequest struct {
	Files []ManifestFile `json:"files"`
}

// ManifestResponse is returned by POST /v1/projects/{name}/manifest.
type ManifestResponse struct {
	Needed     []string `json:"needed"`
	Extra      []string `json:"extra"`
	TotalLocal int      `json:"total_local"`
	Unchanged  int      `json:"unchanged"`
}

// SyncResponse is returned by POST /v1/projects/{name}/sync.
type SyncResponse struct {
	Project       string `json:"project"`
	FilesWritten  int    `json:"files_written"`
	FilesDeleted  int    `json:"files_deleted"`
	BytesReceived int64  `json:"bytes_received"`
	BytesWritten  int64  `json:"bytes_written"`
	DurationMs    int64  `json:"duration_ms"`
}

// CreateJobRequest is sent to POST /v1/jobs.
type CreateJobRequest struct {
	Project    string            `json:"project"`
	Command    string            `json:"command"`
	Lane       string            `json:"lane,omitempty"`
	RequireGPU *bool             `json:"require_gpu,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	PythonEnv  string            `json:"python_env,omitempty"`
}

// Job represents a queued, running, or finished compute job.
type Job struct {
	ID         string         `json:"id"`
	Project    string         `json:"project"`
	Command    string         `json:"command"`
	Lane       string         `json:"lane"`
	RequireGPU bool           `json:"require_gpu"`
	Status     string         `json:"status"`
	ExitCode   int            `json:"exit_code"`
	CreatedAt  int64          `json:"created_at"`
	StartedAt  int64          `json:"started_at,omitempty"`
	FinishedAt int64          `json:"finished_at,omitempty"`
	DurationMs int64          `json:"duration_ms,omitempty"`
	LogBytes   int64          `json:"log_bytes"`
	Error      string         `json:"error,omitempty"`
	LogTail    string         `json:"log_tail,omitempty"`
	Artifacts  []ArtifactInfo `json:"artifacts,omitempty"`
}

// JobListResponse is returned by GET /v1/jobs.
type JobListResponse struct {
	Jobs []Job `json:"jobs"`
}

// LogsResponse is returned by GET /v1/jobs/{id}/logs.
type LogsResponse struct {
	JobID      string `json:"job_id"`
	Status     string `json:"status"`
	Offset     int64  `json:"offset"`
	NextOffset int64  `json:"next_offset"`
	TotalBytes int64  `json:"total_bytes"`
	Truncated  bool   `json:"truncated"`
	Content    string `json:"content"`
}

// ArtifactInfo describes an output file produced by a job.
type ArtifactInfo struct {
	RelPath string `json:"rel_path"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256,omitempty"`
}

// ArtifactsListResponse is returned by GET /v1/jobs/{id}/artifacts.
type ArtifactsListResponse struct {
	JobID     string         `json:"job_id"`
	Artifacts []ArtifactInfo `json:"artifacts"`
}

// ErrorResponse is the standard JSON error payload.
type ErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code,omitempty"`
}
