package mcpserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"remote-compute-mcp/internal/protocol"
)

const (
	mcpProtocolVersion = "2024-11-05"
	serverName         = "remote-compute-mcp"
	serverVersion      = "0.1.0"
)

// ServerConfig holds runtime settings for the MCP stdio server.
type ServerConfig struct {
	WorkerURL string
	Token     string
	WorkerMAC string
	Broadcast string
}

// Server exposes remote-compute tools over JSON-RPC 2.0 stdio.
type Server struct {
	cfg    ServerConfig
	client *Client
}

// NewServer creates a new MCP Server instance.
func NewServer(cfg ServerConfig) *Server {
	return &Server{
		cfg:    cfg,
		client: NewClient(cfg.WorkerURL, cfg.Token),
	}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type callToolParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type callToolResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

// ServeStdio reads newline-delimited JSON-RPC messages from in and writes responses to out.
// It uses bufio.Reader so payloads larger than 64 KB are handled cleanly.
func (s *Server) ServeStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	reader := bufio.NewReaderSize(in, 64*1024)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			respBytes, hasResp := s.HandleMessage(ctx, line)
			if hasResp {
				respBytes = append(respBytes, '\n')
				if _, werr := out.Write(respBytes); werr != nil {
					return werr
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// HandleMessage processes a single JSON-RPC request/notification and returns the serialized
// response (if an id was provided).
func (s *Server) HandleMessage(ctx context.Context, raw []byte) ([]byte, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, false
	}

	var req rpcRequest
	if err := json.Unmarshal([]byte(trimmed), &req); err != nil {
		b, _ := json.Marshal(rpcResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
		})
		return b, true
	}

	// Notifications have no id and require no response.
	if len(req.ID) == 0 || string(req.ID) == "null" {
		if strings.HasPrefix(req.Method, "notifications/") {
			return nil, false
		}
	}

	var result any
	var rerr *rpcError

	switch req.Method {
	case "initialize":
		result = map[string]any{
			"protocolVersion": mcpProtocolVersion,
			"capabilities": map[string]any{
				"tools": map[string]any{},
			},
			"serverInfo": map[string]any{
				"name":    serverName,
				"version": serverVersion,
			},
		}
	case "notifications/initialized":
		return nil, false
	case "ping":
		result = map[string]any{}
	case "tools/list":
		result = map[string]any{
			"tools": s.toolDefinitions(),
		}
	case "tools/call":
		var params callToolParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			rerr = &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}
		} else {
			result = s.callTool(ctx, params.Name, params.Arguments)
		}
	default:
		rerr = &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)}
	}

	if len(req.ID) == 0 {
		return nil, false
	}

	resp := rpcResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result:  result,
		Error:   rerr,
	}
	b, err := json.Marshal(resp)
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal rpc response error: %v\n", err)
		return nil, false
	}
	return b, true
}

func (s *Server) callTool(ctx context.Context, name string, rawArgs json.RawMessage) callToolResult {
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage("{}")
	}

	switch name {
	case "worker_status":
		health, err := s.client.Health(ctx)
		if err != nil {
			return toolErr(err)
		}
		return toolJSON(health)

	case "wake_worker":
		var args struct {
			MAC         string `json:"mac"`
			Broadcast   string `json:"broadcast"`
			WaitSeconds int    `json:"wait_seconds"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return toolErr(err)
		}
		mac := strings.TrimSpace(args.MAC)
		if mac == "" {
			mac = s.cfg.WorkerMAC
		}
		if mac == "" {
			return toolErr(errors.New("mac address not provided and WORKER_MAC is unset"))
		}
		bcast := strings.TrimSpace(args.Broadcast)
		if bcast == "" {
			bcast = s.cfg.Broadcast
		}
		if err := SendMagicPacket(mac, bcast); err != nil {
			return toolErr(err)
		}
		out := map[string]any{
			"packet_sent": true,
			"mac":         mac,
			"broadcast":   bcast,
			"online":      false,
		}
		if args.WaitSeconds > 0 {
			deadline := time.Now().Add(time.Duration(args.WaitSeconds) * time.Second)
			for time.Now().Before(deadline) {
				pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				health, err := s.client.Health(pctx)
				cancel()
				if err == nil {
					out["online"] = true
					out["health"] = health
					return toolJSON(out)
				}
				select {
				case <-ctx.Done():
					return toolErr(ctx.Err())
				case <-time.After(2 * time.Second):
				}
			}
		}
		return toolJSON(out)

	case "sync_project":
		var args struct {
			LocalPath   string `json:"local_path"`
			ProjectName string `json:"project_name"`
			DeleteExtra bool   `json:"delete_extra"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return toolErr(err)
		}
		res, err := s.client.SyncProject(ctx, args.LocalPath, args.ProjectName, args.DeleteExtra)
		if err != nil {
			return toolErr(err)
		}
		return toolJSON(res)

	case "run_job":
		var args struct {
			ProjectName string            `json:"project_name"`
			Command     string            `json:"command"`
			Lane        string            `json:"lane"`
			RequireGPU  *bool             `json:"require_gpu"`
			TimeoutSec  int               `json:"timeout_sec"`
			WaitSeconds *int              `json:"wait_seconds"`
			Env         map[string]string `json:"env"`
			PythonEnv   string            `json:"python_env"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return toolErr(err)
		}
		waitSec := 15
		if args.WaitSeconds != nil {
			waitSec = *args.WaitSeconds
		}
		job, err := s.client.RunJob(ctx, protocol.CreateJobRequest{
			Project:    args.ProjectName,
			Command:    args.Command,
			Lane:       args.Lane,
			RequireGPU: args.RequireGPU,
			TimeoutSec: args.TimeoutSec,
			Env:        args.Env,
			PythonEnv:  args.PythonEnv,
		}, waitSec)
		if err != nil {
			return toolErr(err)
		}
		return toolJSON(job)

	case "get_job":
		var args struct {
			JobID     string `json:"job_id"`
			LogOffset int64  `json:"log_offset"`
			TailLines *int   `json:"tail_lines"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return toolErr(err)
		}
		tail := 80
		if args.TailLines != nil {
			tail = *args.TailLines
		}
		job, logs, err := s.client.GetJob(ctx, args.JobID, args.LogOffset, tail)
		if err != nil {
			return toolErr(err)
		}
		if logs != nil {
			return toolJSON(map[string]any{
				"job":  job,
				"logs": logs,
			})
		}
		return toolJSON(job)

	case "list_jobs":
		var args struct {
			Status string `json:"status"`
			Limit  int    `json:"limit"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return toolErr(err)
		}
		if args.Limit <= 0 {
			args.Limit = 10
		}
		res, err := s.client.ListJobs(ctx, args.Status, args.Limit)
		if err != nil {
			return toolErr(err)
		}
		return toolJSON(res)

	case "cancel_job":
		var args struct {
			JobID string `json:"job_id"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return toolErr(err)
		}
		job, err := s.client.CancelJob(ctx, args.JobID)
		if err != nil {
			return toolErr(err)
		}
		return toolJSON(job)

	case "list_artifacts":
		var args struct {
			JobID string `json:"job_id"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return toolErr(err)
		}
		res, err := s.client.ListArtifacts(ctx, args.JobID)
		if err != nil {
			return toolErr(err)
		}
		return toolJSON(res)

	case "fetch_artifacts":
		var args struct {
			JobID     string   `json:"job_id"`
			DestDir   string   `json:"dest_dir"`
			Patterns  []string `json:"patterns"`
			MaxFileMB int      `json:"max_file_mb"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return toolErr(err)
		}
		res, err := s.client.FetchArtifacts(ctx, args.JobID, args.DestDir, args.Patterns, args.MaxFileMB)
		if err != nil {
			return toolErr(err)
		}
		return toolJSON(res)

	default:
		return toolErr(fmt.Errorf("unknown tool %q", name))
	}
}

func toolJSON(v any) callToolResult {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return toolErr(err)
	}
	return callToolResult{
		Content: []toolContent{{Type: "text", Text: string(b)}},
	}
}

func toolErr(err error) callToolResult {
	return callToolResult{
		Content: []toolContent{{Type: "text", Text: err.Error()}},
		IsError: true,
	}
}

func (s *Server) toolDefinitions() []toolDefinition {
	return []toolDefinition{
		{
			Name:        "worker_status",
			Description: "Check whether PC 2 (compute-worker) is online, active OS/distro (cachyos/windows), active accelerators (rocm/cpu), live GPU VRAM/temp/power, RAM, and job queue occupancy.",
			InputSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			Name:        "wake_worker",
			Description: "Send a Wake-on-LAN UDP magic packet to power on PC 2 and optionally wait for compute-worker to come online.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"mac":          map[string]any{"type": "string", "description": "Target MAC address (defaults to WORKER_MAC env var)"},
					"broadcast":    map[string]any{"type": "string", "description": "Broadcast IP:port (defaults to WORKER_BROADCAST or 255.255.255.255:9)"},
					"wait_seconds": map[string]any{"type": "integer", "description": "Optional seconds to wait for /v1/health to respond"},
				},
			},
		},
		{
			Name:        "sync_project",
			Description: "Incrementally synchronize a local project directory from PC 1 to PC 2 using SHA-256 delta manifest, built-in ML exclusions (.venv, .git, *.pt, datasets), .remoteignore, and selective gzip streaming.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"local_path":   map[string]any{"type": "string", "description": "Absolute or workspace-relative directory on PC 1"},
					"project_name": map[string]any{"type": "string", "description": "Remote project identifier (alphanumeric, ., _, -)"},
					"delete_extra": map[string]any{"type": "boolean", "description": "Delete files on PC 2 that no longer exist locally (default false)"},
				},
				"required": []string{"local_path", "project_name"},
			},
		},
		{
			Name:        "run_job",
			Description: "Run a command on PC 2 in the gpu (concurrency=1) or cpu (concurrency=2) lane. Waits up to wait_seconds so short tests return in one call; longer runs return job_id immediately.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"project_name": map[string]any{"type": "string"},
					"command":      map[string]any{"type": "string", "description": "Shell command to execute inside the synced project workspace"},
					"lane":         map[string]any{"type": "string", "enum": []string{"gpu", "cpu"}, "description": "Execution lane (default gpu)"},
					"require_gpu":  map[string]any{"type": "boolean", "description": "Reject immediately if no GPU accelerator (e.g. rocm) is active (default true for gpu lane)"},
					"timeout_sec":  map[string]any{"type": "integer", "description": "Maximum execution time in seconds (default 3600)"},
					"wait_seconds": map[string]any{"type": "integer", "description": "Long-poll wait in seconds (default 15, max 120)"},
					"env":          map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
					"python_env":   map[string]any{"type": "string", "description": "Optional venv dir or python executable path on PC 2"},
				},
				"required": []string{"project_name", "command"},
			},
		},
		{
			Name:        "get_job",
			Description: "Fetch live status, exit code, artifacts, and cleaned incremental or tailed logs (ANSI/tqdm-stripped) for a job.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"job_id":     map[string]any{"type": "string"},
					"log_offset": map[string]any{"type": "integer", "description": "Byte offset for incremental log reading"},
					"tail_lines": map[string]any{"type": "integer", "description": "Number of tail lines to include (default 80)"},
				},
				"required": []string{"job_id"},
			},
		},
		{
			Name:        "list_jobs",
			Description: "List recent jobs and queued work on PC 2.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"status": map[string]any{"type": "string", "enum": []string{"all", "queued", "running", "succeeded", "failed", "canceled", "timed_out"}},
					"limit":  map[string]any{"type": "integer", "description": "Maximum jobs to return (default 10)"},
				},
			},
		},
		{
			Name:        "cancel_job",
			Description: "Cancel a queued job or terminate a running job and its entire child process tree (e.g., PyTorch DataLoader workers) to free RAM and VRAM immediately.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"job_id": map[string]any{"type": "string"},
				},
				"required": []string{"job_id"},
			},
		},
		{
			Name:        "list_artifacts",
			Description: "List files generated by a job inside COMPUTE_ARTIFACTS_DIR with sizes and SHA-256 hashes before downloading.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"job_id": map[string]any{"type": "string"},
				},
				"required": []string{"job_id"},
			},
		},
		{
			Name:        "fetch_artifacts",
			Description: "Stream selected artifacts from PC 2 back to dest_dir on PC 1, skipping files exceeding max_file_mb.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"job_id":      map[string]any{"type": "string"},
					"dest_dir":    map[string]any{"type": "string"},
					"patterns":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Glob patterns (default [\"*\"])"},
					"max_file_mb": map[string]any{"type": "integer", "description": "Skip files larger than this size in MiB (default 500)"},
				},
				"required": []string{"job_id", "dest_dir"},
			},
		},
	}
}
