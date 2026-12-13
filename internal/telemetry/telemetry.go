package telemetry

import (
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"remote-compute-mcp/internal/protocol"
)

// Collector gathers lightweight host and GPU telemetry without waking idle GPUs
// or spawning heavy sub-processes.
type Collector struct {
	acceleratorsOverride []string
	startTime            time.Time

	mu        sync.Mutex
	cached    *protocol.HealthResponse
	cachedAt  time.Time
	cacheTTL  time.Duration
}

// NewCollector constructs a telemetry collector.
func NewCollector(acceleratorsOverride []string) *Collector {
	cleaned := make([]string, 0, len(acceleratorsOverride))
	for _, item := range acceleratorsOverride {
		item = strings.TrimSpace(strings.ToLower(item))
		if item != "" {
			cleaned = append(cleaned, item)
		}
	}
	return &Collector{
		acceleratorsOverride: cleaned,
		startTime:            time.Now(),
		cacheTTL:             2500 * time.Millisecond,
	}
}

// Snapshot returns current health telemetry combined with live queue state.
func (c *Collector) Snapshot(queue protocol.QueueInfo) protocol.HealthResponse {
	if runtime.GOOS == "windows" {
		c.mu.Lock()
		if c.cached != nil && time.Since(c.cachedAt) < c.cacheTTL {
			snap := *c.cached
			c.mu.Unlock()
			snap.Queue = queue
			snap.UptimeSec = int64(time.Since(c.startTime).Seconds())
			return snap
		}
		c.mu.Unlock()
	}

	snap := c.collectRaw()
	snap.Queue = queue
	snap.UptimeSec = int64(time.Since(c.startTime).Seconds())

	if runtime.GOOS == "windows" {
		c.mu.Lock()
		copySnap := snap
		c.cached = &copySnap
		c.cachedAt = time.Now()
		c.mu.Unlock()
	}
	return snap
}

// HasGPU returns true if a GPU ML accelerator (such as rocm, cuda, or directml) is available.
func (c *Collector) HasGPU() bool {
	snap := c.Snapshot(protocol.QueueInfo{})
	for _, acc := range snap.Accelerators {
		switch acc {
		case "rocm", "cuda", "directml":
			return true
		}
	}
	return false
}

func hostName() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}
