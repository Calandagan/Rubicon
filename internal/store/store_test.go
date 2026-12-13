package store

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"remote-compute-mcp/internal/protocol"
)

func TestStoreCRUDAndPruning(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "worker.db")
	runsDir := filepath.Join(dir, "runs")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	defer st.Close()

	if err := st.UpsertProject(ProjectRecord{Name: "proj1", RootPath: filepath.Join(dir, "ws", "proj1")}); err != nil {
		t.Fatalf("UpsertProject: %v", err)
	}
	p, err := st.GetProject("proj1")
	if err != nil || p.Name != "proj1" {
		t.Fatalf("GetProject failed: %+v, err=%v", p, err)
	}

	now := time.Now().Unix()
	jobs := []protocol.Job{
		{ID: "job_1", Project: "proj1", Command: "echo 1", Lane: "cpu", Status: "succeeded", CreatedAt: now - 30, StartedAt: now - 30, FinishedAt: now - 29},
		{ID: "job_2", Project: "proj1", Command: "echo 2", Lane: "cpu", Status: "succeeded", CreatedAt: now - 20, StartedAt: now - 20, FinishedAt: now - 19},
		{ID: "job_3", Project: "proj1", Command: "echo 3", Lane: "cpu", Status: "succeeded", CreatedAt: now - 10, StartedAt: now - 10, FinishedAt: now - 9},
		{ID: "job_4", Project: "proj1", Command: "echo 4", Lane: "cpu", Status: "running", CreatedAt: now - 5, StartedAt: now - 5},
	}
	for _, j := range jobs {
		if err := st.CreateJob(j); err != nil {
			t.Fatalf("CreateJob %s: %v", j.ID, err)
		}
		artDir := filepath.Join(runsDir, j.ID, "artifacts")
		if err := os.MkdirAll(artDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(artDir, "out.txt"), make([]byte, 1024), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	if err := st.ReplaceArtifacts("job_3", []protocol.ArtifactInfo{{RelPath: "out.txt", Size: 1024, SHA256: "abc"}}); err != nil {
		t.Fatalf("ReplaceArtifacts: %v", err)
	}

	// Prune keeping max 2 finished jobs (job_1 should be deleted, running job_4 preserved).
	pruned, err := st.PruneOldRuns(runsDir, 2, 10*1024*1024)
	if err != nil {
		t.Fatalf("PruneOldRuns: %v", err)
	}
	if pruned != 1 {
		t.Fatalf("expected 1 pruned job, got %d", pruned)
	}
	if _, err := st.GetJob("job_1"); err != ErrNotFound {
		t.Fatalf("expected job_1 to be deleted, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(runsDir, "job_1")); !os.IsNotExist(err) {
		t.Fatalf("expected job_1 run dir removed")
	}
	if _, err := st.GetJob("job_4"); err != nil {
		t.Fatalf("expected running job_4 preserved, err=%v", err)
	}

	// MarkInterruptedJobs should mark job_4 as failed on simulated restart.
	n, err := st.MarkInterruptedJobs(now)
	if err != nil || n != 1 {
		t.Fatalf("MarkInterruptedJobs n=%d err=%v", n, err)
	}
	j4, _ := st.GetJob("job_4")
	if j4.Status != "failed" {
		t.Fatalf("expected job_4 failed after MarkInterruptedJobs, got %s", j4.Status)
	}
}
