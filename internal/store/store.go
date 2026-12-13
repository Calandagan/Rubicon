package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"remote-compute-mcp/internal/protocol"
)

// ErrNotFound indicates a missing project or job record.
var ErrNotFound = errors.New("record not found")

// ProjectRecord mirrors a row in the projects table.
type ProjectRecord struct {
	Name      string
	RootPath  string
	PythonBin string
	UpdatedAt int64
}

// Store wraps SQLite WAL persistence for worker state.
type Store struct {
	db *sql.DB
}

// Open initializes or opens the SQLite WAL database at dbPath.
func Open(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}

	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)", filepath.ToSlash(dbPath))
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the underlying SQLite connection.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) migrate() error {
	const schema = `
CREATE TABLE IF NOT EXISTS projects (
	name TEXT PRIMARY KEY,
	root_path TEXT NOT NULL,
	python_bin TEXT NOT NULL DEFAULT '',
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
	id TEXT PRIMARY KEY,
	project TEXT NOT NULL,
	command TEXT NOT NULL,
	lane TEXT NOT NULL,
	require_gpu INTEGER NOT NULL DEFAULT 0,
	status TEXT NOT NULL,
	exit_code INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	started_at INTEGER NOT NULL DEFAULT 0,
	finished_at INTEGER NOT NULL DEFAULT 0,
	log_bytes INTEGER NOT NULL DEFAULT 0,
	error TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS artifacts (
	job_id TEXT NOT NULL,
	rel_path TEXT NOT NULL,
	size_bytes INTEGER NOT NULL,
	sha256 TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (job_id, rel_path),
	FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
`
	if _, err := s.db.Exec(schema); err != nil {
		return fmt.Errorf("migrate sqlite schema: %w", err)
	}
	return nil
}

// UpsertProject inserts or updates a synced project entry.
func (s *Store) UpsertProject(p ProjectRecord) error {
	if p.UpdatedAt == 0 {
		p.UpdatedAt = time.Now().Unix()
	}
	_, err := s.db.Exec(`
		INSERT INTO projects(name, root_path, python_bin, updated_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET
			root_path = excluded.root_path,
			python_bin = CASE WHEN excluded.python_bin != '' THEN excluded.python_bin ELSE projects.python_bin END,
			updated_at = excluded.updated_at
	`, p.Name, p.RootPath, p.PythonBin, p.UpdatedAt)
	return err
}

// GetProject retrieves a project by name.
func (s *Store) GetProject(name string) (ProjectRecord, error) {
	var p ProjectRecord
	err := s.db.QueryRow(`SELECT name, root_path, python_bin, updated_at FROM projects WHERE name = ?`, name).
		Scan(&p.Name, &p.RootPath, &p.PythonBin, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrNotFound
	}
	return p, err
}

// CreateJob persists a newly queued job.
func (s *Store) CreateJob(j protocol.Job) error {
	reqGPU := 0
	if j.RequireGPU {
		reqGPU = 1
	}
	_, err := s.db.Exec(`
		INSERT INTO jobs(id, project, command, lane, require_gpu, status, exit_code, created_at, started_at, finished_at, log_bytes, error)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, j.ID, j.Project, j.Command, j.Lane, reqGPU, j.Status, j.ExitCode, j.CreatedAt, j.StartedAt, j.FinishedAt, j.LogBytes, j.Error)
	return err
}

// UpdateJob updates mutable execution fields for an existing job.
func (s *Store) UpdateJob(j protocol.Job) error {
	res, err := s.db.Exec(`
		UPDATE jobs
		SET status = ?, exit_code = ?, started_at = ?, finished_at = ?, log_bytes = ?, error = ?
		WHERE id = ?
	`, j.Status, j.ExitCode, j.StartedAt, j.FinishedAt, j.LogBytes, j.Error, j.ID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return ErrNotFound
	}
	return err
}

// MarkInterruptedJobs marks any jobs left queued or running from an unclean shutdown as failed.
func (s *Store) MarkInterruptedJobs(nowUnix int64) (int64, error) {
	res, err := s.db.Exec(`
		UPDATE jobs
		SET status = 'failed', finished_at = ?, error = 'worker restarted before job completed'
		WHERE status IN ('queued', 'running')
	`, nowUnix)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// GetJob loads a job and its indexed artifacts by ID.
func (s *Store) GetJob(id string) (protocol.Job, error) {
	var j protocol.Job
	var reqGPU int
	err := s.db.QueryRow(`
		SELECT id, project, command, lane, require_gpu, status, exit_code, created_at, started_at, finished_at, log_bytes, error
		FROM jobs WHERE id = ?
	`, id).Scan(&j.ID, &j.Project, &j.Command, &j.Lane, &reqGPU, &j.Status, &j.ExitCode, &j.CreatedAt, &j.StartedAt, &j.FinishedAt, &j.LogBytes, &j.Error)
	if errors.Is(err, sql.ErrNoRows) {
		return j, ErrNotFound
	}
	if err != nil {
		return j, err
	}
	j.RequireGPU = reqGPU != 0
	if j.StartedAt > 0 && j.FinishedAt >= j.StartedAt {
		j.DurationMs = (j.FinishedAt - j.StartedAt) * 1000
	}
	arts, err := s.ListArtifacts(id)
	if err == nil {
		j.Artifacts = arts
	}
	return j, nil
}

// ListJobs returns recent jobs filtered optionally by status.
func (s *Store) ListJobs(status string, limit int) ([]protocol.Job, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}

	var (
		rows *sql.Rows
		err  error
	)
	status = strings.TrimSpace(status)
	if status != "" && status != "all" {
		rows, err = s.db.Query(`
			SELECT id, project, command, lane, require_gpu, status, exit_code, created_at, started_at, finished_at, log_bytes, error
			FROM jobs WHERE status = ? ORDER BY created_at DESC, rowid DESC LIMIT ?
		`, status, limit)
	} else {
		rows, err = s.db.Query(`
			SELECT id, project, command, lane, require_gpu, status, exit_code, created_at, started_at, finished_at, log_bytes, error
			FROM jobs ORDER BY created_at DESC, rowid DESC LIMIT ?
		`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	jobs := make([]protocol.Job, 0)
	for rows.Next() {
		var j protocol.Job
		var reqGPU int
		if err := rows.Scan(&j.ID, &j.Project, &j.Command, &j.Lane, &reqGPU, &j.Status, &j.ExitCode, &j.CreatedAt, &j.StartedAt, &j.FinishedAt, &j.LogBytes, &j.Error); err != nil {
			return nil, err
		}
		j.RequireGPU = reqGPU != 0
		if j.StartedAt > 0 && j.FinishedAt >= j.StartedAt {
			j.DurationMs = (j.FinishedAt - j.StartedAt) * 1000
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

// ReplaceArtifacts replaces the artifact index for a job atomically.
func (s *Store) ReplaceArtifacts(jobID string, arts []protocol.ArtifactInfo) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM artifacts WHERE job_id = ?`, jobID); err != nil {
		return err
	}
	stmt, err := tx.Prepare(`INSERT INTO artifacts(job_id, rel_path, size_bytes, sha256) VALUES (?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, a := range arts {
		if _, err := stmt.Exec(jobID, filepath.ToSlash(a.RelPath), a.Size, a.SHA256); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListArtifacts returns all indexed artifacts for a job.
func (s *Store) ListArtifacts(jobID string) ([]protocol.ArtifactInfo, error) {
	rows, err := s.db.Query(`SELECT rel_path, size_bytes, sha256 FROM artifacts WHERE job_id = ? ORDER BY rel_path ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]protocol.ArtifactInfo, 0)
	for rows.Next() {
		var a protocol.ArtifactInfo
		if err := rows.Scan(&a.RelPath, &a.Size, &a.SHA256); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// DeleteJob deletes a job row (and cascading artifacts) from SQLite.
func (s *Store) DeleteJob(id string) error {
	res, err := s.db.Exec(`DELETE FROM jobs WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return ErrNotFound
	}
	return err
}

// PruneOldRuns enforces automatic retention over completed jobs by count and total disk bytes.
func (s *Store) PruneOldRuns(runsDir string, maxRuns int, maxBytes int64) (int, error) {
	if maxRuns <= 0 && maxBytes <= 0 {
		return 0, nil
	}

	rows, err := s.db.Query(`
		SELECT id, created_at FROM jobs
		WHERE status NOT IN ('queued', 'running')
		ORDER BY created_at DESC, rowid DESC
	`)
	if err != nil {
		return 0, err
	}
	type candidate struct {
		id        string
		createdAt int64
		size      int64
	}
	var finished []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.createdAt); err != nil {
			rows.Close()
			return 0, err
		}
		finished = append(finished, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	if len(finished) == 0 {
		return 0, nil
	}

	var totalBytes int64
	for i := range finished {
		dir := filepath.Join(runsDir, finished[i].id)
		finished[i].size = dirSize(dir)
		totalBytes += finished[i].size
	}

	// Keep newest first; prune from oldest upward when exceeding maxRuns or maxBytes.
	toDelete := make(map[string]bool)
	if maxRuns > 0 && len(finished) > maxRuns {
		for i := maxRuns; i < len(finished); i++ {
			toDelete[finished[i].id] = true
			totalBytes -= finished[i].size
		}
	}
	if maxBytes > 0 && totalBytes > maxBytes {
		for i := len(finished) - 1; i >= 0 && totalBytes > maxBytes; i-- {
			if toDelete[finished[i].id] {
				continue
			}
			// Always retain at least the single newest finished run unless maxRuns==0 wasn't set.
			if i == 0 && maxRuns != 0 {
				break
			}
			toDelete[finished[i].id] = true
			totalBytes -= finished[i].size
		}
	}

	if len(toDelete) == 0 {
		return 0, nil
	}

	ids := make([]string, 0, len(toDelete))
	for id := range toDelete {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	pruned := 0
	for _, id := range ids {
		_ = os.RemoveAll(filepath.Join(runsDir, id))
		if err := s.DeleteJob(id); err == nil {
			pruned++
		}
	}
	return pruned, nil
}

func dirSize(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}
