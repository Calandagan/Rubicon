package syncer

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIgnoreAndSelectiveCompressionAndStreamSync(t *testing.T) {
	local := t.TempDir()
	remote := t.TempDir()
	cachePath := filepath.Join(t.TempDir(), "proj.json")

	mustWrite := func(rel, content string) {
		t.Helper()
		full := filepath.Join(local, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	mustWrite(".remoteignore", "logs/\n*.tmp\n")
	mustWrite("train.py", strings.Repeat("print('epoch')\n", 120)) // > 1 KB -> compressed
	mustWrite("small.txt", "hi")                                   // <= 1 KB -> uncompressed
	mustWrite("weights.pt", strings.Repeat("0", 2048))             // default ignored
	mustWrite(".venv/lib/site.py", "ignored")                      // default ignored
	mustWrite("logs/debug.txt", "ignored by .remoteignore")
	mustWrite("scratch.tmp", "ignored by .remoteignore")

	if !ShouldCompress("train.py", 2048) {
		t.Fatal("expected train.py > 1KB to compress")
	}
	if ShouldCompress("small.txt", 20) {
		t.Fatal("expected small.txt <= 1KB not to compress")
	}
	if ShouldCompress("data.npz", 10000) {
		t.Fatal("expected binary .npz not to compress")
	}

	manifest, err := BuildLocalManifest(local)
	if err != nil {
		t.Fatalf("BuildLocalManifest: %v", err)
	}
	if len(manifest) != 3 {
		t.Fatalf("expected 3 manifest files (.remoteignore, small.txt, train.py), got %d: %+v", len(manifest), manifest)
	}

	diff1, err := DiffRemote(remote, cachePath, manifest)
	if err != nil {
		t.Fatalf("DiffRemote: %v", err)
	}
	if len(diff1.Needed) != 3 {
		t.Fatalf("expected 3 needed files, got %v", diff1.Needed)
	}

	var buf bytes.Buffer
	if _, err := WriteSyncStream(&buf, local, manifest, nil); err != nil {
		t.Fatalf("WriteSyncStream: %v", err)
	}
	written, deleted, _, _, err := ApplySyncStream(&buf, remote, cachePath, 10*1024*1024)
	if err != nil {
		t.Fatalf("ApplySyncStream: %v", err)
	}
	if written != 3 || deleted != 0 {
		t.Fatalf("unexpected sync counts written=%d deleted=%d", written, deleted)
	}

	// Second diff should report 0 needed and 3 unchanged.
	diff2, err := DiffRemote(remote, cachePath, manifest)
	if err != nil {
		t.Fatalf("DiffRemote 2: %v", err)
	}
	if len(diff2.Needed) != 0 || diff2.Unchanged != 3 {
		t.Fatalf("expected 0 needed / 3 unchanged, got %+v", diff2)
	}

	// Modify 1 file and verify only that 1 file is needed.
	mustWrite("small.txt", "hello world")
	manifest2, err := BuildLocalManifest(local)
	if err != nil {
		t.Fatal(err)
	}
	diff3, err := DiffRemote(remote, cachePath, manifest2)
	if err != nil {
		t.Fatal(err)
	}
	if len(diff3.Needed) != 1 || diff3.Needed[0] != "small.txt" {
		t.Fatalf("expected only small.txt needed, got %+v", diff3)
	}
}
