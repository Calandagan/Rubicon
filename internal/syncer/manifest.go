package syncer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"

	"remote-compute-mcp/internal/protocol"
)

type cacheEntry struct {
	Size   int64  `json:"size"`
	MTime  int64  `json:"mtime"`
	SHA256 string `json:"sha256"`
}

// BuildLocalManifest walks localRoot respecting built-in exclusions and .remoteignore,
// hashing files in streaming 64 KB chunks.
func BuildLocalManifest(localRoot string) ([]protocol.ManifestFile, error) {
	matcher, err := LoadIgnoreMatcher(localRoot)
	if err != nil {
		return nil, err
	}

	var files []protocol.ManifestFile
	err = filepath.WalkDir(localRoot, func(fullPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if fullPath == localRoot {
			return nil
		}
		// Skip symlinks so we never follow links outside the project tree.
		if d.Type()&os.ModeSymlink != 0 {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		rel, err := filepath.Rel(localRoot, fullPath)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)

		if matcher.Match(relSlash, d.IsDir()) {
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
			return err
		}
		sum, err := hashFileSHA256(fullPath)
		if err != nil {
			return err
		}

		files = append(files, protocol.ManifestFile{
			Path:   relSlash,
			Size:   info.Size(),
			MTime:  info.ModTime().Unix(),
			SHA256: sum,
			Mode:   uint32(info.Mode().Perm()),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].Path < files[j].Path
	})
	return files, nil
}

// DiffRemote compares a local manifest against workspaceRoot using cachePath (stored
// outside workspaceRoot) to avoid re-hashing unchanged files on the remote host.
func DiffRemote(workspaceRoot, cachePath string, local []protocol.ManifestFile) (protocol.ManifestResponse, error) {
	resp := protocol.ManifestResponse{
		Needed:     make([]string, 0),
		Extra:      make([]string, 0),
		TotalLocal: len(local),
	}

	if err := os.MkdirAll(workspaceRoot, 0o755); err != nil {
		return resp, err
	}

	cache := loadHashCache(cachePath)
	nextCache := make(map[string]cacheEntry, len(local))
	localSet := make(map[string]struct{}, len(local))

	for _, lf := range local {
		localSet[lf.Path] = struct{}{}
		target := filepath.Join(workspaceRoot, filepath.FromSlash(lf.Path))
		info, err := os.Stat(target)
		if err != nil || info.IsDir() {
			resp.Needed = append(resp.Needed, lf.Path)
			continue
		}

		mtime := info.ModTime().Unix()
		if info.Size() != lf.Size {
			resp.Needed = append(resp.Needed, lf.Path)
			continue
		}

		cached, ok := cache[lf.Path]
		if ok && cached.Size == info.Size() && cached.MTime == mtime && cached.SHA256 != "" {
			nextCache[lf.Path] = cached
			if cached.SHA256 == lf.SHA256 {
				resp.Unchanged++
			} else {
				resp.Needed = append(resp.Needed, lf.Path)
			}
			continue
		}

		sum, err := hashFileSHA256(target)
		if err != nil {
			resp.Needed = append(resp.Needed, lf.Path)
			continue
		}
		nextCache[lf.Path] = cacheEntry{
			Size:   info.Size(),
			MTime:  mtime,
			SHA256: sum,
		}
		if sum == lf.SHA256 {
			resp.Unchanged++
		} else {
			resp.Needed = append(resp.Needed, lf.Path)
		}
	}

	_ = filepath.WalkDir(workspaceRoot, func(fullPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || fullPath == workspaceRoot {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(workspaceRoot, fullPath)
		if err != nil {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if _, ok := localSet[relSlash]; !ok {
			resp.Extra = append(resp.Extra, relSlash)
		}
		return nil
	})

	sort.Strings(resp.Needed)
	sort.Strings(resp.Extra)
	saveHashCache(cachePath, nextCache)
	return resp, nil
}

// UpdateHashCache records synced file hashes in cachePath so subsequent manifest checks stay O(stat).
func UpdateHashCache(cachePath, workspaceRoot string, paths []string) {
	if cachePath == "" || len(paths) == 0 {
		return
	}
	cache := loadHashCache(cachePath)
	for _, rel := range paths {
		target := filepath.Join(workspaceRoot, filepath.FromSlash(rel))
		info, err := os.Stat(target)
		if err != nil || info.IsDir() {
			delete(cache, rel)
			continue
		}
		sum, err := hashFileSHA256(target)
		if err != nil {
			continue
		}
		cache[rel] = cacheEntry{
			Size:   info.Size(),
			MTime:  info.ModTime().Unix(),
			SHA256: sum,
		}
	}
	saveHashCache(cachePath, cache)
}

func hashFileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	buf := GetBuffer()
	defer PutBuffer(buf)

	if _, err := io.CopyBuffer(h, f, *buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func loadHashCache(cachePath string) map[string]cacheEntry {
	out := make(map[string]cacheEntry)
	if cachePath == "" {
		return out
	}
	b, err := os.ReadFile(cachePath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return out
		}
		return out
	}
	_ = json.Unmarshal(b, &out)
	return out
}

func saveHashCache(cachePath string, cache map[string]cacheEntry) {
	if cachePath == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
		return
	}
	b, err := json.Marshal(cache)
	if err != nil {
		return
	}
	tmp := cachePath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, cachePath)
}
