package auth

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	projectNameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,64}$`)
	jobIDRe       = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

	// ErrInvalidPath indicates a rejected path traversal, symlink escape, or invalid identifier.
	ErrInvalidPath = errors.New("invalid path")
)

// ValidateProjectName ensures project names are safe single-segment identifiers.
func ValidateProjectName(name string) error {
	if name == "." || name == ".." || !projectNameRe.MatchString(name) {
		return fmt.Errorf("%w: invalid project name %q", ErrInvalidPath, name)
	}
	return nil
}

// ValidateJobID ensures job IDs are safe single-segment identifiers.
func ValidateJobID(id string) error {
	if !jobIDRe.MatchString(id) {
		return fmt.Errorf("%w: invalid job id %q", ErrInvalidPath, id)
	}
	return nil
}

// SafeJoin resolves rel inside root, rejecting traversal, drive prefixes,
// absolute paths, NUL bytes, and symlinks pointing outside root.
func SafeJoin(root, rel string) (string, error) {
	if root == "" || rel == "" {
		return "", fmt.Errorf("%w: empty root or relative path", ErrInvalidPath)
	}
	if strings.ContainsRune(rel, '\x00') {
		return "", fmt.Errorf("%w: NUL byte in path", ErrInvalidPath)
	}
	if strings.ContainsRune(rel, ':') {
		return "", fmt.Errorf("%w: drive prefix not allowed", ErrInvalidPath)
	}

	slash := strings.ReplaceAll(rel, "\\", "/")
	if strings.HasPrefix(slash, "/") {
		return "", fmt.Errorf("%w: absolute path not allowed", ErrInvalidPath)
	}
	for _, seg := range strings.Split(slash, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: path traversal not allowed", ErrInvalidPath)
		}
	}

	cleanSlash := path.Clean(slash)
	if cleanSlash == "." || cleanSlash == ".." || strings.HasPrefix(cleanSlash, "../") {
		return "", fmt.Errorf("%w: normalized path escapes root", ErrInvalidPath)
	}

	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	target := filepath.Join(absRoot, filepath.FromSlash(cleanSlash))
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}

	relCheck, err := filepath.Rel(absRoot, absTarget)
	if err != nil || relCheck == "." || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: target escapes root", ErrInvalidPath)
	}

	if err := verifyNoSymlinkEscape(absRoot, absTarget); err != nil {
		return "", err
	}
	return absTarget, nil
}

func verifyNoSymlinkEscape(absRoot, absTarget string) error {
	realRoot := absRoot
	if resolved, err := filepath.EvalSymlinks(absRoot); err == nil {
		realRoot = resolved
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: cannot resolve root: %v", ErrInvalidPath, err)
	}

	// Walk upward from absTarget to the deepest existing ancestor and ensure
	// its resolved symlink path stays within realRoot.
	cur := absTarget
	for {
		info, err := os.Lstat(cur)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				resolved, err := filepath.EvalSymlinks(cur)
				if err != nil {
					return fmt.Errorf("%w: unresolved symlink %q: %v", ErrInvalidPath, cur, err)
				}
				if !isWithinRoot(realRoot, resolved) {
					return fmt.Errorf("%w: symlink %q escapes root", ErrInvalidPath, cur)
				}
			} else if resolved, err := filepath.EvalSymlinks(cur); err == nil {
				if !isWithinRoot(realRoot, resolved) {
					return fmt.Errorf("%w: resolved ancestor %q escapes root", ErrInvalidPath, cur)
				}
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: lstat failed: %v", ErrInvalidPath, err)
		}
		if cur == absRoot {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return nil
}

func isWithinRoot(realRoot, candidate string) bool {
	rel, err := filepath.Rel(realRoot, candidate)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}
