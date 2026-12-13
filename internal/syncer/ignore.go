package syncer

import (
	"bufio"
	"os"
	"path"
	"path/filepath"
	"strings"
)

var defaultIgnoreNames = map[string]bool{
	".git":          true,
	".venv":         true,
	"venv":          true,
	"__pycache__":   true,
	".pytest_cache": true,
	"node_modules":  true,
	"datasets":      true,
}

var defaultIgnoreGlobs = []string{
	"*.pt",
	"*.pth",
	"*.ckpt",
	"*.safetensors",
	"*.onnx",
	"*.bin",
}

type ignoreRule struct {
	pattern string
	dirOnly bool
	hasPath bool
}

// IgnoreMatcher filters synced project paths using built-in ML defaults and .remoteignore.
type IgnoreMatcher struct {
	rules []ignoreRule
}

// LoadIgnoreMatcher reads <projectRoot>/.remoteignore if present and combines it with default rules.
func LoadIgnoreMatcher(projectRoot string) (*IgnoreMatcher, error) {
	m := &IgnoreMatcher{}
	for _, g := range defaultIgnoreGlobs {
		m.rules = append(m.rules, ignoreRule{pattern: g})
	}

	f, err := os.Open(filepath.Join(projectRoot, ".remoteignore"))
	if err != nil {
		if os.IsNotExist(err) {
			return m, nil
		}
		return nil, err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.ReplaceAll(line, "\\", "/")
		line = strings.TrimPrefix(line, "./")
		dirOnly := strings.HasSuffix(line, "/")
		line = strings.TrimSuffix(line, "/")
		line = strings.TrimPrefix(line, "/")
		if line == "" {
			continue
		}
		m.rules = append(m.rules, ignoreRule{
			pattern: line,
			dirOnly: dirOnly,
			hasPath: strings.Contains(line, "/"),
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return m, nil
}

// Match reports whether a slash-normalized relative path should be ignored.
func (m *IgnoreMatcher) Match(relSlash string, isDir bool) bool {
	relSlash = strings.TrimPrefix(filepath.ToSlash(relSlash), "./")
	if relSlash == "" || relSlash == "." {
		return false
	}

	parts := strings.Split(relSlash, "/")
	for _, seg := range parts {
		if defaultIgnoreNames[seg] {
			return true
		}
	}

	base := parts[len(parts)-1]
	for _, r := range m.rules {
		if r.dirOnly && !isDir {
			// Also ignore files living under a directory matching r.pattern.
			for i := 0; i < len(parts)-1; i++ {
				sub := strings.Join(parts[:i+1], "/")
				if matchRuleSegment(r, parts[i], sub) {
					return true
				}
			}
			continue
		}
		if r.hasPath {
			if matched, _ := path.Match(r.pattern, relSlash); matched {
				return true
			}
			if strings.HasPrefix(relSlash, r.pattern+"/") {
				return true
			}
		} else {
			if matched, _ := path.Match(r.pattern, base); matched {
				return true
			}
		}
	}
	return false
}

func matchRuleSegment(r ignoreRule, seg, prefixPath string) bool {
	if r.hasPath {
		if prefixPath == r.pattern {
			return true
		}
		matched, _ := path.Match(r.pattern, prefixPath)
		return matched
	}
	if seg == r.pattern {
		return true
	}
	matched, _ := path.Match(r.pattern, seg)
	return matched
}
