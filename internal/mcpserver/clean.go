package mcpserver

import (
	"regexp"
	"strings"
)

var (
	ansiOSCRe = regexp.MustCompile(`\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)`)
	ansiCSIRe = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)
	ansiEscRe = regexp.MustCompile(`\x1b[@-Z\\-_]`)
)

// CleanLogs strips ANSI escape sequences and collapses '\r' carriage-return progress overwrites
// (such as tqdm bars) so logs remain compact and readable for LLM context windows.
func CleanLogs(raw string) string {
	if raw == "" {
		return ""
	}
	s := ansiOSCRe.ReplaceAllString(raw, "")
	s = ansiCSIRe.ReplaceAllString(s, "")
	s = ansiEscRe.ReplaceAllString(s, "")
	s = strings.ReplaceAll(s, "\r\n", "\n")

	lines := strings.Split(s, "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.ContainsRune(line, '\r') {
			parts := strings.Split(line, "\r")
			chosen := ""
			for i := len(parts) - 1; i >= 0; i-- {
				if parts[i] != "" {
					chosen = parts[i]
					break
				}
			}
			line = chosen
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}
