package auth

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestMiddlewareConstantTimeAuth(t *testing.T) {
	handler := Middleware("secret-token-256", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	cases := []struct {
		name   string
		header string
		want   int
	}{
		{"missing", "", http.StatusUnauthorized},
		{"wrong_scheme", "Basic secret-token-256", http.StatusUnauthorized},
		{"wrong_token", "Bearer secret-token-255", http.StatusUnauthorized},
		{"prefix_only", "Bearer ", http.StatusUnauthorized},
		{"valid", "Bearer secret-token-256", http.StatusOK},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/health", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("got status %d, want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestSafeJoinPreventsTraversalAndEscapes(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()

	valid, err := SafeJoin(root, "src/train.py")
	if err != nil {
		t.Fatalf("expected valid path, got err: %v", err)
	}
	if valid != filepath.Join(root, "src", "train.py") {
		t.Fatalf("unexpected resolved path: %s", valid)
	}

	invalidCases := []string{
		"",
		".",
		"..",
		"../secret.txt",
		"src/../../secret.txt",
		"/etc/passwd",
		`\Windows\System32\cmd.exe`,
		`C:\temp\a.txt`,
		"a\x00b.txt",
	}
	for _, rel := range invalidCases {
		if _, err := SafeJoin(root, rel); err == nil {
			t.Fatalf("expected error for invalid path %q, got nil", rel)
		}
	}

	// Best-effort symlink escape check (Windows may disallow unprivileged symlinks).
	linkPath := filepath.Join(root, "escape")
	if err := os.Symlink(outside, linkPath); err == nil {
		if _, err := SafeJoin(root, "escape/file.txt"); err == nil {
			t.Fatalf("expected symlink escape error, got nil")
		}
	}
}

func TestValidateIdentifiers(t *testing.T) {
	for _, good := range []string{"rubicon", "net_v1.2-beta", "job_20261213_ab12"} {
		if err := ValidateProjectName(good); err != nil {
			t.Fatalf("ValidateProjectName(%q) failed: %v", good, err)
		}
	}
	for _, bad := range []string{"", ".", "..", "a/b", "a\\b", "proj name"} {
		if err := ValidateProjectName(bad); err == nil {
			t.Fatalf("ValidateProjectName(%q) expected error", bad)
		}
	}
	if err := ValidateJobID("job_01-a"); err != nil {
		t.Fatalf("ValidateJobID valid failed: %v", err)
	}
	if err := ValidateJobID("job.1"); err == nil {
		t.Fatalf("ValidateJobID expected error on dot")
	}
}
