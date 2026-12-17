package main

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func buildTestBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "cnmcdata")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, ".")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("failed to build cmd/cnmcdata test binary: %v\n%s", err, out)
	}
	return bin
}

func TestResolveVersion(t *testing.T) {
	orig := version
	defer func() { version = orig }()

	version = "0.2.0"
	if got := resolveVersion(); got != "0.2.0" {
		t.Fatalf("resolveVersion() = %q, want 0.2.0", got)
	}
	version = ""
	if got := resolveVersion(); strings.TrimSpace(got) == "" {
		t.Fatal("resolveVersion() returned empty string")
	}
}

func TestMainEmptyBaseURLFailsClosed(t *testing.T) {
	bin := buildTestBinary(t)

	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxySrv.Close()

	tests := []struct {
		name   string
		envVal string
	}{
		{name: "explicit empty string", envVal: ""},
		{name: "explicit whitespace", envVal: "   \t  "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxyHits.Store(0)
			cmd := exec.Command(bin, "groups")
			cmd.Env = append(os.Environ(),
				"CNMCDATA_BASE_URL="+tt.envVal,
				"HTTP_PROXY="+proxySrv.URL,
				"HTTPS_PROXY="+proxySrv.URL,
				"NO_PROXY=",
			)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			err := cmd.Run()

			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("expected exit error, got err=%v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
			}
			if exitErr.ExitCode() != 2 {
				t.Fatalf("expected exit code 2 for CNMCDATA_BASE_URL=%q, got %d (stderr=%q)", tt.envVal, exitErr.ExitCode(), stderr.String())
			}
			if proxyHits.Load() != 0 {
				t.Fatalf("expected 0 proxy hits when CNMCDATA_BASE_URL=%q, got %d", tt.envVal, proxyHits.Load())
			}
			if !strings.Contains(stderr.String(), "CNMCDATA_BASE_URL") {
				t.Fatalf("expected CNMCDATA_BASE_URL error message on stderr, got %q", stderr.String())
			}
		})
	}
}

func TestMainBrokenStdoutPipeExits1InsteadOfSIGPIPE(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGPIPE broken-pipe semantics apply on Unix")
	}
	bin := buildTestBinary(t)

	tests := []struct {
		name  string
		args  []string
		stdin string
	}{
		{name: "version json", args: []string{"version"}},
		{name: "version human", args: []string{"version", "--human"}},
		{name: "help general", args: []string{"help"}},
		{name: "help query", args: []string{"help", "query"}},
		{name: "mcp ping", args: []string{"mcp"}, stdin: `{"jsonrpc":"2.0","id":1,"method":"ping"}` + "\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatalf("os.Pipe: %v", err)
			}
			_ = r.Close()
			defer w.Close()

			cmd := exec.Command(bin, tt.args...)
			if tt.stdin != "" {
				cmd.Stdin = strings.NewReader(tt.stdin)
			}
			cmd.Stdout = w
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			err = cmd.Run()

			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("expected exit error on broken stdout pipe, got %v (stderr=%q)", err, stderr.String())
			}
			if exitErr.ExitCode() != 1 {
				t.Fatalf("expected exit code 1 (EPIPE handled), got exit code %d (processState=%v stderr=%q)",
					exitErr.ExitCode(), exitErr.ProcessState, stderr.String())
			}
			if strings.TrimSpace(stderr.String()) == "" {
				t.Fatalf("expected error diagnostics on stderr for broken stdout pipe")
			}
		})
	}
}

func TestMainSIGTERMTerminatesStuckStdoutPipe(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGTERM semantics apply on Unix")
	}
	bin := buildTestBinary(t)

	// Return a large (~256 KiB) valid group_list payload that overflows an undrained OS pipe buffer (~64 KiB).
	var payload strings.Builder
	payload.WriteString(`{"success":true,"result":[`)
	desc := strings.Repeat("A", 1024)
	for i := 0; i < 300; i++ {
		if i > 0 {
			payload.WriteByte(',')
		}
		payload.WriteString(`{"id":"g","name":"grupo_x","title":"T","description":"` + desc + `"}`)
	}
	payload.WriteString(`]}`)
	bodyBytes := []byte(payload.String())

	served := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(bodyBytes)
		select {
		case served <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer r.Close()
	defer w.Close()

	cmd := exec.Command(bin, "groups")
	cmd.Env = append(os.Environ(), "CNMCDATA_BASE_URL="+srv.URL)
	cmd.Stdout = w
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("cmd.Start: %v", err)
	}
	// Close parent's write end so only child holds it, keep read end open & undrained so child blocks in write(1,...).
	_ = w.Close()

	select {
	case <-served:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for HTTP response")
	}
	time.Sleep(150 * time.Millisecond)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("Signal(SIGTERM): %v", err)
	}

	waitDone := make(chan error, 1)
	go func() { waitDone <- cmd.Wait() }()

	select {
	case err := <-waitDone:
		if err == nil {
			t.Fatalf("expected non-zero exit after SIGTERM on stuck stdout pipe, got exit 0")
		}
	case <-time.After(2 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("process survived SIGTERM while blocked on undrained stdout pipe")
	}
}
