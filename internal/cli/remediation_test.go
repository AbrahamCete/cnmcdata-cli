package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/cnmcdata-cli/internal/ckan"
)

func TestM04CLINoRawURLOrTokenEcho(t *testing.T) {
	canary := "AUDIT_CANARY"
	secretURL := "https://secret.invalid/path?token=" + canary

	cases := [][]string{
		{"dataset", secretURL},
		{"query", secretURL},
		{"datasets", "--group", secretURL},
		{"query", "res-1", "--sort", secretURL + " asc"},
		{"datasets", "--limit", secretURL},
	}
	for _, args := range cases {
		var stdout, stderr bytes.Buffer
		app := &App{Version: "1.0.0", Stdout: &stdout, Stderr: &stderr}
		code := app.Run(context.Background(), args)
		if code != ExitUsage {
			t.Fatalf("Run(%v) = %d, want ExitUsage", args, code)
		}
		if strings.Contains(stderr.String(), canary) || strings.Contains(stderr.String(), "secret.invalid") {
			t.Fatalf("CLI stderr echoed raw URL/token for %v: %q", args, stderr.String())
		}
	}
}

func TestM08HumanUnknownVsExplicitAbsence(t *testing.T) {
	t.Run("datasets --human distinguishes unknown from explicit No and Yes", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"count":4,"results":[
				{"id":"u1","name":"ds_omitted","title":"No resources array"},
				{"id":"u2","name":"ds_null_flag","title":"Null flag","resources":[{"id":"r1","datastore_active":null}]},
				{"id":"u3","name":"ds_false","title":"Explicit false","num_resources":1,"resources":[{"id":"r2","datastore_active":false}]},
				{"id":"u4","name":"ds_true","title":"Explicit true","num_resources":1,"resources":[{"id":"r3","datastore_active":true}]}
			]}}`))
		}))
		defer srv.Close()

		var stdout, stderr bytes.Buffer
		app := &App{
			Version: "1.0.0",
			Client:  ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0)),
			Stdout:  &stdout,
			Stderr:  &stderr,
		}
		if code := app.Run(context.Background(), []string{"datasets", "--human"}); code != ExitOK {
			t.Fatalf("datasets --human failed: code=%d stderr=%q", code, stderr.String())
		}
		lines := strings.Split(stdout.String(), "\n")
		findLine := func(prefix string) string {
			for _, l := range lines {
				if strings.HasPrefix(l, prefix) {
					return l
				}
			}
			return ""
		}
		if l := findLine("ds_omitted"); !strings.Contains(l, "Unknown") {
			t.Fatalf("expected Unknown for ds_omitted, got %q", l)
		}
		if l := findLine("ds_null_flag"); !strings.Contains(l, "Unknown") {
			t.Fatalf("expected Unknown for ds_null_flag, got %q", l)
		}
		if l := findLine("ds_false"); !strings.Contains(l, "No") {
			t.Fatalf("expected No for ds_false, got %q", l)
		}
		if l := findLine("ds_true"); !strings.Contains(l, "Yes (1)") {
			t.Fatalf("expected Yes (1) for ds_true, got %q", l)
		}
	})

	t.Run("dataset --human distinguishes not supplied from none", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Query().Get("id") {
			case "ds_missing_res":
				_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u1","name":"ds_missing_res","title":"Missing Array","num_resources":3}}`))
			case "ds_empty_zero":
				_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u2","name":"ds_empty_zero","title":"Explicit Zero","num_resources":0,"resources":[]}}`))
			case "ds_null_active":
				_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u3","name":"ds_null_active","title":"Null Active","resources":[{"id":"r1","datastore_active":null}]}}`))
			}
		}))
		defer srv.Close()

		c := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

		var out1, err1 bytes.Buffer
		if code := (&App{Client: c, Stdout: &out1, Stderr: &err1}).Run(context.Background(), []string{"dataset", "ds_missing_res", "--human"}); code != ExitOK {
			t.Fatalf("failed: %d %s", code, err1.String())
		}
		if strings.Contains(out1.String(), "Resources: none") || !strings.Contains(out1.String(), "not supplied") {
			t.Fatalf("expected 'not supplied' when resources array omitted with num_resources=3, got:\n%s", out1.String())
		}

		var out2, err2 bytes.Buffer
		if code := (&App{Client: c, Stdout: &out2, Stderr: &err2}).Run(context.Background(), []string{"dataset", "ds_empty_zero", "--human"}); code != ExitOK {
			t.Fatalf("failed: %d %s", code, err2.String())
		}
		if !strings.Contains(out2.String(), "Resources: none") {
			t.Fatalf("expected 'Resources: none' for explicit zero resources, got:\n%s", out2.String())
		}

		var out3, err3 bytes.Buffer
		if code := (&App{Client: c, Stdout: &out3, Stderr: &err3}).Run(context.Background(), []string{"dataset", "ds_null_active", "--human"}); code != ExitOK {
			t.Fatalf("failed: %d %s", code, err3.String())
		}
		if !strings.Contains(out3.String(), "Unknown") {
			t.Fatalf("expected 'Unknown' for null datastore_active, got:\n%s", out3.String())
		}
	})
}

func TestM09AndM10HumanEstimatesAndEmptyPages(t *testing.T) {
	t.Run("query --human labels estimated total", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":2,"total":1000,"total_was_estimated":true,"fields":[{"id":"mes","type":"text"}],"records":[{"mes":"2026-09"}]}}`))
		}))
		defer srv.Close()

		var stdout, stderr bytes.Buffer
		app := &App{Client: ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0)), Stdout: &stdout, Stderr: &stderr}
		if code := app.Run(context.Background(), []string{"query", "res-1", "--limit", "2", "--human"}); code != ExitOK {
			t.Fatalf("failed: %d %s", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "estimated") {
			t.Fatalf("expected estimated qualifier in human output, got:\n%s", stdout.String())
		}
	})

	t.Run("empty page with nonzero or unknown total does not claim zero matches", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/package_search":
				if r.URL.Query().Get("start") == "12" {
					_, _ = w.Write([]byte(`{"success":true,"result":{"count":12,"results":[]}}`))
					return
				}
				if r.URL.Query().Get("q") == "unknown" {
					_, _ = w.Write([]byte(`{"success":true,"result":{"results":[]}}`))
					return
				}
				_, _ = w.Write([]byte(`{"success":true,"result":{"count":0,"results":[]}}`))
			case "/datastore_search":
				if r.URL.Query().Get("offset") == "10" {
					_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","offset":10,"limit":5,"total":4,"total_was_estimated":false,"records":[]}}`))
					return
				}
				if r.URL.Query().Get("q") == "unknown" {
					_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":5,"records":[]}}`))
					return
				}
				_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":5,"total":0,"total_was_estimated":false,"records":[]}}`))
			}
		}))
		defer srv.Close()

		c := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

		// Datasets paged past end -> "on this page"
		var out1 bytes.Buffer
		(&App{Client: c, Stdout: &out1, Stderr: &bytes.Buffer{}}).Run(context.Background(), []string{"datasets", "--offset", "12", "--human"})
		if !strings.Contains(out1.String(), "No datasets on this page.") {
			t.Fatalf("expected 'No datasets on this page.', got:\n%s", out1.String())
		}
		// Datasets unknown total -> "on this page"
		var out2 bytes.Buffer
		(&App{Client: c, Stdout: &out2, Stderr: &bytes.Buffer{}}).Run(context.Background(), []string{"datasets", "--query", "unknown", "--human"})
		if !strings.Contains(out2.String(), "No datasets on this page.") {
			t.Fatalf("expected 'No datasets on this page.' for unknown total, got:\n%s", out2.String())
		}
		// Datasets exact zero -> "match"
		var out3 bytes.Buffer
		(&App{Client: c, Stdout: &out3, Stderr: &bytes.Buffer{}}).Run(context.Background(), []string{"datasets", "--human"})
		if !strings.Contains(out3.String(), "No datasets match the current filters.") {
			t.Fatalf("expected 'No datasets match' for exact total=0, got:\n%s", out3.String())
		}

		// Query paged past end -> "on this page"
		var qout1 bytes.Buffer
		(&App{Client: c, Stdout: &qout1, Stderr: &bytes.Buffer{}}).Run(context.Background(), []string{"query", "res-1", "--offset", "10", "--limit", "5", "--human"})
		if !strings.Contains(qout1.String(), "No records on this page.") {
			t.Fatalf("expected 'No records on this page.', got:\n%s", qout1.String())
		}
		// Query unknown total -> "on this page"
		var qout2 bytes.Buffer
		(&App{Client: c, Stdout: &qout2, Stderr: &bytes.Buffer{}}).Run(context.Background(), []string{"query", "res-1", "--query", "unknown", "--limit", "5", "--human"})
		if !strings.Contains(qout2.String(), "No records on this page.") {
			t.Fatalf("expected 'No records on this page.' for unknown total, got:\n%s", qout2.String())
		}
		// Query exact zero -> "match"
		var qout3 bytes.Buffer
		(&App{Client: c, Stdout: &qout3, Stderr: &bytes.Buffer{}}).Run(context.Background(), []string{"query", "res-1", "--limit", "5", "--human"})
		if !strings.Contains(qout3.String(), "No records match the current query.") {
			t.Fatalf("expected 'No records match' for exact total=0, got:\n%s", qout3.String())
		}
	})
}

func TestL05HumanTableFallsBackToPopulatedRecordKeys(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":5,"total":1,"fields":[{"id":"b","type":"text"}],"records":[{"a":50}]}}`))
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	app := &App{Client: ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0)), Stdout: &stdout, Stderr: &stderr}
	if code := app.Run(context.Background(), []string{"query", "res-1", "--limit", "5", "--human"}); code != ExitOK {
		t.Fatalf("failed: %d %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "50") {
		t.Fatalf("expected populated value 50 to be displayed even when field 'b' does not match key 'a', got:\n%s", stdout.String())
	}
}

func TestL06HumanSourceIncludesLocalLoopbackMarker(t *testing.T) {
	srv := newTestServer(t)
	defer srv.Close()
	c := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

	cmds := [][]string{
		{"groups", "--human"},
		{"datasets", "--human"},
		{"dataset", "ds_24495_1", "--human"},
		{"query", "res-1", "--human"},
	}
	for _, args := range cmds {
		var stdout, stderr bytes.Buffer
		code := (&App{Version: "1.0.0", Client: c, Stdout: &stdout, Stderr: &stderr}).Run(context.Background(), args)
		if code != ExitOK {
			t.Fatalf("Run(%v) failed: code=%d stderr=%q", args, code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "[local loopback override]") {
			t.Fatalf("Run(%v) human output missing local loopback marker:\n%s", args, out)
		}
		if strings.Contains(out, srv.URL) || strings.Contains(out, "127.0.0.1") {
			t.Fatalf("Run(%v) human output leaked configured loopback URL:\n%s", args, out)
		}
	}
}

type stuckWriter struct {
	unblock chan struct{}
	once    sync.Once
}

func (w *stuckWriter) Write(p []byte) (int, error) {
	<-w.unblock
	return len(p), nil
}

func (w *stuckWriter) Release() {
	w.once.Do(func() { close(w.unblock) })
}

func TestM12BlockedWriteRespectsTimeoutBelowAndAboveChunkSize(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{name: "below 32 KiB chunk", size: 256},
		{name: "above 32 KiB chunk", size: 64 * 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pad := strings.Repeat("A", tc.size)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"success":true,"result":[{"id":"g1","name":"grupo_telco","description":"` + pad + `"}]}`))
			}))
			defer srv.Close()

			sw := &stuckWriter{unblock: make(chan struct{})}
			defer sw.Release()

			var stderr bytes.Buffer
			app := &App{
				Version: "1.0.0",
				Client:  ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0)),
				Stdout:  sw,
				Stderr:  &stderr,
			}

			start := time.Now()
			code := app.Run(context.Background(), []string{"groups", "--timeout", "100ms"})
			elapsed := time.Since(start)
			if code != ExitUpstream {
				t.Fatalf("expected ExitUpstream (1) on blocked stdout timeout, got %d (stderr=%q)", code, stderr.String())
			}
			if elapsed > 600*time.Millisecond {
				t.Fatalf("blocked stdout ignored --timeout 100ms: took %v", elapsed)
			}
		})
	}
}

func TestL11RetryAfter429HeaderCommittedAndEmitted(t *testing.T) {
	tests := []struct {
		name     string
		headers  []string
		wantHint string
		wantOmit bool
	}{
		{name: "valid 10s hint", headers: []string{"10"}, wantHint: "10"},
		{name: "blank header omitted", headers: []string{"   "}, wantOmit: true},
		{name: "multiple headers omitted", headers: []string{"10", "20"}, wantOmit: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				for _, h := range tt.headers {
					w.Header().Add("Retry-After", h)
				}
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			defer srv.Close()

			var stdout, stderr bytes.Buffer
			app := &App{
				Version: "1.0.0",
				Client:  ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0)),
				Stdout:  &stdout,
				Stderr:  &stderr,
			}
			code := app.Run(context.Background(), []string{"query", "res-1"})
			if code != ExitUpstream {
				t.Fatalf("expected ExitUpstream (1), got %d", code)
			}
			if hits.Load() != 1 {
				t.Fatalf("expected 1 hit on 429, got %d", hits.Load())
			}
			var env struct {
				Error struct {
					Code       string `json:"code"`
					StatusCode int    `json:"status_code"`
					RetryAfter string `json:"retry_after"`
				} `json:"error"`
			}
			if err := json.Unmarshal(stderr.Bytes(), &env); err != nil {
				t.Fatalf("invalid stderr JSON: %v (%q)", err, stderr.String())
			}
			if env.Error.Code != "rate_limited" || env.Error.StatusCode != 429 {
				t.Fatalf("unexpected error classification: %+v", env.Error)
			}
			if tt.wantOmit && env.Error.RetryAfter != "" {
				t.Fatalf("expected empty retry_after, got %q", env.Error.RetryAfter)
			}
			if tt.wantHint != "" && env.Error.RetryAfter != tt.wantHint {
				t.Fatalf("retry_after = %q, want %q", env.Error.RetryAfter, tt.wantHint)
			}
		})
	}
}
