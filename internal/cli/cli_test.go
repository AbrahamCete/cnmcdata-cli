package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AbrahamCete/cnmcdata-cli/internal/ckan"
)

type failingWriter struct{}

func (failingWriter) Write(p []byte) (int, error) {
	return 0, errors.New("broken pipe")
}

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/group_list":
			_, _ = w.Write([]byte(`{"success":true,"result":[{"id":"g1","name":"grupo_telco","title":"Telecomunicaciones\u001b[31m\u009b\u202e","package_count":12}]}`))
		case "/package_search":
			_, _ = w.Write([]byte(`{"success":true,"result":{"count":1,"results":[{"id":"u1","name":"ds_24495_1","title":"Telecomunicaciones Mensual","metadata_modified":"2026-11-13T06:42:40","extras":[{"key":"periodo","value":"Ene 2007 - Sep 2026"}],"resources":[{"id":"res-1","name":"24495_1","format":"CSV","datastore_active":true}]}]}}`))
		case "/package_show":
			if r.URL.Query().Get("id") == "missing_ds" {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"success":false,"error":{"__type":"Not Found Error","message":"No encontrado"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u1","name":"ds_24495_1","title":"Telecomunicaciones Mensual","metadata_modified":"2026-11-13T06:42:40","extras":[{"key":"periodo","value":"Ene 2007 - Sep 2026"}],"resources":[{"id":"res-1","name":"24495_1","format":"CSV","datastore_active":true}]}}`))
		case "/datastore_search":
			if r.URL.Query().Get("resource_id") == "blocked_res" {
				w.Header().Set("Retry-After", "10")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","total":5,"fields":[{"id":"_id","type":"int"},{"id":"mes","type":"text"},{"id":"lineas","type":"numeric"}],"records":[{"_id":1,"mes":"2026-09","lineas":100}]}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func TestCLICommandsJSONAndHuman(t *testing.T) {
	srv := newTestServer(t)
	defer srv.Close()

	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantOutSub string
		wantErrSub string
		expectJSON bool
	}{
		{name: "no args prints usage", args: nil, wantCode: ExitOK, wantOutSub: "Usage:"},
		{name: "help general", args: []string{"help"}, wantCode: ExitOK, wantOutSub: "cnmcdata <command>"},
		{name: "help query", args: []string{"help", "query"}, wantCode: ExitOK, wantOutSub: "datastore_search"},
		{name: "help unknown", args: []string{"help", "nope"}, wantCode: ExitUsage, wantErrSub: "unknown help topic"},
		{name: "version json", args: []string{"version"}, wantCode: ExitOK, wantOutSub: `"cnmcdata-cli"`, expectJSON: true},
		{name: "version human", args: []string{"version", "--human"}, wantCode: ExitOK, wantOutSub: "cnmcdata-cli 1.0.0"},
		{name: "groups json escapes C1 and BiDi", args: []string{"groups"}, wantCode: ExitOK, wantOutSub: `\u009b`, expectJSON: true},
		{name: "groups human strips ANSI C1 BiDi", args: []string{"groups", "--human"}, wantCode: ExitOK, wantOutSub: "grupo_telco"},
		{name: "datasets json", args: []string{"datasets", "--query", "banda", "--group", "grupo_telco", "--limit", "5"}, wantCode: ExitOK, wantOutSub: "ds_24495_1", expectJSON: true},
		{name: "datasets human", args: []string{"datasets", "--human"}, wantCode: ExitOK, wantOutSub: "Ene 2007 - Sep 2026"},
		{name: "dataset positional json", args: []string{"dataset", "ds_24495_1"}, wantCode: ExitOK, wantOutSub: "ds_24495_1", expectJSON: true},
		{name: "dataset --id human", args: []string{"dataset", "--id", "ds_24495_1", "--human"}, wantCode: ExitOK, wantOutSub: "res-1"},
		{name: "dataset not found exit 3", args: []string{"dataset", "missing_ds"}, wantCode: ExitNotFound, wantErrSub: `"not_found"`},
		{name: "query json", args: []string{"query", "res-1", "--filters", `{"mes":"2026-09"}`, "--sort", "mes desc", "--limit", "10"}, wantCode: ExitOK, wantOutSub: "2026-09", expectJSON: true},
		{name: "query human", args: []string{"query", "--resource-id", "res-1", "--human"}, wantCode: ExitOK, wantOutSub: "2026-09"},
		{name: "query rate limited exit 1", args: []string{"query", "blocked_res"}, wantCode: ExitUpstream, wantErrSub: `"retry_after": "10"`},
		{name: "unknown command exit 2", args: []string{"unknown"}, wantCode: ExitUsage, wantErrSub: "unknown command"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			app := &App{
				Version: "1.0.0",
				Client:  ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0)),
				Stdout:  &stdout,
				Stderr:  &stderr,
			}
			code := app.Run(context.Background(), tt.args)
			if code != tt.wantCode {
				t.Fatalf("Run(%v) = %d, want %d (stdout=%q stderr=%q)", tt.args, code, tt.wantCode, stdout.String(), stderr.String())
			}
			if tt.wantOutSub != "" && !strings.Contains(stdout.String(), tt.wantOutSub) {
				t.Fatalf("stdout missing %q: %q", tt.wantOutSub, stdout.String())
			}
			if tt.wantErrSub != "" && !strings.Contains(stderr.String(), tt.wantErrSub) {
				t.Fatalf("stderr missing %q: %q", tt.wantErrSub, stderr.String())
			}
			if tt.expectJSON && !json.Valid(stdout.Bytes()) {
				t.Fatalf("expected valid JSON stdout, got %q", stdout.String())
			}
			if tt.name == "groups human strips ANSI C1 BiDi" {
				out := stdout.String()
				if strings.Contains(out, "\x1b") || strings.ContainsRune(out, '\u009b') || strings.ContainsRune(out, '\u202e') {
					t.Fatalf("human output contained unsanitized control/BiDi chars: %q", out)
				}
			}
		})
	}
}

func TestStrictFlagParsingAndPreIOValidation(t *testing.T) {
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	badCases := [][]string{
		{"datasets", "--limit", "5", "--limit", "10"},
		{"datasets", "-limit", "5", "--limit", "10"},
		{"datasets", "--limit", "08"},
		{"datasets", "--limit", "0"},
		{"datasets", "--limit", "101"},
		{"datasets", "--query", ""},
		{"datasets", "--query", "   "},
		{"datasets", "--query", "---"},
		{"datasets", "--group", "bad/slug"},
		{"datasets", "--human=maybe"},
		{"datasets", "--timeout", "0s"},
		{"datasets", "--unknown", "1"},
		{"datasets", "--help"},
		{"dataset"},
		{"dataset", "ds_1", "--id", "ds_1"},
		{"dataset", "bad/id"},
		{"query"},
		{"query", "res-1", "--resource-id", "res-1"},
		{"query", "res-1", "--sort", "mes ASC"},
		{"query", "res-1", "--filters", `{"a":null}`},
		{"query", "res-1", "--limit", "501"},
		{"groups", "--query", "!!!"},
		{"mcp", "--extra"},
	}

	for _, args := range badCases {
		var stdout, stderr bytes.Buffer
		app := &App{
			Version: "1.0.0",
			Client:  ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0)),
			Stdout:  &stdout,
			Stderr:  &stderr,
		}
		code := app.Run(context.Background(), args)
		if code != ExitUsage {
			t.Fatalf("Run(%v) = %d, want ExitUsage (2); stderr=%q", args, code, stderr.String())
		}
	}
	if hits != 0 {
		t.Fatalf("expected 0 HTTP requests on pre-I/O validation failures, got %d", hits)
	}
}

func TestStdoutWriteErrorAndEffectiveHumanFlag(t *testing.T) {
	var stderr bytes.Buffer
	app := &App{
		Version: "1.0.0",
		Stdout:  failingWriter{},
		Stderr:  &stderr,
		RunMCP: func(ctx context.Context, client *ckan.Client, in io.Reader, out io.Writer) error {
			return errors.New("mcp write failed")
		},
	}
	if code := app.Run(context.Background(), []string{"version"}); code != ExitUpstream {
		t.Fatalf("expected ExitUpstream on stdout write failure, got %d", code)
	}
	if code := app.Run(context.Background(), []string{"mcp"}); code != ExitUpstream {
		t.Fatalf("expected ExitUpstream on mcp runner failure, got %d", code)
	}

	if !EffectiveHumanFlag([]string{"--human"}) {
		t.Fatal("expected EffectiveHumanFlag=true for --human")
	}
	if EffectiveHumanFlag([]string{"--human", "--human=false"}) {
		t.Fatal("expected EffectiveHumanFlag=false after --human=false")
	}
	if EffectiveHumanFlag([]string{"--", "--human"}) {
		t.Fatal("expected EffectiveHumanFlag=false after -- separator")
	}
}
