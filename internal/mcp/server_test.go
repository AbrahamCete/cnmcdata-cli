package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/cnmcdata-cli/internal/ckan"
)

func initFrame(id string) string {
	return `{"jsonrpc":"2.0","id":` + id + `,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test-client","version":"1.0"}}}` + "\n"
}

func parseResponses(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("invalid JSON-RPC response line %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func TestMCPLifecycleToolsAndHardening(t *testing.T) {
	var apiHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiHits.Add(1)
		switch r.URL.Path {
		case "/group_list":
			_, _ = w.Write([]byte(`{"success":true,"result":[{"id":"g1","name":"grupo_telco","title":"Telecomunicaciones\u009b\u202e","package_count":12}]}`))
		case "/package_search":
			_, _ = w.Write([]byte(`{"success":true,"result":{"count":1,"results":[{"id":"u1","name":"ds_24495_1","title":"Telecomunicaciones Mensual","metadata_modified":"2026-11-13T06:42:40"}]}}`))
		case "/package_show":
			if r.URL.Query().Get("id") == "not_found_ds" {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"success":false,"error":{"__type":"Not Found Error","message":"No encontrado"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u1","name":"ds_24495_1","title":"Telecomunicaciones Mensual","resources":[{"id":"res-1","format":"CSV","datastore_active":true}]}}`))
		case "/datastore_search":
			_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","total":2,"fields":[{"id":"mes","type":"text"}],"records":[{"mes":"2026-09"}]}}`))
		}
	}))
	defer srv.Close()

	client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

	t.Run("initialize tools/list and all 4 read-only tools", func(t *testing.T) {
		in := strings.Join([]string{
			initFrame("1"),
			`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
			`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
			`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
			`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`,
			`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"cnmcdata_search_datasets","arguments":{"query":"telecom","limit":5}}}`,
			`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"cnmcdata_get_dataset","arguments":{"dataset_id":"ds_24495_1"}}}`,
			`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"cnmcdata_query_resource","arguments":{"resource_id":"res-1","filters":{"mes":"2026-09"},"sort":"mes desc","limit":2}}}`,
			`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"cnmcdata_get_dataset","arguments":{"dataset_id":"not_found_ds"}}}`,
		}, "\n") + "\n"

		var out bytes.Buffer
		if err := ServeStdio(context.Background(), client, "1.0.0", strings.NewReader(in), &out); err != nil {
			t.Fatalf("ServeStdio failed: %v", err)
		}

		// Verify wire C1/BiDi escaping on raw bytes.
		if strings.ContainsRune(out.String(), '\u009b') || strings.ContainsRune(out.String(), '\u202e') {
			t.Fatalf("raw C1/BiDi runes leaked on MCP stdout: %q", out.String())
		}

		resps := parseResponses(t, out.String())
		if len(resps) != 8 {
			t.Fatalf("expected 8 responses, got %d:\n%s", len(resps), out.String())
		}

		// Verify all 4 tools carry exact read-only annotations.
		toolsResult := resps[2]["result"].(map[string]any)["tools"].([]any)
		if len(toolsResult) != 4 {
			t.Fatalf("expected 4 tools, got %d", len(toolsResult))
		}
		for _, item := range toolsResult {
			tm := item.(map[string]any)
			ann := tm["annotations"].(map[string]any)
			if ann["readOnlyHint"] != true || ann["destructiveHint"] != false || ann["idempotentHint"] != true || ann["openWorldHint"] != true {
				t.Fatalf("tool %v has unexpected annotations: %+v", tm["name"], ann)
			}
		}

		// Verify not_found maps to isError: true with code "not_found".
		byID := map[float64]map[string]any{}
		for _, r := range resps {
			if id, ok := r["id"].(float64); ok {
				byID[id] = r
			}
		}
		nfRes := byID[8]["result"].(map[string]any)
		if nfRes["isError"] != true {
			t.Fatalf("expected isError=true for not_found, got %+v", nfRes)
		}
		txt := nfRes["content"].([]any)[0].(map[string]any)["text"].(string)
		if !strings.Contains(txt, `"not_found"`) {
			t.Fatalf("expected not_found error text, got %s", txt)
		}
	})

	t.Run("protocol rejections and pre-IO validation", func(t *testing.T) {
		apiHits.Store(0)
		deep := strings.Repeat(`{"a":`, 70) + `1` + strings.Repeat(`}`, 70)
		in := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,                            // uninitialized
			`{"jsonrpc":"2.0","id":null,"method":"ping"}`,                               // id: null forbidden
			`{"jsonrpc":"2.0","id":2,"method":"ping","result":{}}`,                      // hybrid envelope
			`{"jsonrpc":"2.0","id":3,"method":"ping","error":{"code":1,"message":"x"}}`, // hybrid envelope
			`{"jsonrpc":"2.0","id":4,"method":"ping","method":"ping"}`,                  // duplicate key
			`{"jsonrpc":"2.0","id":5,"method":"ping","params":{"x":"\uD800"}}`,          // unpaired surrogate
			`{"jsonrpc":"2.0","id":6,"method":"ping","params":` + deep + `}`,            // depth > 64
			initFrame("10"),
			`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
			`{"jsonrpc":"2.0","id":11,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"a","version":"1"}}}`, // double init
			`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"cnmcdata_get_dataset","arguments":{"dataset_id":"bad/id"}}}`,
			`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"cnmcdata_query_resource","arguments":{"resource_id":"res-1","filters":{"a":null}}}}`,
			`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"cnmcdata_search_datasets","arguments":{"unknown":1}}}`,
		}, "\n") + "\n"

		var out bytes.Buffer
		if err := ServeStdio(context.Background(), client, "1.0.0", strings.NewReader(in), &out); err != nil {
			t.Fatalf("ServeStdio failed: %v", err)
		}
		if apiHits.Load() != 0 {
			t.Fatalf("expected 0 HTTP calls on validation/protocol errors, got %d", apiHits.Load())
		}
		resps := parseResponses(t, out.String())
		if len(resps) != 12 {
			t.Fatalf("expected 12 responses, got %d:\n%s", len(resps), out.String())
		}
		for i, r := range resps {
			if i == 7 {
				if r["result"] == nil {
					t.Fatalf("expected initialize success at index 7, got %+v", r)
				}
				continue
			}
			if r["error"] == nil {
				t.Fatalf("expected error at index %d, got %+v", i, r)
			}
		}
	})
}

func TestMCPDuplicateInFlightUsesNullIDAndCancellationSuppressesResponse(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte(`{"success":true,"result":[]}`))
	}))
	defer srv.Close()
	defer close(release)

	client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

	pr, pw := io.Pipe()
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- ServeStdio(context.Background(), client, "1.0.0", pr, &out)
	}()

	_, _ = io.WriteString(pw, initFrame("1"))
	_, _ = io.WriteString(pw, initializedNotif())
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`+"\n")
	<-started
	// Duplicate in-flight id 10.0 (same canonical int 10!) -> must be rejected with id: null so it never collides!
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":10.0,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`+"\n")
	// Cancel original request 10 -> its response must be suppressed.
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":10}}`+"\n")
	_ = pw.Close()

	if err := <-done; err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}

	resps := parseResponses(t, out.String())
	if len(resps) != 2 {
		t.Fatalf("expected 2 responses (init + id:null duplicate rejection, suppressed cancelled id 10), got %d:\n%s", len(resps), out.String())
	}
	dup := resps[1]
	if dup["id"] != nil {
		t.Fatalf("expected id: null on duplicate in-flight rejection to avoid wire collision, got id=%v", dup["id"])
	}
	errObj := dup["error"].(map[string]any)
	if !strings.Contains(errObj["message"].(string), "duplicate in-flight") {
		t.Fatalf("unexpected error message: %+v", errObj)
	}
}

func TestMCPToolDeadlineTimeoutAndFrameCapFallback(t *testing.T) {
	t.Run("deadline timeout returns explicit timeout tool error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()

		client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))
		in := initFrame("1") + initializedNotif() + `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}` + "\n"
		var out bytes.Buffer
		opts := defaultServeOptions()
		opts.toolTimeout = 80 * time.Millisecond
		if err := serveStdio(context.Background(), client, "1.0.0", strings.NewReader(in), &out, opts); err != nil {
			t.Fatalf("serveStdio failed: %v", err)
		}
		resps := parseResponses(t, out.String())
		if len(resps) != 2 {
			t.Fatalf("expected 2 responses, got %d:\n%s", len(resps), out.String())
		}
		txt := resps[1]["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
		if !strings.Contains(txt, `"timeout"`) {
			t.Fatalf("expected timeout error payload, got %s", txt)
		}
	})

	t.Run("oversized frame falls back to response_too_large", func(t *testing.T) {
		bigDesc := strings.Repeat("X", 4096)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":[{"id":"g1","name":"grupo_big","title":"Big","description":"` + bigDesc + `"}]}`))
		}))
		defer srv.Close()

		client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))
		in := initFrame("1") + initializedNotif() + `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}` + "\n"
		var out bytes.Buffer
		opts := defaultServeOptions()
		opts.maxResponseBytes = 1024
		if err := serveStdio(context.Background(), client, "1.0.0", strings.NewReader(in), &out, opts); err != nil {
			t.Fatalf("serveStdio failed: %v", err)
		}
		resps := parseResponses(t, out.String())
		if len(resps) != 2 {
			t.Fatalf("expected 2 responses, got %d:\n%s", len(resps), out.String())
		}
		txt := resps[1]["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
		if !strings.Contains(txt, `"response_too_large"`) {
			t.Fatalf("expected response_too_large fallback, got %s", txt)
		}
	})
}

type blockingWriter struct {
	mu         sync.Mutex
	buf        bytes.Buffer
	blockCh    chan struct{}
	firstWrite chan struct{}
	writeCount int
}

func (b *blockingWriter) Write(p []byte) (int, error) {
	b.mu.Lock()
	b.writeCount++
	cnt := b.writeCount
	b.mu.Unlock()
	if cnt == 2 {
		select {
		case b.firstWrite <- struct{}{}:
		default:
		}
		<-b.blockCh
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func TestMCPIDReservationHeldThroughWriteCompletion(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true,"result":[]}`))
	}))
	defer srv.Close()

	client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))
	bw := &blockingWriter{
		blockCh:    make(chan struct{}),
		firstWrite: make(chan struct{}, 1),
	}

	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- ServeStdio(context.Background(), client, "1.0.0", pr, bw)
	}()

	_, _ = io.WriteString(pw, initFrame("1"))
	_, _ = io.WriteString(pw, initializedNotif())
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`+"\n")
	// Wait until response for id=7 is blocked inside stdout.Write (not yet completed).
	<-bw.firstWrite
	// Reusing id=7 before write completion must STILL be rejected as duplicate in-flight with id: null!
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":7,"method":"ping"}`+"\n")
	time.Sleep(40 * time.Millisecond)
	close(bw.blockCh)
	_ = pw.Close()

	if err := <-done; err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	bw.mu.Lock()
	raw := bw.buf.String()
	bw.mu.Unlock()
	resps := parseResponses(t, raw)
	foundDup := false
	for _, r := range resps {
		if r["id"] == nil && r["error"] != nil {
			if strings.Contains(r["error"].(map[string]any)["message"].(string), "duplicate in-flight") {
				foundDup = true
			}
		}
	}
	if !foundDup {
		t.Fatalf("expected duplicate in-flight rejection while id=7 write was in progress, got:\n%s", raw)
	}
}
