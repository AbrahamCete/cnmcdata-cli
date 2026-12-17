package mcp

import (
	"bytes"
	"context"
	"fmt"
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

func initializedNotif() string {
	return `{"jsonrpc":"2.0","method":"notifications/initialized"}` + "\n"
}

func TestH04SingleByteAccountedIngressBackpressure(t *testing.T) {
	bw := &blockingWriter{
		blockCh:    make(chan struct{}),
		firstWrite: make(chan struct{}, 1),
	}
	pr, pw := io.Pipe()
	opts := defaultServeOptions()
	opts.writeProgressTimeout = 5 * time.Second

	done := make(chan error, 1)
	go func() {
		done <- serveStdio(context.Background(), nil, "1.0.0", pr, bw, opts)
	}()

	// First two pings block stdout.Write on frame #2.
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n")
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":2,"method":"ping"}`+"\n")
	<-bw.firstWrite

	// Fill outCh (32 slots) with small pings so dispatcher stalls on send.
	for i := 3; i <= 40; i++ {
		_, _ = fmt.Fprintf(pw, `{"jsonrpc":"2.0","id":%d,"method":"ping"}`+"\n", i)
	}

	// Now try pushing 12 x 256 KiB = 3 MiB whitespace-padded pings (> 1 MiB maxReadAheadBytes).
	// With a single byte-accounted ingress path, the producer MUST block before all 12 writes succeed!
	pad := strings.Repeat(" ", 256*1024)
	writeStopped := make(chan int, 1)
	go func() {
		written := 0
		for i := 100; i < 112; i++ {
			frame := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ping"}`+pad+"\n", i)
			oneDone := make(chan error, 1)
			go func() {
				_, err := io.WriteString(pw, frame)
				oneDone <- err
			}()
			select {
			case err := <-oneDone:
				if err != nil {
					writeStopped <- written
					return
				}
				written++
			case <-time.After(120 * time.Millisecond):
				writeStopped <- written
				return
			}
		}
		writeStopped <- written
	}()

	acceptedWhileBlocked := <-writeStopped
	if acceptedWhileBlocked >= 12 {
		close(bw.blockCh)
		_ = pw.Close()
		<-done
		t.Fatalf("producer pushed all %d x 256 KiB frames without ingress backpressure (bypassed 1 MiB budget)", acceptedWhileBlocked)
	}

	close(bw.blockCh)
	_ = pw.Close()
	if err := <-done; err != nil {
		t.Fatalf("serveStdio failed after drain: %v", err)
	}
}

func TestH05BlockedStdoutNoForwardProgressDeadlineWithoutEOF(t *testing.T) {
	// Initially-empty stdout that accepts 2 frames then blocks forever (like a 4 KiB OS pipe).
	bw := &blockingWriter{
		blockCh:    make(chan struct{}),
		firstWrite: make(chan struct{}, 1),
	}
	defer close(bw.blockCh)

	// 900 pings (~40 KiB) exceed both outCh (32) and ingress event cap (256),
	// so the reader can NEVER reach EOF while stdout is blocked.
	var in strings.Builder
	for i := 1; i <= 900; i++ {
		fmt.Fprintf(&in, `{"jsonrpc":"2.0","id":%d,"method":"ping"}`+"\n", i)
	}

	opts := defaultServeOptions()
	opts.eofDrainTimeout = 150 * time.Millisecond
	opts.writeProgressTimeout = 150 * time.Millisecond
	opts.writeShutdownTimeout = 50 * time.Millisecond

	start := time.Now()
	err := serveStdio(context.Background(), nil, "1.0.0", strings.NewReader(in.String()), bw, opts)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected error when stdout makes no forward progress across 900 pings")
	}
	if elapsed > 1200*time.Millisecond {
		t.Fatalf("no-forward-progress deadline did not fire promptly: took %v", elapsed)
	}
}

func TestH06UniversalActiveIDReservation(t *testing.T) {
	tests := []struct {
		name      string
		firstReq  string
		secondReq string
	}{
		{
			name:      "pending ping blocks tools/call with equivalent id 7.0",
			firstReq:  `{"jsonrpc":"2.0","id":7,"method":"ping"}`,
			secondReq: `{"jsonrpc":"2.0","id":7.0,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`,
		},
		{
			name:      "pending tools/list blocks tools/call with equivalent id 7.0",
			firstReq:  `{"jsonrpc":"2.0","id":7,"method":"tools/list"}`,
			secondReq: `{"jsonrpc":"2.0","id":7.0,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`,
		},
		{
			name:      "pending invalid params error blocks tools/call with equivalent id 7.0",
			firstReq:  `{"jsonrpc":"2.0","id":7,"method":"ping","params":{"bad":1}}`,
			secondReq: `{"jsonrpc":"2.0","id":7.0,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`,
		},
		{
			name:      "pending ping blocks duplicate ping with equivalent id 7.0",
			firstReq:  `{"jsonrpc":"2.0","id":7,"method":"ping"}`,
			secondReq: `{"jsonrpc":"2.0","id":7.0,"method":"ping"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var apiHits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				apiHits.Add(1)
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

			// Handshake (write #1 is initialize reply).
			_, _ = io.WriteString(pw, initFrame("1"))
			_, _ = io.WriteString(pw, initializedNotif())
			// Write #2 is firstReq (id=7) -> blocks inside stdout.Write!
			_, _ = io.WriteString(pw, tt.firstReq+"\n")
			<-bw.firstWrite
			// Send duplicate id=7.0 while id=7 is still blocked in stdout.Write!
			_, _ = io.WriteString(pw, tt.secondReq+"\n")
			time.Sleep(60 * time.Millisecond)

			if apiHits.Load() != 0 {
				close(bw.blockCh)
				_ = pw.Close()
				<-done
				t.Fatalf("duplicate id=7.0 executed tool GET while id=7 was pending (hits=%d)", apiHits.Load())
			}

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
					if errObj, ok := r["error"].(map[string]any); ok {
						if errObj["code"] == float64(-32600) && strings.Contains(errObj["message"].(string), "duplicate in-flight") {
							foundDup = true
						}
					}
				}
			}
			if !foundDup {
				t.Fatalf("expected id:null -32600 duplicate in-flight error, got:\n%s", raw)
			}
			if apiHits.Load() != 0 {
				t.Fatalf("expected 0 HTTP GETs for rejected duplicate, got %d", apiHits.Load())
			}
		})
	}
}

func TestM04AndH03MCPNoRawSecretEchoAndFilterPrecision(t *testing.T) {
	var gotFilters string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotFilters = r.URL.Query().Get("filters")
		_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":1,"filters":` + gotFilters + `,"total":1,"records":[{"_id":1,"v":1.0000000000000001}]}}`))
	}))
	defer srv.Close()

	canary := "AUDIT_CANARY"
	secretURL := "https://secret.invalid/x?token=" + canary
	client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

	in := strings.Join([]string{
		initFrame("1"),
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"cnmcdata_get_dataset","arguments":{"dataset_id":"` + secretURL + `"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"cnmcdata_query_resource","arguments":{"resource_id":"res-1","filters":{"v":1.0000000000000001},"limit":1}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), client, "1.0.0", strings.NewReader(in), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	if strings.Contains(out.String(), canary) || strings.Contains(out.String(), "secret.invalid") {
		t.Fatalf("MCP response leaked raw secret argument: %s", out.String())
	}
	if gotFilters != `{"v":1.0000000000000001}` {
		t.Fatalf("MCP filter wire precision lost: got %q", gotFilters)
	}
	if !strings.Contains(out.String(), `1.0000000000000001`) {
		t.Fatalf("MCP result JSON lost filter precision: %s", out.String())
	}
}

func TestM13ExplicitEmptySortRejected(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":20,"total":0,"records":[]}}`))
	}))
	defer srv.Close()
	client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

	in := strings.Join([]string{
		initFrame("1"),
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"cnmcdata_query_resource","arguments":{"resource_id":"res-1","sort":""}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"cnmcdata_query_resource","arguments":{"resource_id":"res-1","sort":" "}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"cnmcdata_query_resource","arguments":{"resource_id":"res-1"}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), client, "1.0.0", strings.NewReader(in), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected strictly 1 GET (for omitted sort only), got %d", hits.Load())
	}
	resps := parseResponses(t, out.String())
	for _, idx := range []int{1, 2} {
		errObj, ok := resps[idx]["error"].(map[string]any)
		if !ok || errObj["code"] != float64(-32602) {
			t.Fatalf("response %d expected -32602 for empty/blank sort, got %+v", idx, resps[idx])
		}
	}
	if resps[3]["result"] == nil {
		t.Fatalf("omitted sort should succeed, got %+v", resps[3])
	}
}

func TestM14OversizedErrorsPreserveJSONRPCErrorEnvelope(t *testing.T) {
	bigName := strings.Repeat("m", 1000)
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"` + bigName + `"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping","params":{"` + bigName + `":1}}`,
		`{"jsonrpc":"2.0","id":3,"method":"ping","` + bigName + `":1,"` + bigName + `":2}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	opts := defaultServeOptions()
	opts.maxResponseBytes = 256
	if err := serveStdio(context.Background(), nil, "1.0.0", strings.NewReader(in), &out, opts); err != nil {
		t.Fatalf("serveStdio failed: %v", err)
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 3 {
		t.Fatalf("expected 3 error responses, got %d:\n%s", len(resps), out.String())
	}
	wantCodes := []float64{-32601, -32602, -32600}
	for i, r := range resps {
		if r["result"] != nil {
			t.Fatalf("case %d: protocol error turned into result envelope: %+v", i, r)
		}
		errObj, ok := r["error"].(map[string]any)
		if !ok || errObj["code"] != wantCodes[i] {
			t.Fatalf("case %d: expected error code %v, got %+v", i, wantCodes[i], r)
		}
	}
	if resps[0]["id"] != float64(1) || resps[1]["id"] != float64(2) {
		t.Fatalf("expected preserved IDs 1 and 2, got %v and %v", resps[0]["id"], resps[1]["id"])
	}
}

func TestM15FullFrameNestingDepth64Vs65(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`{"success":true,"result":[]}`))
	}))
	defer srv.Close()
	client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

	// Build nested object of exact depth d (e.g. d=1 is {"a":1}).
	makeNested := func(d int) string {
		return strings.Repeat(`{"a":`, d) + `1` + strings.Repeat(`}`, d)
	}

	// Envelope root object is depth 1:
	// - extension with 63 nested objects => total depth 64 (PASSES!)
	// - extension with 64 nested objects => total depth 65 (FAILS!)
	// - params (depth 2) -> _meta (depth 3) -> x with 61 nested => total depth 64 (PASSES!)
	// - params (depth 2) -> _meta (depth 3) -> x with 62 nested => total depth 65 (FAILS!)
	in := strings.Join([]string{
		initFrame("1"),
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","ext":` + makeNested(63) + `,"params":{"name":"cnmcdata_list_groups","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","ext":` + makeNested(64) + `,"params":{"name":"cnmcdata_list_groups","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"_meta":{"x":` + makeNested(61) + `},"name":"cnmcdata_list_groups","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"_meta":{"x":` + makeNested(62) + `},"name":"cnmcdata_list_groups","arguments":{}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), client, "1.0.0", strings.NewReader(in), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected exactly 2 HTTP hits (depth 64 only; depth 65 must fail pre-IO), got %d", hits.Load())
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 5 {
		t.Fatalf("expected 5 responses, got %d:\n%s", len(resps), out.String())
	}
	byID := map[float64]map[string]any{}
	nullErrs := 0
	for _, r := range resps {
		if r["id"] == nil && r["error"] != nil {
			nullErrs++
		} else if id, ok := r["id"].(float64); ok {
			byID[id] = r
		}
	}
	if byID[2]["result"] == nil || byID[4]["result"] == nil {
		t.Fatalf("depth 64 requests should succeed: id2=%+v id4=%+v", byID[2], byID[4])
	}
	if nullErrs != 2 {
		t.Fatalf("expected 2 depth-65 rejections, got %d:\n%s", nullErrs, out.String())
	}
}

func TestM16WideShallowFrameRejectedInFirstPass(t *testing.T) {
	var wideRoot strings.Builder
	wideRoot.WriteString(`{"jsonrpc":"2.0","id":1,"method":"ping"`)
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(&wideRoot, `,"k%d":1`, i)
	}
	wideRoot.WriteString("}\n")

	var wideExt strings.Builder
	wideExt.WriteString(`{"jsonrpc":"2.0","id":2,"method":"ping","ext":{`)
	for i := 0; i < 1000; i++ {
		if i > 0 {
			wideExt.WriteByte(',')
		}
		fmt.Fprintf(&wideExt, `"k%d":1`, i)
	}
	wideExt.WriteString("}}\n")

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), nil, "1.0.0", strings.NewReader(wideRoot.String()+wideExt.String()), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 2 {
		t.Fatalf("expected 2 error responses, got %d", len(resps))
	}
	for i, r := range resps {
		if r["error"] == nil {
			t.Fatalf("wide frame %d should have been rejected, got %+v", i, r)
		}
	}
}

func TestL07StrictHandshakeInitializedNotification(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`{"success":true,"result":[]}`))
	}))
	defer srv.Close()
	client := ckan.NewClient(ckan.WithBaseURL(srv.URL), ckan.WithRetryDelay(0))

	in := strings.Join([]string{
		initFrame("1"),
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,                                                         // before initialized -> -32600
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`, // before initialized -> -32600
		`{"jsonrpc":"2.0","method":"notifications/initialized","params":{"bad":1}}`,                              // malformed notification -> ignored, still not ready
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`, // still not ready -> -32600
		`{"jsonrpc":"2.0","id":5,"method":"ping"}`,                                                               // ping allowed in initializing phase
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,                                                 // valid -> transitions to ready!
		`{"jsonrpc":"2.0","id":6,"method":"tools/list"}`,                                                         // succeeds
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"cnmcdata_list_groups","arguments":{}}}`, // succeeds (1 hit)
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), client, "1.0.0", strings.NewReader(in), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected strictly 1 GET after valid notifications/initialized, got %d", hits.Load())
	}
	resps := parseResponses(t, out.String())
	byID := map[float64]map[string]any{}
	for _, r := range resps {
		if id, ok := r["id"].(float64); ok {
			byID[id] = r
		}
	}
	for _, badID := range []float64{2, 3, 4} {
		if byID[badID]["error"] == nil {
			t.Fatalf("id %.0f should fail before valid notifications/initialized, got %+v", badID, byID[badID])
		}
	}
	for _, okID := range []float64{5, 6, 7} {
		if byID[okID]["result"] == nil {
			t.Fatalf("id %.0f should succeed, got %+v", okID, byID[okID])
		}
	}
}

func TestL08SIGTERMWithBlockedOutputReturnsErrorCleanIdleReturnsNil(t *testing.T) {
	t.Run("cancel with blocked stdout returns error", func(t *testing.T) {
		bw := &blockingWriter{
			blockCh:    make(chan struct{}),
			firstWrite: make(chan struct{}, 1),
		}
		defer close(bw.blockCh)

		ctx, cancel := context.WithCancel(context.Background())
		pr, pw := io.Pipe()
		defer pw.Close()

		opts := defaultServeOptions()
		opts.writeShutdownTimeout = 80 * time.Millisecond

		done := make(chan error, 1)
		go func() {
			done <- serveStdio(ctx, nil, "1.0.0", pr, bw, opts)
		}()

		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n")
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":2,"method":"ping"}`+"\n")
		<-bw.firstWrite
		cancel()

		err := <-done
		if err == nil {
			t.Fatal("expected non-nil error when shutdown abandons a blocked stdout write")
		}
	})

	t.Run("cancel while idle returns nil", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		pr, pw := io.Pipe()
		defer pw.Close()

		var out bytes.Buffer
		done := make(chan error, 1)
		go func() {
			done <- ServeStdio(ctx, nil, "1.0.0", pr, &out)
		}()

		time.Sleep(30 * time.Millisecond)
		cancel()

		if err := <-done; err != nil {
			t.Fatalf("expected nil on clean idle cancellation, got %v", err)
		}
	})
}

func TestL09Symmetric2MiBFrameCap(t *testing.T) {
	prefix := `{"jsonrpc":"2.0","id":1,"method":"ping"}`
	exact2MiB := prefix + strings.Repeat(" ", (2<<20)-len(prefix)) + "\n"
	over2MiB := prefix + strings.Repeat(" ", (2<<20)-len(prefix)+1) + "\n"
	recovery := `{"jsonrpc":"2.0","id":2,"method":"ping"}` + "\n"

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), nil, "1.0.0", strings.NewReader(exact2MiB+over2MiB+recovery), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 3 {
		t.Fatalf("expected 3 responses, got %d:\n%s", len(resps), out.String())
	}
	if resps[0]["result"] == nil {
		t.Fatalf("exact 2 MiB frame should succeed, got %+v", resps[0])
	}
	if resps[1]["error"] == nil || resps[1]["id"] != nil {
		t.Fatalf("2 MiB + 1 frame should fail with id:null error, got %+v", resps[1])
	}
	if resps[2]["result"] == nil || resps[2]["id"] != float64(2) {
		t.Fatalf("next line after oversized frame should recover, got %+v", resps[2])
	}
}

// Unused sync import guard check if needed.
var _ = sync.Mutex{}
