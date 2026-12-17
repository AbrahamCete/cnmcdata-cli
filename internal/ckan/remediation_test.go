package ckan

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestH01TieBreakerSortAndPagination(t *testing.T) {
	t.Run("wire sort appends _id tie-breaker matching direction", func(t *testing.T) {
		tests := []struct {
			name     string
			inSort   string
			wantWire string
		}{
			{name: "desc column gets _id desc", inSort: "mes desc", wantWire: "mes desc,_id desc"},
			{name: "asc column gets _id asc", inSort: "mes asc", wantWire: "mes asc,_id asc"},
			{name: "_id desc stays single column", inSort: "_id desc", wantWire: "_id desc"},
			{name: "_id asc stays single column", inSort: "_id asc", wantWire: "_id asc"},
			{name: "empty sort omitted", inSort: "", wantWire: ""},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var gotWireSort string
				var hasSortParam bool
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hasSortParam = r.URL.Query().Has("sort")
					gotWireSort = r.URL.Query().Get("sort")
					sortField := ""
					if hasSortParam {
						sortField = `,"sort":` + fmt.Sprintf("%q", gotWireSort)
					}
					_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":2,"total":2,"total_was_estimated":false` + sortField + `,"fields":[{"id":"_id","type":"int"},{"id":"mes","type":"text"}],"records":[{"_id":10,"mes":"2026-09"}]}}`))
				}))
				defer srv.Close()

				c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
				res, err := c.QueryResource(context.Background(), QueryResourceOptions{
					ResourceID: "res-1",
					Sort:       tt.inSort,
					Limit:      2,
				})
				if err != nil {
					t.Fatalf("QueryResource failed: %v", err)
				}
				if gotWireSort != tt.wantWire {
					t.Fatalf("wire sort = %q (has=%v), want %q", gotWireSort, hasSortParam, tt.wantWire)
				}
				if tt.wantWire == "" && hasSortParam {
					t.Fatal("expected sort param to be omitted when empty")
				}
				if res.Sort != tt.inSort {
					t.Fatalf("res.Sort = %q, want %q", res.Sort, tt.inSort)
				}
				if res.EffectiveSort != tt.wantWire {
					t.Fatalf("res.EffectiveSort = %q, want %q", res.EffectiveSort, tt.wantWire)
				}
			})
		}
	})

	t.Run("adjacent pages over tied rows stay disjoint when tie-breaker sent", func(t *testing.T) {
		// Simulate 6 tied rows all with mes="2026-09" and distinct _id 1..6.
		// If sort lacks _id tie-breaker, simulate PostgreSQL nondeterministic overlap.
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sortVal := r.URL.Query().Get("sort")
			offset := r.URL.Query().Get("offset")
			var recs string
			if sortVal == "mes desc,_id desc" {
				switch offset {
				case "", "0":
					recs = `[{"_id":6,"mes":"2026-09"},{"_id":5,"mes":"2026-09"}]`
				case "2":
					recs = `[{"_id":4,"mes":"2026-09"},{"_id":3,"mes":"2026-09"}]`
				case "4":
					recs = `[{"_id":2,"mes":"2026-09"},{"_id":1,"mes":"2026-09"}]`
				}
			} else {
				// Simulate duplicate overlap when non-unique sort is sent.
				recs = `[{"_id":6,"mes":"2026-09"},{"_id":5,"mes":"2026-09"}]`
			}
			offJSON := ""
			if offset != "" {
				offJSON = `,"offset":` + offset
			}
			_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":2` + offJSON + `,"sort":` + fmt.Sprintf("%q", sortVal) + `,"total":6,"total_was_estimated":false,"fields":[{"id":"_id","type":"int"},{"id":"mes","type":"text"}],"records":` + recs + `}}`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		seen := map[string]bool{}
		for _, off := range []int{0, 2, 4} {
			res, err := c.QueryResource(context.Background(), QueryResourceOptions{
				ResourceID: "res-1",
				Sort:       "mes desc",
				Limit:      2,
				Offset:     off,
			})
			if err != nil {
				t.Fatalf("offset %d failed: %v", off, err)
			}
			for _, rec := range res.Records {
				id := fmt.Sprintf("%v", rec["_id"])
				if seen[id] {
					t.Fatalf("duplicate _id %s across adjacent pages", id)
				}
				seen[id] = true
			}
		}
		if len(seen) != 6 {
			t.Fatalf("expected 6 distinct _id values across 3 pages, got %d", len(seen))
		}
	})
}

func TestH02ContradictoryEchoesAndBounds(t *testing.T) {
	t.Run("datastore contradictory echoes rejected", func(t *testing.T) {
		tests := []struct {
			name string
			opts QueryResourceOptions
			body string
		}{
			{
				name: "wrong offset limit filters sort",
				opts: QueryResourceOptions{ResourceID: "res-1", Offset: 100, Limit: 5, FiltersRaw: `{"mes":"2026-09"}`, Sort: "mes desc"},
				body: `{"success":true,"result":{"resource_id":"res-1","offset":0,"limit":1,"filters":{"mes":"2022-01"},"sort":"_id asc","total":10,"records":[{"_id":1,"mes":"2022-01"}]}}`,
			},
			{
				name: "mismatched filters echo",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5, FiltersRaw: `{"x":1}`},
				body: `{"success":true,"result":{"resource_id":"res-1","limit":5,"filters":{"x":2},"total":1,"records":[{"_id":1,"x":2}]}}`,
			},
			{
				name: "mismatched q echo",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5, Query: "fibra"},
				body: `{"success":true,"result":{"resource_id":"res-1","limit":5,"q":"gas","total":1,"records":[{"_id":1}]}}`,
			},
			{
				name: "missing resource_id",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5},
				body: `{"success":true,"result":{"limit":5,"total":1,"records":[{"_id":1}]}}`,
			},
			{
				name: "blank resource_id",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5},
				body: `{"success":true,"result":{"resource_id":"   ","limit":5,"total":1,"records":[{"_id":1}]}}`,
			},
			{
				name: "padded resource_id echo rejected",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5},
				body: `{"success":true,"result":{"resource_id":" res-1 ","limit":5,"total":1,"records":[{"_id":1}]}}`,
			},
			{
				name: "invalid paging types",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5},
				body: `{"success":true,"result":{"resource_id":"res-1","limit":"5","offset":"0","records":[]}}`,
			},
			{
				name: "mixed-case echo alias Filters",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5, FiltersRaw: `{"x":1}`},
				body: `{"success":true,"result":{"resource_id":"res-1","limit":5,"Filters":{"x":1},"records":[]}}`,
			},
			{
				name: "mixed-case echo alias Sort",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5, Sort: "mes desc"},
				body: `{"success":true,"result":{"resource_id":"res-1","limit":5,"Sort":"mes desc,_id desc","records":[]}}`,
			},
			{
				name: "impossible exact total with offset",
				opts: QueryResourceOptions{ResourceID: "res-1", Limit: 5, Offset: 100},
				body: `{"success":true,"result":{"resource_id":"res-1","limit":5,"offset":100,"total":1,"total_was_estimated":false,"records":[{"_id":1}]}}`,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = w.Write([]byte(tt.body))
				}))
				defer srv.Close()

				c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
				_, err := c.QueryResource(context.Background(), tt.opts)
				var upErr *UpstreamError
				if !errors.As(err, &upErr) {
					t.Fatalf("expected *UpstreamError for %s, got %T (%v)", tt.name, err, err)
				}
			})
		}
	})

	t.Run("package_search impossible count and impossible group rejected", func(t *testing.T) {
		tests := []struct {
			name string
			opts SearchDatasetsOptions
			body string
		}{
			{
				name: "nonempty page with offset exceeding exact count",
				opts: SearchDatasetsOptions{Limit: 5, Offset: 10},
				body: `{"success":true,"result":{"count":1,"results":[{"id":"u1","name":"ds_1","title":"T"}]}}`,
			},
			{
				name: "explicit groups array contradicts requested group",
				opts: SearchDatasetsOptions{Group: "grupo_telco", Limit: 5},
				body: `{"success":true,"result":{"count":1,"results":[{"id":"u1","name":"ds_1","title":"T","groups":[{"name":"grupo_postal"}]}]}}`,
			},
			{
				name: "explicit empty groups array contradicts requested group",
				opts: SearchDatasetsOptions{Group: "grupo_telco", Limit: 5},
				body: `{"success":true,"result":{"count":1,"results":[{"id":"u1","name":"ds_1","title":"T","groups":[]}]}}`,
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = w.Write([]byte(tt.body))
				}))
				defer srv.Close()

				c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
				_, err := c.SearchDatasets(context.Background(), tt.opts)
				var upErr *UpstreamError
				if !errors.As(err, &upErr) {
					t.Fatalf("expected *UpstreamError for %s, got %T (%v)", tt.name, err, err)
				}
			})
		}
	})
}

func TestH03FilterNumericPrecisionPreserved(t *testing.T) {
	literals := []string{
		"1.0000000000000001",
		"9007199254740992.5",
		"9223372036854775809",
		"9007199254740993",
	}
	for _, lit := range literals {
		t.Run(lit, func(t *testing.T) {
			var gotFiltersParam string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotFiltersParam = r.URL.Query().Get("filters")
				_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":1,"filters":` + gotFiltersParam + `,"total":1,"records":[{"_id":1,"v":` + lit + `}]}}`))
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			res, err := c.QueryResource(context.Background(), QueryResourceOptions{
				ResourceID: "res-1",
				FiltersRaw: `{"v":` + lit + `}`,
				Limit:      1,
			})
			if err != nil {
				t.Fatalf("QueryResource(%s) failed: %v", lit, err)
			}
			wantWire := `{"v":` + lit + `}`
			if gotFiltersParam != wantWire {
				t.Fatalf("wire filters param = %s, want %s", gotFiltersParam, wantWire)
			}
			encoded, err := json.Marshal(res)
			if err != nil {
				t.Fatalf("json.Marshal failed: %v", err)
			}
			if !strings.Contains(string(encoded), `"filters":{"v":`+lit+`}`) {
				t.Fatalf("result JSON lost precision: %s", string(encoded))
			}
		})
	}
}

func TestM01StrictRedirectGuard(t *testing.T) {
	badTargets := []struct {
		name   string
		target string
	}{
		{name: "malformed percent escape in query", target: "/group_list?all_fields=true&extra=%ZZ"},
		{name: "semicolon in query", target: "/group_list?all_fields=true&all_fields=false;bad"},
		{name: "encoded dot-dot path traversal", target: "/other/%2e%2e/group_list?all_fields=true"},
		{name: "encoded slash path traversal", target: "/gone%2F..%2Fgroup_list?all_fields=true"},
		{name: "raw dot-dot path traversal", target: "/other/../group_list?all_fields=true"},
		{name: "duplicate slashes", target: "/group_list//?all_fields=true"},
	}

	for _, tt := range badTargets {
		t.Run(tt.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Location", tt.target)
				w.WriteHeader(http.StatusFound)
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.ListGroups(context.Background(), "")
			if err == nil {
				t.Fatalf("expected redirect %q to be rejected", tt.target)
			}
			if hits.Load() != 1 {
				t.Fatalf("expected strictly 1 hit on refused redirect %q, got %d", tt.target, hits.Load())
			}
		})
	}

	t.Run("narrow single trailing slash allowed", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				w.Header().Set("Location", "/group_list/?all_fields=true")
				w.WriteHeader(http.StatusMovedPermanently)
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"result":[{"name":"grupo_telco"}]}`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.ListGroups(context.Background(), "")
		if err != nil || res.Count != 1 || hits.Load() != 2 {
			t.Fatalf("expected trailing-slash redirect to succeed: hits=%d res=%+v err=%v", hits.Load(), res, err)
		}
	})
}

func TestM02WireAttemptBudgetAndPermanentErrors(t *testing.T) {
	t.Run("keep-alive reused connection drop never exceeds 2 total wire GETs", func(t *testing.T) {
		var gets atomic.Int32
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		defer ln.Close()

		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				go func(nc net.Conn) {
					defer nc.Close()
					buf := make([]byte, 4096)
					for {
						_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
						n, rerr := nc.Read(buf)
						if rerr != nil || n == 0 {
							return
						}
						cur := gets.Add(1)
						if cur == 1 {
							// First call succeeds on keep-alive connection.
							body := `{"success":true,"result":[{"name":"grupo_telco"}]}`
							fmt.Fprintf(nc, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: keep-alive\r\n\r\n%s", len(body), body)
							continue
						}
						// Subsequent requests: read request then drop connection immediately!
						return
					}
				}(conn)
			}
		}()

		// Even with an injected keep-alive client, wire attempts for the 2nd op must stay <= 2.
		kaClient := &http.Client{
			Transport: &http.Transport{
				Proxy:             nil,
				DisableKeepAlives: false,
			},
		}
		c := NewClient(
			WithBaseURL("http://"+ln.Addr().String()),
			WithHTTPClient(kaClient),
			WithRetryDelay(0),
		)
		if _, err := c.ListGroups(context.Background(), ""); err != nil {
			t.Fatalf("first call failed: %v", err)
		}
		before := gets.Load()
		_, _ = c.ListGroups(context.Background(), "")
		secondOpHits := gets.Load() - before
		if secondOpHits > 2 {
			t.Fatalf("second operation sent %d wire GETs (budget max 2)", secondOpHits)
		}
	})

	t.Run("plaintext server on https target fails in 1 connection without retry", func(t *testing.T) {
		var conns atomic.Int32
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		defer ln.Close()
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				conns.Add(1)
				_, _ = io.WriteString(conn, "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
				_ = conn.Close()
			}
		}()

		c := NewClient(WithBaseURL("https://"+ln.Addr().String()), WithRetryDelay(0))
		_, err = c.ListGroups(context.Background(), "")
		if err == nil {
			t.Fatal("expected TLS error on plaintext HTTP server")
		}
		if conns.Load() != 1 {
			t.Fatalf("expected 1 connection (zero retries on plaintext-to-TLS), got %d", conns.Load())
		}
	})

	t.Run("fatal TLS protocol version alert fails in 1 connection without retry", func(t *testing.T) {
		cert := mustSelfSignedCert(t)
		var conns atomic.Int32
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		defer ln.Close()
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				conns.Add(1)
				tlsConn := tls.Server(conn, &tls.Config{
					Certificates: []tls.Certificate{cert},
					MinVersion:   tls.VersionTLS13,
					MaxVersion:   tls.VersionTLS13,
				})
				_ = tlsConn.Handshake()
				_ = tlsConn.Close()
			}
		}()

		// Force client MaxVersion TLS 1.2 against TLS 1.3-only server to trigger fatal protocol_version alert.
		hc := &http.Client{
			Transport: &http.Transport{
				Proxy: nil,
				TLSClientConfig: &tls.Config{
					MaxVersion: tls.VersionTLS12,
				},
			},
		}
		c := NewClient(WithBaseURL("https://"+ln.Addr().String()), WithHTTPClient(hc), WithRetryDelay(0))
		_, err = c.ListGroups(context.Background(), "")
		if err == nil {
			t.Fatal("expected TLS protocol alert failure")
		}
		if conns.Load() != 1 {
			t.Fatalf("expected 1 connection (zero retries on TLS alert), got %d", conns.Load())
		}
	})

	t.Run("malformed gzip and bad gzip checksum fail in 1 GET without retry", func(t *testing.T) {
		var validGz bytes.Buffer
		gw := gzip.NewWriter(&validGz)
		_, _ = gw.Write([]byte(`{"success":true,"result":[]}`))
		_ = gw.Close()
		corruptChecksum := append([]byte(nil), validGz.Bytes()...)
		corruptChecksum[len(corruptChecksum)-5] ^= 0xff // flip CRC32 byte

		cases := []struct {
			name string
			body []byte
		}{
			{name: "malformed gzip header", body: []byte("not-gzip-at-all")},
			{name: "corrupt gzip checksum", body: corruptChecksum},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var hits atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Content-Encoding", "gzip")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(tc.body)
				}))
				defer srv.Close()

				c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
				_, err := c.ListGroups(context.Background(), "")
				if err == nil {
					t.Fatalf("expected error for %s", tc.name)
				}
				if hits.Load() != 1 {
					t.Fatalf("%s: expected 1 GET (zero retries), got %d", tc.name, hits.Load())
				}
			})
		}
	})
}

func TestM03ContradictoryAndIncompleteCKANEnvelopes(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		body      string
		wantNF    bool
		wantUpErr bool
	}{
		{
			name:      "200 success=true with non-null error rejected as UpstreamError",
			status:    200,
			body:      `{"success":true,"result":{"id":"u1","name":"ds_1"},"error":{"__type":"Not Found Error"}}`,
			wantUpErr: true,
		},
		{
			name:      "200 success=false with __type before __TYPE alias",
			status:    200,
			body:      `{"success":false,"error":{"__type":"Not Found Error","__TYPE":"Validation Error"}}`,
			wantUpErr: true,
		},
		{
			name:      "200 success=false with __TYPE alias before __type",
			status:    200,
			body:      `{"success":false,"error":{"__TYPE":"Validation Error","__type":"Not Found Error"}}`,
			wantUpErr: true,
		},
		{
			name:      "200 padded Not Found Error rejected as UpstreamError",
			status:    200,
			body:      `{"success":false,"error":{"__type":" Not Found Error "}}`,
			wantUpErr: true,
		},
		{
			name:      "409 success=true with Not Found Error rejected as UpstreamError",
			status:    409,
			body:      `{"success":true,"error":{"__type":"Not Found Error"}}`,
			wantUpErr: true,
		},
		{
			name:      "409 oversized >64KiB body rejected as UpstreamError",
			status:    409,
			body:      `{"success":false,"error":{"__type":"Not Found Error","pad":"` + strings.Repeat("A", maxErrorBodyBytes+100) + `"}}`,
			wantUpErr: true,
		},
		{
			name:      "404 Authorization Error returns UpstreamError not NotFoundError",
			status:    404,
			body:      `{"success":false,"error":{"__type":"Authorization Error","message":"forbidden"}}`,
			wantUpErr: true,
		},
		{
			name:   "404 plain HTML fallback returns NotFoundError",
			status: 404,
			body:   `<html><body>404 Not Found</body></html>`,
			wantNF: true,
		},
		{
			name:   "404 canonical CKAN Not Found Error returns NotFoundError",
			status: 404,
			body:   `{"success":false,"error":{"__type":"Not Found Error","message":"No encontrado"}}`,
			wantNF: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.GetDataset(context.Background(), "ds_1")
			if tt.wantNF {
				var nf *NotFoundError
				if !errors.As(err, &nf) {
					t.Fatalf("expected *NotFoundError, got %T (%v)", err, err)
				}
				return
			}
			if tt.wantUpErr {
				var up *UpstreamError
				if !errors.As(err, &up) {
					t.Fatalf("expected *UpstreamError, got %T (%v)", err, err)
				}
				var nf *NotFoundError
				if errors.As(err, &nf) {
					t.Fatalf("unexpected *NotFoundError: %v", err)
				}
			}
		})
	}
}

func TestM04RedactedErrorsAndNoRawEcho(t *testing.T) {
	canary := "AUDIT_CANARY"

	t.Run("unknown CKAN __type does not reflect canary", func(t *testing.T) {
		for _, status := range []int{200, 409} {
			for _, typ := range []string{
				"https://secret.invalid/path?token=" + canary,
				"Bearer " + canary,
			} {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(status)
					_, _ = w.Write([]byte(`{"success":false,"error":{"__type":` + fmt.Sprintf("%q", typ) + `,"message":"secret"}}`))
				}))
				c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
				_, err := c.GetDataset(context.Background(), "ds_1")
				srv.Close()
				if err == nil {
					t.Fatal("expected error")
				}
				if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), "secret") {
					t.Fatalf("CKAN error reflected sensitive __type: %q", err.Error())
				}
			}
		}
	})

	t.Run("validation errors do not echo raw URL/token values", func(t *testing.T) {
		secretURL := "https://secret.invalid/x?token=" + canary
		errs := []error{
			func() error { _, e := ValidateDatasetID(secretURL); return e }(),
			func() error { _, e := ValidateResourceID(secretURL); return e }(),
			func() error { _, e := ValidateGroupSlug(secretURL); return e }(),
			func() error { _, e := ValidateSortExpr(secretURL + " asc"); return e }(),
			func() error { _, _, e := ValidateFiltersJSON(`{"` + secretURL + `":1}`); return e }(),
		}
		for i, err := range errs {
			if err == nil {
				t.Fatalf("case %d: expected validation error", i)
			}
			if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), "secret.invalid") {
				t.Fatalf("case %d: validation error echoed raw value: %q", i, err.Error())
			}
		}
	})
}

func TestM05KeepAliveExtraBytesDoNotLeak(t *testing.T) {
	canary := "TOKEN_CANARY"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 4096)
		_, _ = conn.Read(buf)
		body := `{"success":true,"result":[{"name":"grupo_telco"}]}`
		// Write exact Content-Length response followed immediately by unsolicited bytes containing canary.
		fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%sGET https://secret.invalid/?token=%s HTTP/1.1\r\n\r\n", len(body), body, canary)
		time.Sleep(150 * time.Millisecond)
	}()

	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(origOut)

	c := NewClient(WithBaseURL("http://"+ln.Addr().String()), WithRetryDelay(0))
	res, err := c.ListGroups(context.Background(), "")
	if err != nil || res.Count != 1 {
		t.Fatalf("ListGroups failed: res=%+v err=%v", res, err)
	}
	time.Sleep(50 * time.Millisecond)
	if strings.Contains(logBuf.String(), canary) {
		t.Fatalf("unsolicited keep-alive bytes leaked to stdlib logger: %q", logBuf.String())
	}
}

func TestM06StructuralBudgets(t *testing.T) {
	t.Run("500 x 501 object members rejected before materialization", func(t *testing.T) {
		var obj strings.Builder
		obj.WriteByte('{')
		for j := 0; j < 501; j++ {
			if j > 0 {
				obj.WriteByte(',')
			}
			fmt.Fprintf(&obj, `"k%d":1`, j)
		}
		obj.WriteByte('}')
		oneObj := obj.String()

		var body strings.Builder
		body.WriteString(`{"success":true,"result":{"resource_id":"res-1","records":[`)
		for i := 0; i < 500; i++ {
			if i > 0 {
				body.WriteByte(',')
			}
			body.WriteString(oneObj)
		}
		body.WriteString(`]}}`)

		err := validateUpstreamJSONWithLimits(context.Background(), []byte(body.String()), streamLimits{
			namedArrayKey:    "records",
			maxNamedArray:    maxDatastoreRows,
			maxNestedArray:   maxNestedArrayElements,
			maxTotalElements: maxTotalElements,
		})
		if err == nil {
			t.Fatal("expected 500x501 object members (250,500) to exceed aggregate member budget")
		}
	})

	t.Run("3 MiB number token rejected", func(t *testing.T) {
		bigNum := strings.Repeat("9", 3<<20)
		body := []byte(`{"success":true,"result":{"resource_id":"res-1","records":[{"a":` + bigNum + `}]}}`)
		err := validateUpstreamJSONWithLimits(context.Background(), body, streamLimits{})
		if err == nil {
			t.Fatal("expected 3 MiB number token to be rejected")
		}
	})

	t.Run("512 vs 513 object keys and depth 32 vs 33 boundaries", func(t *testing.T) {
		makeObj := func(n int) []byte {
			var b strings.Builder
			b.WriteByte('{')
			for i := 0; i < n; i++ {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, `"k%d":1`, i)
			}
			b.WriteByte('}')
			return []byte(b.String())
		}
		if err := validateUpstreamJSONWithLimits(context.Background(), makeObj(512), streamLimits{}); err != nil {
			t.Fatalf("512 keys should pass: %v", err)
		}
		if err := validateUpstreamJSONWithLimits(context.Background(), makeObj(513), streamLimits{}); err == nil {
			t.Fatal("513 keys should fail")
		}
		makeNested := func(depth int) []byte {
			return []byte(strings.Repeat(`{"a":`, depth) + `1` + strings.Repeat(`}`, depth))
		}
		if err := validateUpstreamJSONWithLimits(context.Background(), makeNested(32), streamLimits{}); err != nil {
			t.Fatalf("depth 32 should pass: %v", err)
		}
		if err := validateUpstreamJSONWithLimits(context.Background(), makeNested(33), streamLimits{}); err == nil {
			t.Fatal("depth 33 should fail")
		}
	})
}

func TestM07ResourceDiscoveryIdentityValidation(t *testing.T) {
	t.Run("missing resource id emits warning and tracks unusable count", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u1","name":"ds_1","num_resources":1,"resources":[{"name":"no-id","datastore_active":true}]}}`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.GetDataset(context.Background(), "ds_1")
		if err != nil {
			t.Fatalf("GetDataset failed: %v", err)
		}
		if len(res.Warnings) == 0 {
			t.Fatal("expected warning for active resource missing ID")
		}
		if res.Dataset.UnusableResources != 1 {
			t.Fatalf("expected UnusableResources=1, got %d", res.Dataset.UnusableResources)
		}
	})

	t.Run("invalid resource id never advertised in datastore_resource_ids", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u1","name":"ds_1","resources":[{"id":"not/an/id","datastore_active":true},{"id":"valid_res_1","datastore_active":true}]}}`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.GetDataset(context.Background(), "ds_1")
		if err != nil {
			t.Fatalf("GetDataset failed: %v", err)
		}
		if len(res.Dataset.DatastoreResourceIDs) != 1 || res.Dataset.DatastoreResourceIDs[0] != "valid_res_1" {
			t.Fatalf("unexpected datastore_resource_ids: %+v", res.Dataset.DatastoreResourceIDs)
		}
		for _, id := range res.Dataset.DatastoreResourceIDs {
			if _, verr := ValidateResourceID(id); verr != nil {
				t.Fatalf("advertised unusable datastore_resource_id %q: %v", id, verr)
			}
		}
		if len(res.Warnings) == 0 {
			t.Fatal("expected warning for unusable resource id")
		}
	})

	t.Run("colliding padded and unpadded resource ids rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u1","name":"ds_1","resources":[{"id":"  r1  ","datastore_active":true},{"id":"r1","datastore_active":false}]}}`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.GetDataset(context.Background(), "ds_1")
		var up *UpstreamError
		if !errors.As(err, &up) {
			t.Fatalf("expected *UpstreamError on colliding resource IDs, got %T (%v)", err, err)
		}
	})
}

func TestM09EstimatedTotals(t *testing.T) {
	t.Run("estimated total smaller than records allowed", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":5,"total":1,"total_was_estimated":true,"records":[{"_id":1},{"_id":2}]}}`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.QueryResource(context.Background(), QueryResourceOptions{ResourceID: "res-1", Limit: 5})
		if err != nil {
			t.Fatalf("expected estimated total to be accepted, got %v", err)
		}
		if res.Total == nil || *res.Total != 1 || res.TotalWasEstimated == nil || !*res.TotalWasEstimated {
			t.Fatalf("unexpected total/estimated fields: total=%v est=%v", res.Total, res.TotalWasEstimated)
		}
	})

	t.Run("negative estimated total still rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":5,"total":-1,"total_was_estimated":true,"records":[]}}`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		if _, err := c.QueryResource(context.Background(), QueryResourceOptions{ResourceID: "res-1", Limit: 5}); err == nil {
			t.Fatal("expected negative estimated total to be rejected")
		}
	})
}

func TestL01RetryAfterStrictASCIIWhitespace(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Retry-After", "\u00a00\u00a0")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	_, err := c.ListGroups(context.Background(), "")
	if err == nil {
		t.Fatal("expected 503 error")
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 hit (zero retries on non-ASCII NBSP Retry-After), got %d", hits.Load())
	}

	if val, wait, ok := parseRetryAfterHeaders([]string{" \t0\t "}, time.Now()); !ok || val != "0" || wait != 0 {
		t.Fatalf("expected ASCII OWS Retry-After to succeed, got val=%q wait=%v ok=%v", val, wait, ok)
	}
}

func TestL02GroupsUpstreamTotalCountsReceivedRows(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true,"result":[{"id":"g1","name":"grupo_telco"},{"id":"g2","title":"Missing Name"}]}`))
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.ListGroups(context.Background(), "")
	if err != nil {
		t.Fatalf("ListGroups failed: %v", err)
	}
	if res.UpstreamTotal != 2 || res.Count != 1 || len(res.Warnings) == 0 {
		t.Fatalf("expected UpstreamTotal=2 Count=1 with warning, got UpstreamTotal=%d Count=%d Warnings=%v", res.UpstreamTotal, res.Count, res.Warnings)
	}
}

func TestL03PackageListStrictValidation(t *testing.T) {
	badPayloads := []struct {
		name string
		body string
	}{
		{name: "null entry", body: `{"success":true,"result":["ds_1",null]}`},
		{name: "blank entry", body: `{"success":true,"result":["ds_1",""]}`},
		{name: "invalid slug", body: `{"success":true,"result":["ds_1","bad/id"]}`},
		{name: "whitespace padded", body: `{"success":true,"result":[" ds_1 "]}`},
		{name: "duplicate id", body: `{"success":true,"result":["ds_1","ds_1"]}`},
	}
	for _, tt := range badPayloads {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tt.body))
			}))
			defer srv.Close()
			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			if _, err := c.ListPackageIDs(context.Background()); err == nil {
				t.Fatalf("expected error for %s", tt.name)
			}
		})
	}
}

func TestL04RepeatedExtrasMetadata(t *testing.T) {
	tests := []struct {
		name           string
		extras         string
		wantPeriod     string
		wantUpdateNote string
	}{
		{
			name:           "conflicting periodo 2024 then 2026 warns and keeps first",
			extras:         `[{"key":"periodo","value":"2024"},{"key":"periodo","value":"2026"}]`,
			wantPeriod:     "2024",
			wantUpdateNote: "",
		},
		{
			name:           "conflicting periodo 2026 then 2024 warns and keeps first",
			extras:         `[{"key":"periodo","value":"2026"},{"key":"periodo","value":"2024"}]`,
			wantPeriod:     "2026",
			wantUpdateNote: "",
		},
		{
			name:           "novedad followed by null preserves note and warns",
			extras:         `[{"key":"novedad","value":"Septiembre 2026"},{"key":"novedad","value":null}]`,
			wantUpdateNote: "Septiembre 2026",
		},
		{
			name:           "null followed by novedad preserves note and warns",
			extras:         `[{"key":"novedad","value":null},{"key":"novedad","value":"Septiembre 2026"}]`,
			wantUpdateNote: "Septiembre 2026",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"success":true,"result":{"id":"u1","name":"ds_1","extras":` + tt.extras + `}}`))
			}))
			defer srv.Close()
			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			res, err := c.GetDataset(context.Background(), "ds_1")
			if err != nil {
				t.Fatalf("GetDataset failed: %v", err)
			}
			if res.Dataset.CoveragePeriod != tt.wantPeriod {
				t.Fatalf("CoveragePeriod = %q, want %q", res.Dataset.CoveragePeriod, tt.wantPeriod)
			}
			if res.Dataset.UpdateNote != tt.wantUpdateNote {
				t.Fatalf("UpdateNote = %q, want %q", res.Dataset.UpdateNote, tt.wantUpdateNote)
			}
			if len(res.Warnings) == 0 {
				t.Fatal("expected warning on conflicting repeated extras")
			}
		})
	}
}

func TestL05DatastoreFieldsAndDuplicateRowIDs(t *testing.T) {
	t.Run("duplicate normalized field ids rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":5,"fields":[{"id":"x","type":"text"},{"id":"x ","type":"text"}],"records":[{"x":1}]}}`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		if _, err := c.QueryResource(context.Background(), QueryResourceOptions{ResourceID: "res-1", Limit: 5}); err == nil {
			t.Fatal("expected error on colliding/duplicate field IDs")
		}
	})

	t.Run("undeclared record keys and duplicate row _id warn while preserving raw rows", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"success":true,"result":{"resource_id":"res-1","limit":5,"fields":[{"id":"b","type":"text"}],"records":[{"_id":1,"a":50},{"_id":1,"a":60}]}}`))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.QueryResource(context.Background(), QueryResourceOptions{ResourceID: "res-1", Limit: 5})
		if err != nil {
			t.Fatalf("QueryResource failed: %v", err)
		}
		if len(res.Records) != 2 {
			t.Fatalf("expected both raw records preserved, got %d", len(res.Records))
		}
		joined := strings.Join(res.Warnings, " | ")
		if !strings.Contains(joined, "fields") || !strings.Contains(joined, "_id") {
			t.Fatalf("expected warnings for undeclared fields and duplicate _id, got %v", res.Warnings)
		}
	})
}

func TestL10StrictSlugAndGroupValidation(t *testing.T) {
	for _, bad := range []string{"-", "--", "___", "-_-"} {
		if _, err := ValidateDatasetID(bad); err == nil {
			t.Fatalf("ValidateDatasetID(%q) should fail", bad)
		}
		if _, err := ValidateResourceID(bad); err == nil {
			t.Fatalf("ValidateResourceID(%q) should fail", bad)
		}
		if _, err := ValidateGroupSlug(bad); err == nil {
			t.Fatalf("ValidateGroupSlug(%q) should fail", bad)
		}
	}
	for _, badGroup := range []string{"a", strings.Repeat("a", 101), "Grupo_Telco", "-abc", "abc-", "_abc"} {
		if _, err := ValidateGroupSlug(badGroup); err == nil {
			t.Fatalf("ValidateGroupSlug(%q) should fail", badGroup)
		}
	}
	for _, goodGroup := range []string{"ab", "grupo_telco", strings.Repeat("a", 100)} {
		if _, err := ValidateGroupSlug(goodGroup); err != nil {
			t.Fatalf("ValidateGroupSlug(%q) unexpected error: %v", goodGroup, err)
		}
	}
}

func mustSelfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
}
