package ckan

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateLoopbackBaseURL(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{name: "localhost http", input: "http://localhost:8080", want: "http://localhost:8080"},
		{name: "mixed-case LOCALHOST canonicalized", input: "HTTP://LOCALHOST:9090/", want: "http://localhost:9090"},
		{name: "127.0.0.1 with path", input: "http://127.0.0.1:8081/api/3/action/", want: "http://127.0.0.1:8081/api/3/action"},
		{name: "ipv6 loopback bracketed", input: "http://[::1]:8082", want: "http://[::1]:8082"},
		{name: "https localhost", input: "https://localhost", want: "https://localhost"},
		{name: "empty", input: "", wantErr: true},
		{name: "whitespace", input: "   \t  ", wantErr: true},
		{name: "remote host rejected", input: "https://catalogodatos.cnmc.es/api/3/action", wantErr: true},
		{name: "userinfo rejected", input: "http://user:pass@127.0.0.1:8080", wantErr: true},
		{name: "query rejected", input: "http://127.0.0.1:8080?a=1", wantErr: true},
		{name: "force query rejected", input: "http://127.0.0.1:8080?", wantErr: true},
		{name: "fragment rejected", input: "http://127.0.0.1:8080#frag", wantErr: true},
		{name: "empty fragment rejected", input: "http://127.0.0.1:8080#", wantErr: true},
		{name: "empty port rejected", input: "http://127.0.0.1:", wantErr: true},
		{name: "invalid port rejected", input: "http://127.0.0.1:70000", wantErr: true},
		{name: "unbracketed ipv6 rejected", input: "http://::1:8080", wantErr: true},
		{name: "control char rejected", input: "http://localhost:8080\n", wantErr: true},
		{name: "non-http scheme rejected", input: "file://localhost/etc/passwd", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidateLoopbackBaseURL(tt.input)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got %q", tt.input, got)
				}
				var valErr *ValidationError
				if !errors.As(err, &valErr) {
					t.Fatalf("expected *ValidationError, got %T", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tt.input, err)
			}
			if got != tt.want {
				t.Fatalf("ValidateLoopbackBaseURL(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestValidationHelpers(t *testing.T) {
	t.Run("dataset and resource IDs", func(t *testing.T) {
		valid := []string{"ds_24495_1", "datos-de-calidad-cnmc", "e6ba208c-47c5-4de0-89b5-790eec910f53", "A_1-b"}
		for _, id := range valid {
			if _, err := ValidateDatasetID(id); err != nil {
				t.Fatalf("ValidateDatasetID(%q) unexpected err: %v", id, err)
			}
			if _, err := ValidateResourceID(id); err != nil {
				t.Fatalf("ValidateResourceID(%q) unexpected err: %v", id, err)
			}
		}
		invalid := []string{"", " ds_1", "ds_1 ", "ds/1", "ds?x=1", "ds 1", "ds\x001", strings.Repeat("a", 129)}
		for _, id := range invalid {
			if _, err := ValidateDatasetID(id); err == nil {
				t.Fatalf("ValidateDatasetID(%q) expected error", id)
			}
			if _, err := ValidateResourceID(id); err == nil {
				t.Fatalf("ValidateResourceID(%q) expected error", id)
			}
		}
	})

	t.Run("sort expression", func(t *testing.T) {
		for _, s := range []string{"mes asc", "mes desc", "_id asc", "lineas_2025 desc"} {
			if got, err := ValidateSortExpr(s); err != nil || got != s {
				t.Fatalf("ValidateSortExpr(%q) = (%q, %v)", s, got, err)
			}
		}
		for _, s := range []string{"", "mes", "mes ASC", "mes DESC", "mes  asc", "mes asc; DROP TABLE", "mes-1 asc", " mes asc", "mes asc "} {
			if _, err := ValidateSortExpr(s); err == nil {
				t.Fatalf("ValidateSortExpr(%q) expected error", s)
			}
		}
	})

	t.Run("filters JSON", func(t *testing.T) {
		m, canon, err := ValidateFiltersJSON(`{"b": true, "a": "Líneas", "n": 42, "f": 3.5}`)
		if err != nil {
			t.Fatalf("ValidateFiltersJSON unexpected err: %v", err)
		}
		if len(m) != 4 || canon != `{"a":"Líneas","b":true,"f":3.5,"n":42}` {
			t.Fatalf("unexpected canonical filters: map=%v canon=%s", m, canon)
		}

		bad := []string{
			"",
			"{}",
			"[]",
			`{"a":"1","a":"2"}`,
			`{"a":null}`,
			`{"a":{"nested":1}}`,
			`{"a":[1,2]}`,
			`{"bad-key":"v"}`,
			`{"a":"\uD800"}`,
			`{"a":"ok"} trailing`,
			`{"a":"bad\u0007ctrl"}`,
		}
		for _, raw := range bad {
			if _, _, err := ValidateFiltersJSON(raw); err == nil {
				t.Fatalf("ValidateFiltersJSON(%q) expected error", raw)
			}
		}
	})

	t.Run("empty-folding filters rejected", func(t *testing.T) {
		for _, q := range []string{"   ", "---", "!!!", "???"} {
			if err := ValidateGroupsQuery(q); err == nil {
				t.Fatalf("ValidateGroupsQuery(%q) expected error", q)
			}
			if _, err := ValidateSearchDatasetsOptions(SearchDatasetsOptions{Query: q, Limit: 10}); err == nil {
				t.Fatalf("ValidateSearchDatasetsOptions(%q) expected error", q)
			}
		}
	})
}

func TestClientUserAgentAndSearchDatasets(t *testing.T) {
	var gotUA, gotQ, gotFQ, gotRows, gotStart string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/package_search" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		gotUA = r.Header.Get("User-Agent")
		gotQ = r.URL.Query().Get("q")
		gotFQ = r.URL.Query().Get("fq")
		gotRows = r.URL.Query().Get("rows")
		gotStart = r.URL.Query().Get("start")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"success": true,
			"result": {
				"count": 12,
				"results": [{
					"id": "88d9da65-d7a6-451d-9e3a-5592e5e8ca7f",
					"name": "ds_24495_1",
					"title": "Telecomunicaciones Mensual",
					"notes": "Lineas y portabilidades",
					"license_id": "CC-BY-SA-4.0",
					"isopen": true,
					"metadata_modified": "2026-11-13T06:42:40.363606",
					"num_resources": 2,
					"organization": {"name": "org_telco_visual", "title": "Telecomunicaciones y sector audiovisual"},
					"extras": [
						{"key": "periodo", "value": "Ene 2007 - Sep 2026"},
						{"key": "frecuenciaActualizacion", "value": "Mensual"},
						{"key": "novedad", "value": "Se incorporan datos de septiembre de 2026."}
					],
					"groups": [{"name": "grupo_telco"}],
					"resources": [
						{"id": "e6ba208c-47c5-4de0-89b5-790eec910f53", "name": "24495_1", "format": "CSV", "datastore_active": true, "size": null},
						{"id": "3d5ea62e-2446-4ae8-85cf-847bb687379d", "name": "Notas", "format": "PDF", "datastore_active": false}
					]
				}]
			}
		}`))
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.SearchDatasets(context.Background(), SearchDatasetsOptions{
		Query:  "banda ancha",
		Group:  "grupo_telco",
		Limit:  5,
		Offset: 2,
	})
	if err != nil {
		t.Fatalf("SearchDatasets failed: %v", err)
	}
	if !strings.HasPrefix(gotUA, "cnmcdata-cli/") {
		t.Fatalf("expected descriptive User-Agent, got %q", gotUA)
	}
	if gotQ != "banda ancha" || gotFQ != "groups:grupo_telco" || gotRows != "5" || gotStart != "2" {
		t.Fatalf("unexpected query params: q=%q fq=%q rows=%q start=%q", gotQ, gotFQ, gotRows, gotStart)
	}
	if res.Total == nil || *res.Total != 12 {
		t.Fatalf("expected Total=12, got %v", res.Total)
	}
	if res.Count != 1 || len(res.Datasets) != 1 {
		t.Fatalf("expected 1 dataset, got %d", res.Count)
	}
	ds := res.Datasets[0]
	if ds.Name != "ds_24495_1" || ds.CoveragePeriod != "Ene 2007 - Sep 2026" || ds.UpdateFrequency != "Mensual" {
		t.Fatalf("unexpected dataset normalization: %+v", ds)
	}
	if len(ds.DatastoreResourceIDs) != 1 || ds.DatastoreResourceIDs[0] != "e6ba208c-47c5-4de0-89b5-790eec910f53" {
		t.Fatalf("unexpected datastore resource IDs: %+v", ds.DatastoreResourceIDs)
	}
	if ds.Resources[0].Size != nil {
		t.Fatalf("expected null size to stay nil, got %v", *ds.Resources[0].Size)
	}
	if len(res.Notes) == 0 || !strings.Contains(res.Notes[0], "metadata_modified") {
		t.Fatalf("expected metadata_modified honesty note, got %+v", res.Notes)
	}
	if res.Source.Transport != TransportLocalLoopbackOverride {
		t.Fatalf("expected local_loopback_override transport tag, got %q", res.Source.Transport)
	}
}

func TestClientGetDatasetAndNotFound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("id") {
		case "ds_24495_1":
			_, _ = w.Write([]byte(`{"success":true,"result":{"id":"uuid-1","name":"ds_24495_1","title":"Telecomunicaciones Mensual","metadata_modified":"2026-11-13T06:42:40"}}`))
		case "missing_404":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"success":false,"error":{"__type":"Not Found Error","message":"No encontrado"}}`))
		case "missing_200":
			_, _ = w.Write([]byte(`{"success":false,"error":{"__type":"Not Found Error","message":"No encontrado"}}`))
		case "wrong_id":
			_, _ = w.Write([]byte(`{"success":true,"result":{"id":"uuid-2","name":"ds_other","title":"Other"}}`))
		case "ckan_err":
			_, _ = w.Write([]byte(`{"success":false,"error":{"__type":"Authorization Error","message":"secret https://internal.example/path"}}`))
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))

	res, err := c.GetDataset(context.Background(), "ds_24495_1")
	if err != nil || res.Dataset.Name != "ds_24495_1" {
		t.Fatalf("GetDataset valid failed: res=%+v err=%v", res, err)
	}

	for _, id := range []string{"missing_404", "missing_200"} {
		_, err := c.GetDataset(context.Background(), id)
		var nf *NotFoundError
		if !errors.As(err, &nf) {
			t.Fatalf("GetDataset(%q) expected *NotFoundError, got %T (%v)", id, err, err)
		}
	}

	if _, err := c.GetDataset(context.Background(), "wrong_id"); err == nil {
		t.Fatal("expected error on mismatched dataset id/name")
	}

	_, err = c.GetDataset(context.Background(), "ckan_err")
	var up *UpstreamError
	if !errors.As(err, &up) {
		t.Fatalf("expected *UpstreamError, got %T (%v)", err, err)
	}
	if strings.Contains(up.Error(), "internal.example") || strings.Contains(up.Error(), "secret") {
		t.Fatalf("upstream error leaked raw message: %q", up.Error())
	}
}

func TestClientQueryResourceHonestyAndReconciliation(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		status    int
		limit     int
		wantErr   bool
		wantTotal *int
	}{
		{
			name:   "valid with total omitted stays nil",
			status: 200,
			limit:  2,
			body:   `{"success":true,"result":{"resource_id":"res-1","fields":[{"id":"mes","type":"text","info":{"label":"Mes"}}],"records":[{"mes":"2026-09","lineas":553595.0}]}}`,
		},
		{
			name:      "valid with exact total",
			status:    200,
			limit:     2,
			body:      `{"success":true,"result":{"resource_id":"res-1","total":10,"total_was_estimated":false,"fields":[{"id":"mes","type":"text"}],"records":[{"mes":"2026-09"}]}}`,
			wantTotal: func() *int { v := 10; return &v }(),
		},
		{
			name:    "records exceeding limit rejected",
			status:  200,
			limit:   1,
			body:    `{"success":true,"result":{"resource_id":"res-1","total":2,"records":[{"a":1},{"a":2}]}}`,
			wantErr: true,
		},
		{
			name:    "total smaller than records rejected",
			status:  200,
			limit:   5,
			body:    `{"success":true,"result":{"resource_id":"res-1","total":1,"records":[{"a":1},{"a":2}]}}`,
			wantErr: true,
		},
		{
			name:    "mismatched resource_id rejected",
			status:  200,
			limit:   5,
			body:    `{"success":true,"result":{"resource_id":"other-res","total":1,"records":[{"a":1}]}}`,
			wantErr: true,
		},
		{
			name:    "HTTP 409 CKAN validation error redacted",
			status:  409,
			limit:   5,
			body:    `{"success":false,"error":{"sort":["invalid value"],"__type":"Validation Error"}}`,
			wantErr: true,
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
			res, err := c.QueryResource(context.Background(), QueryResourceOptions{
				ResourceID: "res-1",
				Limit:      tt.limit,
			})
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %+v", res)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tt.wantTotal == nil {
				if res.Total != nil {
					t.Fatalf("expected nil Total (no fabricated 0), got %d", *res.Total)
				}
			} else if res.Total == nil || *res.Total != *tt.wantTotal {
				t.Fatalf("expected Total=%d, got %v", *tt.wantTotal, res.Total)
			}
		})
	}
}

func TestClientRetryPolicyAndRedirects(t *testing.T) {
	t.Run("zero retries on 403 429 500 502 504", func(t *testing.T) {
		for _, status := range []int{403, 429, 500, 502, 504} {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.WriteHeader(status)
			}))
			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.ListGroups(context.Background(), "")
			srv.Close()
			if err == nil {
				t.Fatalf("status %d: expected error", status)
			}
			if hits.Load() != 1 {
				t.Fatalf("status %d: expected exactly 1 attempt (zero retries), got %d", status, hits.Load())
			}
			var up *UpstreamError
			if !errors.As(err, &up) || up.StatusCode != status {
				t.Fatalf("status %d: expected UpstreamError with status, got %v", status, err)
			}
			if (status == 403 || status == 429) && !up.Blocked {
				t.Fatalf("status %d: expected Blocked=true", status)
			}
		}
	})

	t.Run("503 retry policy with Retry-After", func(t *testing.T) {
		// Retryable: absent Retry-After -> succeeds on 2nd attempt
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"result":[{"name":"grupo_telco","title":"Telecomunicaciones","package_count":12}]}`))
		}))
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.ListGroups(context.Background(), "")
		srv.Close()
		if err != nil || hits.Load() != 2 || res.Count != 1 {
			t.Fatalf("expected 503 retry success: hits=%d res=%+v err=%v", hits.Load(), res, err)
		}

		// Fail-closed: blank, multiple/conflicting, or >5s Retry-After -> ZERO retries
		badHeaders := [][]string{
			{""},
			{"   "},
			{"1", "2"},
			{"6"},
			{"not-a-date"},
		}
		for _, hdrs := range badHeaders {
			var bhits atomic.Int32
			srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				bhits.Add(1)
				for _, h := range hdrs {
					w.Header().Add("Retry-After", h)
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			c2 := NewClient(WithBaseURL(srv2.URL), WithRetryDelay(0))
			_, err := c2.ListGroups(context.Background(), "")
			srv2.Close()
			if err == nil || bhits.Load() != 1 {
				t.Fatalf("Retry-After %q: expected 0 retries (1 hit), got hits=%d err=%v", hdrs, bhits.Load(), err)
			}
		}
	})

	t.Run("redirect guard blocks cross-origin path and query changes", func(t *testing.T) {
		cases := []struct {
			name   string
			target string
		}{
			{name: "cross-origin", target: "https://evil.example/group_list?all_fields=true"},
			{name: "path altered", target: "/package_list?all_fields=true"},
			{name: "query altered", target: "/group_list?all_fields=false"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, tc.target, http.StatusFound)
				}))
				defer srv.Close()

				c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
				_, err := c.ListGroups(context.Background(), "")
				if err == nil {
					t.Fatalf("expected redirect %q to be blocked", tc.target)
				}
				if strings.Contains(err.Error(), "evil.example") || strings.Contains(err.Error(), srv.URL) {
					t.Fatalf("redirect error leaked URL: %q", err.Error())
				}
			})
		}
	})
}

func TestStreamingJSONValidationHardening(t *testing.T) {
	badPayloads := []struct {
		name string
		body string
	}{
		{name: "duplicate key", body: `{"success":true,"success":false,"result":[]}`},
		{name: "case variant key", body: `{"Success":true,"result":[]}`},
		{name: "unpaired surrogate", body: `{"success":true,"result":[{"name":"g","title":"\uD800"}]}`},
		{name: "invalid UTF-8", body: "{\"success\":true,\"result\":[{\"name\":\"\xff\"}]}"},
		{name: "excessive nesting depth", body: strings.Repeat(`{"a":`, 40) + `1` + strings.Repeat(`}`, 40)},
		{name: "missing success", body: `{"result":[]}`},
	}

	for _, tt := range badPayloads {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tt.body))
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			if _, err := c.ListGroups(context.Background(), ""); err == nil {
				t.Fatalf("expected error for %s", tt.name)
			}
		})
	}
}

func TestListGroupsAndPackageList(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/group_list":
			_, _ = w.Write([]byte(`{"success":true,"result":[
				{"id":"g1","name":"grupo_energia_electrica","title":"Energía eléctrica","package_count":102},
				{"id":"g2","name":"grupo_telco","title":"Telecomunicaciones","package_count":null}
			]}`))
		case "/package_list":
			_, _ = w.Write([]byte(`{"success":true,"result":["ds_24495_1","ds_24537_1"]}`))
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	gRes, err := c.ListGroups(context.Background(), "energia")
	if err != nil {
		t.Fatalf("ListGroups failed: %v", err)
	}
	if gRes.UpstreamTotal != 2 || gRes.Count != 1 || gRes.Groups[0].Name != "grupo_energia_electrica" {
		t.Fatalf("unexpected filtered groups: %+v", gRes)
	}
	allG, err := c.ListGroups(context.Background(), "")
	if err != nil || allG.Count != 2 || allG.Groups[1].PackageCount != nil {
		t.Fatalf("expected null package_count to remain nil: %+v err=%v", allG, err)
	}

	pRes, err := c.ListPackageIDs(context.Background())
	if err != nil || pRes.Count != 2 {
		t.Fatalf("ListPackageIDs failed: %+v err=%v", pRes, err)
	}
}

func TestLoopbackBypassesHTTPProxy(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxySrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true,"result":["ds_1"]}`))
	}))
	defer apiSrv.Close()

	t.Setenv("HTTP_PROXY", proxySrv.URL)
	t.Setenv("HTTPS_PROXY", proxySrv.URL)
	t.Setenv("NO_PROXY", "")

	// Force mixed-case LOCALHOST URL to verify canonicalization + Proxy=nil + loopback dialer.
	mixedURL := strings.Replace(apiSrv.URL, "127.0.0.1", "LOCALHOST", 1)
	c := NewClient(WithBaseURL(mixedURL), WithRetryDelay(0))
	res, err := c.ListPackageIDs(context.Background())
	if err != nil {
		t.Fatalf("expected loopback call to bypass proxy, got err=%v", err)
	}
	if proxyHits.Load() != 0 {
		t.Fatalf("loopback override leaked %d request(s) to HTTP_PROXY", proxyHits.Load())
	}
	if res.Count != 1 {
		t.Fatalf("unexpected count: %d", res.Count)
	}
}

func TestLiveCNMCData(t *testing.T) {
	if os.Getenv("CNMCDATA_LIVE") != "1" {
		t.Skip("set CNMCDATA_LIVE=1 to run live integration tests against catalogodatos.cnmc.es")
	}

	c := NewClient()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	groups, err := c.ListGroups(ctx, "")
	if err != nil {
		t.Fatalf("live ListGroups failed: %v", err)
	}
	if groups.Count == 0 {
		t.Fatal("live ListGroups returned 0 groups")
	}
	t.Logf("live groups: %d", groups.Count)

	search, err := c.SearchDatasets(ctx, SearchDatasetsOptions{Query: "banda ancha", Limit: 3})
	if err != nil {
		t.Fatalf("live SearchDatasets failed: %v", err)
	}
	if search.Count == 0 || search.Total == nil || *search.Total == 0 {
		t.Fatalf("live SearchDatasets returned unexpected empty result: %+v", search)
	}
	t.Logf("live search 'banda ancha': total=%d returned=%d", *search.Total, search.Count)

	ds, err := c.GetDataset(ctx, "ds_24495_1")
	if err != nil {
		t.Fatalf("live GetDataset(ds_24495_1) failed: %v", err)
	}
	if len(ds.Dataset.DatastoreResourceIDs) == 0 {
		t.Fatalf("live ds_24495_1 missing datastore_resource_ids: %+v", ds.Dataset)
	}
	resID := ds.Dataset.DatastoreResourceIDs[0]
	t.Logf("live ds_24495_1: title=%q period=%q datastore_id=%s", ds.Dataset.Title, ds.Dataset.CoveragePeriod, resID)

	qRes, err := c.QueryResource(ctx, QueryResourceOptions{
		ResourceID: resID,
		FiltersRaw: `{"concepto":"Líneas"}`,
		Sort:       "mes desc",
		Limit:      10,
		Offset:     0,
	})
	if err != nil {
		t.Fatalf("live QueryResource(%s) failed: %v", resID, err)
	}
	if qRes.Count == 0 || len(qRes.Fields) == 0 {
		t.Fatalf("live QueryResource returned empty records/fields: %+v", qRes)
	}
	if qRes.EffectiveSort != "mes desc,_id desc" {
		t.Fatalf("live QueryResource effective_sort = %q, want %q", qRes.EffectiveSort, "mes desc,_id desc")
	}
	// Verify H01 live: 3 adjacent pages (offsets 0, 10, 20) over tied mes values return 30/30 distinct _id rows.
	seenIDs := map[string]bool{}
	for _, r := range qRes.Records {
		seenIDs[jsonNumberKey(r["_id"])] = true
	}
	for _, off := range []int{10, 20} {
		page, perr := c.QueryResource(ctx, QueryResourceOptions{
			ResourceID: resID,
			FiltersRaw: `{"concepto":"Líneas"}`,
			Sort:       "mes desc",
			Limit:      10,
			Offset:     off,
		})
		if perr != nil {
			t.Fatalf("live QueryResource offset=%d failed: %v", off, perr)
		}
		for _, r := range page.Records {
			seenIDs[jsonNumberKey(r["_id"])] = true
		}
	}
	if len(seenIDs) != 30 {
		t.Fatalf("expected 30 distinct _id rows across 3 live pages (offsets 0/10/20), got %d", len(seenIDs))
	}
	totalStr := "nil"
	if qRes.Total != nil {
		b, _ := json.Marshal(*qRes.Total)
		totalStr = string(b)
	}
	raw, _ := json.Marshal(qRes.Records[0])
	t.Logf("live datastore_search: total=%s distinct_30_rows=%d first_record=%s", totalStr, len(seenIDs), string(raw))
}

func jsonNumberKey(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
