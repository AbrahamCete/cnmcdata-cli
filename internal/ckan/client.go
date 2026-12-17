package ckan

import (
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	actionPackageSearch   = "/package_search"
	actionPackageShow     = "/package_show"
	actionPackageList     = "/package_list"
	actionDatastoreSearch = "/datastore_search"
	actionGroupList       = "/group_list"

	defaultHTTPTimeout   = 25 * time.Second
	defaultRetryDelay    = 400 * time.Millisecond
	maxRetryAfterSecs    = 5
	maxRetryAfterDelay   = time.Duration(maxRetryAfterSecs) * time.Second
	maxRetryAfterHintLen = 64
	maxRedirects         = 4
	maxResponseBytes     = 16 << 20 // 16 MiB decompressed cap
	maxErrorBodyBytes    = 64 << 10 // 64 KiB cap for inspecting non-200 CKAN error envelopes
	// CNMCData returns HTTP 403 to default Go-http-client/1.1; its FAQ asks for a descriptive User-Agent.
	userAgent = "cnmcdata-cli/0.1 (+https://github.com/AbrahamCete/cnmcdata-cli)"
)

type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithBaseURL overrides the upstream API base URL (loopback-only when coming from CNMCDATA_BASE_URL).
func WithBaseURL(raw string) ClientOption {
	return func(c *Client) {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		if canon, err := ValidateLoopbackBaseURL(trimmed); err == nil {
			c.baseURL = canon
			return
		}
		c.baseURL = trimmed
	}
}

// WithHTTPClient injects a custom *http.Client (tests/custom transport).
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// WithRetryDelay overrides the transient retry backoff (0 disables sleep in tests).
func WithRetryDelay(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.retryDelay = d
		}
	}
}

// WithNowFunc overrides the current clock for deterministic Retry-After tests.
func WithNowFunc(fn func() time.Time) ClientOption {
	return func(c *Client) {
		if fn != nil {
			c.nowFunc = fn
		}
	}
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// ValidateLoopbackBaseURL strictly validates CNMCDATA_BASE_URL for local testing only.
// Rejects empty/whitespace values, non-loopback hosts, Unicode lookalikes, unbracketed IPv6,
// userinfo, queries, ForceQuery, fragments, empty ports, and invalid UTF-8/controls.
// Canonicalizes scheme and loopback host to lowercase ASCII so proxy/origin checks are uniform.
func ValidateLoopbackBaseURL(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must be valid UTF-8 without control characters"}
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must not be empty"}
	}
	if strings.Contains(trimmed, "#") {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must not contain a fragment"}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL is not a valid URL"}
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must use http or https"}
	}
	if u.User != nil {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must not include credentials"}
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must not include query parameters"}
	}
	if u.Fragment != "" {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must not include a fragment"}
	}
	if u.Host == "" {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must include a loopback host"}
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL must not contain an empty port"}
	}
	if strings.Count(u.Host, ":") > 1 && !strings.HasPrefix(u.Host, "[") {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL IPv6 addresses must be enclosed in brackets"}
	}
	host := u.Hostname()
	port := u.Port()
	if port != "" {
		p, err := strconv.Atoi(port)
		if err != nil || p < 1 || p > 65535 {
			return "", &ValidationError{Message: "CNMCDATA_BASE_URL has an invalid port"}
		}
	}
	if !isLoopbackHost(host) {
		return "", &ValidationError{Message: "CNMCDATA_BASE_URL is restricted to loopback hosts (localhost, 127.0.0.1, ::1)"}
	}

	canonHost := canonicalLoopbackHost(host)
	u.Scheme = scheme
	if port != "" {
		u.Host = net.JoinHostPort(canonHost, port)
	} else if strings.Contains(canonHost, ":") {
		u.Host = "[" + canonHost + "]"
	} else {
		u.Host = canonHost
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func canonicalLoopbackHost(host string) string {
	if equalFoldASCII(host, "localhost") {
		return "localhost"
	}
	if ip := net.ParseIP(host); ip != nil {
		return strings.ToLower(ip.String())
	}
	return strings.ToLower(host)
}

func isLoopbackHost(host string) bool {
	if equalFoldASCII(host, "localhost") {
		return true
	}
	if strings.Contains(host, "%") {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func isLoopbackBaseURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return false
	}
	return isLoopbackHost(u.Hostname())
}

// Client is a hardened read-only HTTP GET client for Spain's CNMCData CKAN Action API.
type Client struct {
	baseURL    string
	httpClient *http.Client
	retryDelay time.Duration
	nowFunc    func() time.Time
}

// NewClient constructs a hardened read-only CNMCData CKAN client.
func NewClient(opts ...ClientOption) *Client {
	c := &Client{
		baseURL:    DefaultBaseURL,
		retryDelay: defaultRetryDelay,
		nowFunc:    time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.httpClient == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		// Disable HTTP keep-alive reuse by default to eliminate implicit Go idle-connection
		// replays (wire retry budget) and out-of-band unsolicited keep-alive log diagnostics.
		tr.DisableKeepAlives = true
		if isLoopbackBaseURL(c.baseURL) {
			// Local loopback test overrides must never route through HTTP_PROXY/HTTPS_PROXY
			// and must only ever dial verified loopback addresses across all hops.
			tr.Proxy = nil
			tr.DialContext = makeLoopbackDialContext(tr.DialContext)
		}
		c.httpClient = &http.Client{
			Transport:     tr,
			CheckRedirect: makeRedirectChecker(c.baseURL),
		}
	} else {
		cloned := *c.httpClient
		cloned.CheckRedirect = makeRedirectChecker(c.baseURL)
		c.httpClient = &cloned
	}
	return c
}

func makeLoopbackDialContext(baseDial func(ctx context.Context, network, addr string) (net.Conn, error)) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if baseDial == nil {
		d := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
		baseDial = d.DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil || !isLoopbackHost(host) {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback transport refused non-loopback dial target"}}
		}
		if ip := net.ParseIP(host); ip != nil {
			if !ip.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback transport refused non-loopback IP"}}
			}
			return baseDial(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, "localhost")
		if err != nil {
			return nil, err
		}
		var lastErr error
		dialed := false
		for _, ipAddr := range ips {
			if !ipAddr.IP.IsLoopback() {
				continue
			}
			dialed = true
			conn, derr := baseDial(ctx, network, net.JoinHostPort(ipAddr.IP.String(), port))
			if derr == nil {
				return conn, nil
			}
			lastErr = derr
		}
		if !dialed {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "localhost did not resolve to a loopback IP"}}
		}
		return nil, lastErr
	}
}

func canonicalPort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if equalFoldASCII(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

// makeRedirectChecker enforces strict 3-tuple RFC 6454 origin parity (scheme, host, port),
// rejects credentials, and verifies that redirects preserve the approved CKAN route path and
// normalized query parameters so safety limits/filters cannot be stripped or redirected.
func makeRedirectChecker(baseRaw string) func(req *http.Request, via []*http.Request) error {
	baseU, _ := url.Parse(baseRaw)
	loopbackBase := baseU != nil && isLoopbackHost(baseU.Hostname())
	return func(req *http.Request, via []*http.Request) error {
		if len(via) > maxRedirects {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream exceeded redirect limit"}}
		}
		orig := baseU
		if orig == nil && len(via) > 0 {
			orig = via[0].URL
		}
		if orig == nil || req.URL == nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect target could not be verified"}}
		}
		if !equalFoldASCII(orig.Scheme, req.URL.Scheme) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-scheme redirect (blocked)"}}
		}
		if !equalFoldASCII(orig.Hostname(), req.URL.Hostname()) || canonicalPort(orig) != canonicalPort(req.URL) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-origin redirect (blocked)"}}
		}
		if req.URL.User != nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained credentials (blocked)"}}
		}
		if req.URL.Fragment != "" {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained fragment (blocked)"}}
		}
		if len(via) > 0 && via[0].URL != nil {
			initURL := via[0].URL
			if req.Response != nil {
				if !isRawLocationSafe(req.Response.Header.Get("Location")) {
					return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained ambiguous path or query syntax (blocked)"}}
				}
			}
			if !sameApprovedRedirectPath(initURL, req.URL) {
				return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect altered approved API route (blocked)"}}
			}
			if !sameApprovedRedirectQuery(initURL, req.URL) {
				return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect altered approved query parameters (blocked)"}}
			}
		}
		req.URL.Scheme = strings.ToLower(req.URL.Scheme)
		if loopbackBase {
			canonHost := canonicalLoopbackHost(req.URL.Hostname())
			if p := req.URL.Port(); p != "" {
				req.URL.Host = net.JoinHostPort(canonHost, p)
			} else if strings.Contains(canonHost, ":") {
				req.URL.Host = "[" + canonHost + "]"
			} else {
				req.URL.Host = canonHost
			}
		}
		return nil
	}
}

// isRawLocationSafe inspects the raw Location header BEFORE Go's url.ResolveReference
// collapses dot-segments or duplicate slashes.
func isRawLocationSafe(rawLoc string) bool {
	if rawLoc == "" {
		return false
	}
	if strings.Contains(rawLoc, "#") {
		return false
	}
	// Strip query portion first so we inspect raw path and raw query separately.
	pathPart := rawLoc
	queryPart := ""
	if qIdx := strings.IndexByte(rawLoc, '?'); qIdx >= 0 {
		pathPart = rawLoc[:qIdx]
		queryPart = rawLoc[qIdx+1:]
	}
	// If absolute URL (scheme://host/path) or scheme-relative (//host/path), strip authority.
	if strings.HasPrefix(pathPart, "//") {
		rest := pathPart[2:]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			pathPart = rest[slash:]
		} else {
			pathPart = "/"
		}
	} else if schemeEnd := strings.Index(pathPart, "://"); schemeEnd > 0 {
		rest := pathPart[schemeEnd+3:]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			pathPart = rest[slash:]
		} else {
			pathPart = "/"
		}
	}
	lowerPath := strings.ToLower(pathPart)
	if strings.Contains(lowerPath, "//") ||
		strings.Contains(lowerPath, "\\") ||
		strings.Contains(lowerPath, "%2f") ||
		strings.Contains(lowerPath, "%5c") ||
		strings.Contains(lowerPath, "%2e") {
		return false
	}
	normPath := pathPart
	if len(normPath) > 1 && strings.HasSuffix(normPath, "/") {
		normPath = normPath[:len(normPath)-1]
	}
	for _, seg := range strings.Split(strings.TrimPrefix(normPath, "/"), "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	if queryPart != "" {
		if strings.Contains(queryPart, ";") {
			return false
		}
		if _, err := url.ParseQuery(queryPart); err != nil {
			return false
		}
	}
	return true
}

func sameApprovedRedirectPath(initURL, targetURL *url.URL) bool {
	rawPath := targetURL.RawPath
	if rawPath == "" {
		rawPath = targetURL.Path
	}
	if rawPath == "" {
		rawPath = "/"
	}
	// Reject ambiguous separators, backslashes, duplicate slashes, and encoded dot/slash/backslash sequences.
	lowerRaw := strings.ToLower(rawPath)
	if strings.Contains(lowerRaw, "//") ||
		strings.Contains(lowerRaw, "\\") ||
		strings.Contains(lowerRaw, "%2f") ||
		strings.Contains(lowerRaw, "%5c") ||
		strings.Contains(lowerRaw, "%2e") {
		return false
	}
	// Allow at most a single optional trailing slash normalization on non-root paths.
	normTarget := rawPath
	if len(normTarget) > 1 && strings.HasSuffix(normTarget, "/") {
		normTarget = normTarget[:len(normTarget)-1]
	}
	// Reject dot segments or empty interior segments.
	if normTarget != "/" {
		trimmed := strings.TrimPrefix(normTarget, "/")
		for _, seg := range strings.Split(trimmed, "/") {
			if seg == "" || seg == "." || seg == ".." {
				return false
			}
		}
	}
	initEsc := initURL.EscapedPath()
	if initEsc == "" {
		initEsc = "/"
	}
	if len(initEsc) > 1 && strings.HasSuffix(initEsc, "/") {
		initEsc = initEsc[:len(initEsc)-1]
	}
	return normTarget == initEsc
}

func sameApprovedRedirectQuery(initURL, targetURL *url.URL) bool {
	if targetURL.RawQuery == "" {
		return initURL.RawQuery == "" && !targetURL.ForceQuery && !initURL.ForceQuery
	}
	if strings.Contains(targetURL.RawQuery, ";") {
		return false
	}
	for _, part := range strings.Split(targetURL.RawQuery, "&") {
		if part == "" {
			return false
		}
	}
	reqQ, err := url.ParseQuery(targetURL.RawQuery)
	if err != nil {
		return false
	}
	initQ, err := url.ParseQuery(initURL.RawQuery)
	if err != nil {
		return false
	}
	if len(reqQ) != len(initQ) {
		return false
	}
	for k, iv := range initQ {
		rv, ok := reqQ[k]
		if !ok || len(rv) != len(iv) {
			return false
		}
		ivCopy := append([]string(nil), iv...)
		rvCopy := append([]string(nil), rv...)
		sort.Strings(ivCopy)
		sort.Strings(rvCopy)
		for i := range ivCopy {
			if ivCopy[i] != rvCopy[i] {
				return false
			}
		}
	}
	return true
}

// SearchDatasets searches CNMCData datasets via CKAN package_search.
func (c *Client) SearchDatasets(ctx context.Context, opts SearchDatasetsOptions) (*SearchDatasetsResult, error) {
	norm, err := ValidateSearchDatasetsOptions(opts)
	if err != nil {
		return nil, err
	}

	q := url.Values{}
	if norm.Query != "" {
		q.Set("q", norm.Query)
	}
	if norm.Group != "" {
		q.Set("fq", "groups:"+norm.Group)
	}
	q.Set("rows", strconv.Itoa(norm.Limit))
	q.Set("start", strconv.Itoa(norm.Offset))

	body, err := c.getJSON(ctx, actionPackageSearch, q, "package_search")
	if err != nil {
		return nil, err
	}
	total, datasets, warnings, err := decodePackageSearch(ctx, body, norm.Limit, norm.Offset, norm.Group)
	if err != nil {
		return nil, err
	}
	var notes []string
	if len(datasets) > 0 {
		notes = append(notes, MetadataModifiedNote)
	}

	return &SearchDatasetsResult{
		Query:    norm.Query,
		Group:    norm.Group,
		Total:    total,
		Offset:   norm.Offset,
		Limit:    norm.Limit,
		Count:    len(datasets),
		Datasets: datasets,
		Warnings: warnings,
		Notes:    notes,
		Source:   makeSource("CNMCData Catalog Search", "/api/3/action"+actionPackageSearch, isLoopbackBaseURL(c.baseURL)),
	}, nil
}

// GetDataset fetches full metadata and resources for a CNMCData dataset via CKAN package_show.
func (c *Client) GetDataset(ctx context.Context, datasetID string) (*DatasetResult, error) {
	id, err := ValidateDatasetID(datasetID)
	if err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("id", id)

	body, err := c.getJSON(ctx, actionPackageShow, q, "package_show")
	if err != nil {
		return nil, err
	}
	ds, warnings, err := decodePackageShow(ctx, body, id)
	if err != nil {
		return nil, err
	}
	return &DatasetResult{
		Dataset:  ds,
		Warnings: warnings,
		Notes:    []string{MetadataModifiedNote},
		Source:   makeSource("CNMCData Dataset Metadata", "/api/3/action"+actionPackageShow, isLoopbackBaseURL(c.baseURL)),
	}, nil
}

// QueryResource queries tabular rows from a datastore-enabled CNMCData resource via CKAN datastore_search.
func (c *Client) QueryResource(ctx context.Context, opts QueryResourceOptions) (*QueryResourceResult, error) {
	norm, err := ValidateQueryResourceOptions(opts)
	if err != nil {
		return nil, err
	}

	effSort := effectiveWireSort(norm.Sort)
	q := url.Values{}
	q.Set("resource_id", norm.ResourceID)
	q.Set("limit", strconv.Itoa(norm.Limit))
	if norm.Offset > 0 {
		q.Set("offset", strconv.Itoa(norm.Offset))
	}
	if norm.Query != "" {
		q.Set("q", norm.Query)
	}
	if norm.FiltersRaw != "" {
		q.Set("filters", norm.FiltersRaw)
	}
	if effSort != "" {
		q.Set("sort", effSort)
	}

	body, err := c.getJSON(ctx, actionDatastoreSearch, q, "datastore_search")
	if err != nil {
		return nil, err
	}
	total, totalEst, fields, records, verifiedEchoes, warnings, err := decodeDatastoreSearch(ctx, body, norm, effSort)
	if err != nil {
		return nil, err
	}
	return &QueryResourceResult{
		ResourceID:        norm.ResourceID,
		Query:             norm.Query,
		Filters:           norm.Filters,
		Sort:              norm.Sort,
		EffectiveSort:     effSort,
		VerifiedEchoes:    verifiedEchoes,
		Total:             total,
		TotalWasEstimated: totalEst,
		Offset:            norm.Offset,
		Limit:             norm.Limit,
		Count:             len(records),
		Fields:            fields,
		Records:           records,
		Warnings:          warnings,
		Source:            makeSource("CNMCData Datastore Query", "/api/3/action"+actionDatastoreSearch, isLoopbackBaseURL(c.baseURL)),
	}, nil
}

// ListGroups retrieves CNMCData thematic sectors/groups via CKAN group_list?all_fields=true.
func (c *Client) ListGroups(ctx context.Context, query string) (*GroupsResult, error) {
	if err := ValidateGroupsQuery(query); err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("all_fields", "true")

	body, err := c.getJSON(ctx, actionGroupList, q, "group_list")
	if err != nil {
		return nil, err
	}
	rawTotal, groups, warnings, err := decodeGroupList(ctx, body)
	if err != nil {
		return nil, err
	}
	upstreamTotal := rawTotal
	trimmedQ := strings.TrimSpace(query)
	if trimmedQ != "" {
		qFold := foldText(trimmedQ)
		filtered := make([]GroupSummary, 0, len(groups))
		for _, g := range groups {
			haystack := foldText(g.Name + " " + g.Title + " " + g.DisplayName + " " + g.Description)
			if strings.Contains(haystack, qFold) {
				filtered = append(filtered, g)
			}
		}
		groups = filtered
	}

	return &GroupsResult{
		Query:         trimmedQ,
		UpstreamTotal: upstreamTotal,
		Count:         len(groups),
		Groups:        groups,
		Warnings:      warnings,
		Source:        makeSource("CNMCData Thematic Groups", "/api/3/action"+actionGroupList, isLoopbackBaseURL(c.baseURL)),
	}, nil
}

// ListPackageIDs retrieves all dataset slugs via CKAN package_list.
func (c *Client) ListPackageIDs(ctx context.Context) (*PackageListResult, error) {
	body, err := c.getJSON(ctx, actionPackageList, nil, "package_list")
	if err != nil {
		return nil, err
	}
	ids, err := decodePackageList(ctx, body)
	if err != nil {
		return nil, err
	}
	return &PackageListResult{
		Count:    len(ids),
		Datasets: ids,
		Source:   makeSource("CNMCData Dataset List", "/api/3/action"+actionPackageList, isLoopbackBaseURL(c.baseURL)),
	}, nil
}

func (c *Client) getJSON(ctx context.Context, actionPath string, query url.Values, actionName string) ([]byte, error) {
	body, err := c.getRaw(ctx, actionPath, query, actionName)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	trimmed := trimJSONWhitespace(body)
	if len(trimmed) == 0 {
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData response for %s was not valid JSON", actionName)}
	}
	return trimmed, nil
}

func (c *Client) getRaw(ctx context.Context, actionPath string, query url.Values, actionName string) ([]byte, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultHTTPTimeout)
		defer cancel()
	}

	endpoint := c.baseURL + actionPath
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}

	// Single wire-attempt budget (<= 2 total wire requests) including any implicit transport replay.
	var wireAttempts atomic.Int32
	tracedCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		WroteRequest: func(httptrace.WroteRequestInfo) {
			wireAttempts.Add(1)
		},
	})

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if attempt > 0 && wireAttempts.Load() >= 2 {
			return nil, lastErr
		}
		body, retryWait, err := c.doSingleGET(tracedCtx, endpoint, actionName)
		if err == nil {
			return body, nil
		}
		lastErr = err

		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, nr.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempt == 0 {
			if wireAttempts.Load() >= 2 {
				return nil, err
			}
			wait := retryWait
			if wait < 0 {
				return nil, err
			}
			if wait == 0 {
				wait = c.retryDelay
			}
			if wait > 0 {
				if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= wait {
					return nil, err
				}
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				}
			}
		}
	}
	return nil, lastErr
}

func (c *Client) doSingleGET(ctx context.Context, endpoint, actionName string) ([]byte, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("failed to build request for %s", actionName)}}
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, -1, nr
		}
		if isMalformedRedirectError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream returned malformed redirect target on %s", actionName)}}
		}
		if isPermanentTLSError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("TLS verification failed fetching %s", actionName)}}
		}
		if !isTransientTransportError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("transport protocol error fetching %s", actionName)}}
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, 0, context.DeadlineExceeded
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("network error fetching %s", actionName)}
	}
	defer resp.Body.Close()

	// Classify 403/429 immediately at headers without reading body or retrying.
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests {
		raHint, _, _ := parseRetryAfterHeaders(resp.Header.Values("Retry-After"), c.nowFunc())
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Blocked:    true,
			RetryAfter: raHint,
			Message:    fmt.Sprintf("CNMCData blocked or rate-limited %s (HTTP %d)", actionName, resp.StatusCode),
		}}
	}

	// Single bounded retry ONLY on HTTP 503 with strict RFC 9110 Retry-After check.
	if resp.StatusCode == http.StatusServiceUnavailable {
		raHint, wait, ok := parseRetryAfterHeaders(resp.Header.Values("Retry-After"), c.nowFunc())
		if !ok {
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				RetryAfter: raHint,
				Message:    fmt.Sprintf("CNMCData service unavailable on %s (HTTP 503)", actionName),
			}}
		}
		return nil, wait, &UpstreamError{
			StatusCode: resp.StatusCode,
			RetryAfter: raHint,
			Message:    fmt.Sprintf("CNMCData service unavailable on %s (HTTP 503)", actionName),
		}
	}

	// Zero retries on 500, 502, 504 (per S2).
	if resp.StatusCode == http.StatusInternalServerError || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("CNMCData upstream server error on %s (HTTP %d)", actionName, resp.StatusCode),
		}}
	}

	// Inspect bounded CKAN error envelope on 404 or 409 (CKAN Not Found / Validation Error).
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusConflict {
		errBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes+1))
		if readErr != nil {
			if ctx.Err() != nil {
				return nil, -1, ctx.Err()
			}
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				Message:    fmt.Sprintf("interrupted error response reading %s (HTTP %d)", actionName, resp.StatusCode),
			}}
		}
		if len(errBody) > maxErrorBodyBytes {
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				Message:    fmt.Sprintf("CNMCData error response for %s exceeded %d-byte safety limit (HTTP %d)", actionName, maxErrorBodyBytes, resp.StatusCode),
			}}
		}
		return nil, -1, &nonRetryableError{err: inspectCKANErrorBody(actionName, resp.StatusCode, errBody)}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("CNMCData returned unexpected HTTP %d on %s", resp.StatusCode, actionName),
		}}
	}

	body, exceeded, err := readBoundedBody(resp.Body, maxResponseBytes, resp.ContentLength)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		if !isTransientTransportError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("corrupt or unreadable response body for %s", actionName)}}
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("interrupted response reading %s", actionName)}
	}
	if exceeded {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("CNMCData response for %s exceeded %d-byte safety limit", actionName, maxResponseBytes)}}
	}
	if !utf8.Valid(body) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("CNMCData response for %s contained invalid UTF-8", actionName)}}
	}
	return body, 0, nil
}

// readBoundedBody reads at most maxBytes from r without over-allocating a 2x doubling buffer
// past maxBytes+1, returning exceeded=true if more than maxBytes were available.
func readBoundedBody(r io.Reader, maxBytes int, contentLen int64) ([]byte, bool, error) {
	initCap := 4096
	if contentLen > int64(initCap) && contentLen <= int64(maxBytes) {
		initCap = int(contentLen)
	}
	buf := make([]byte, 0, initCap)
	var chunk [32 * 1024]byte
	for {
		n, err := r.Read(chunk[:])
		if n > 0 {
			if len(buf)+n > maxBytes {
				return nil, true, nil
			}
			if len(buf)+n > cap(buf) {
				nextCap := cap(buf) * 2
				if nextCap < len(buf)+n {
					nextCap = len(buf) + n
				}
				if nextCap > maxBytes {
					nextCap = maxBytes
				}
				grown := make([]byte, len(buf), nextCap)
				copy(grown, buf)
				buf = grown
			}
			buf = append(buf, chunk[:n]...)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return buf, false, nil
			}
			return nil, false, err
		}
	}
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && (b[start] == ' ' || b[start] == '\t' || b[start] == '\r' || b[start] == '\n') {
		start++
	}
	end := len(b)
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t' || b[end-1] == '\r' || b[end-1] == '\n') {
		end--
	}
	return b[start:end]
}

func isMalformedRedirectError(err error) bool {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		msg := strings.ToLower(urlErr.Err.Error())
		if strings.Contains(msg, "location") || strings.Contains(msg, "invalid url escape") || strings.Contains(msg, "missing protocol scheme") || strings.Contains(msg, "invalid port") {
			return true
		}
	}
	return false
}

func isPermanentTLSError(err error) bool {
	var (
		unknownAuth x509.UnknownAuthorityError
		certInvalid x509.CertificateInvalidError
		hostErr     x509.HostnameError
		sysRootsErr x509.SystemRootsError
		constrErr   x509.ConstraintViolationError
		recHdrErr   tls.RecordHeaderError
		alertErr    tls.AlertError
		certVerErr  *tls.CertificateVerificationError
	)
	if errors.As(err, &unknownAuth) ||
		errors.As(err, &certInvalid) ||
		errors.As(err, &hostErr) ||
		errors.As(err, &sysRootsErr) ||
		errors.As(err, &constrErr) ||
		errors.As(err, &recHdrErr) ||
		errors.As(err, &alertErr) ||
		errors.As(err, &certVerErr) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "http: server gave http response to https client") ||
		strings.Contains(msg, "first record does not look like a tls handshake") ||
		strings.Contains(msg, "remote error: tls:") ||
		strings.Contains(msg, "local error: tls:") ||
		strings.Contains(msg, "tls: ")
}

func isPermanentEncodingError(err error) bool {
	if errors.Is(err, gzip.ErrHeader) ||
		errors.Is(err, gzip.ErrChecksum) ||
		errors.Is(err, zlib.ErrHeader) ||
		errors.Is(err, zlib.ErrChecksum) {
		return true
	}
	var corrupt flate.CorruptInputError
	var internal flate.InternalError
	return errors.As(err, &corrupt) || errors.As(err, &internal)
}

// isTransientTransportError applies a positive transient-failure allowlist:
// excludes permanent TLS, encoding, protocol, and redirect failures, and allows
// retry only for genuine transient socket/EOF/timeout transport errors.
func isTransientTransportError(err error) bool {
	if err == nil {
		return false
	}
	if isPermanentTLSError(err) || isPermanentEncodingError(err) || isMalformedRedirectError(err) {
		return false
	}
	var nr *nonRetryableError
	if errors.As(err, &nr) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return dnsErr.Temporary() || dnsErr.Timeout()
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return false
}

// trimHTTPOWS trims ONLY RFC 9110 optional whitespace (ASCII SP 0x20 and HTAB 0x09).
func trimHTTPOWS(s string) string {
	start := 0
	for start < len(s) && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	end := len(s)
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}

func isPrintableASCIIOnly(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] >= 0x7f {
			return false
		}
	}
	return true
}

// parseRetryAfterHeaders inspects all Retry-After header values per RFC 9110 §10.2.3.
// Absent header (len == 0) is retryable with default delay; present-but-blank, multiple/conflicting,
// non-ASCII/invalid, or oversized (>5s) values fail closed with zero retries.
func parseRetryAfterHeaders(values []string, now time.Time) (string, time.Duration, bool) {
	if len(values) == 0 {
		return "", 0, true
	}
	if len(values) > 1 {
		return "", -1, false
	}
	val := trimHTTPOWS(values[0])
	if val == "" {
		return "", -1, false
	}
	if len(val) > maxRetryAfterHintLen || !isPrintableASCIIOnly(val) || HasInvalidInputText(val) {
		return "", -1, false
	}
	if isAllASCIIDigits(val) {
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil {
			return "", -1, false
		}
		if secs > maxRetryAfterSecs {
			return val, -1, false
		}
		return val, time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(val); err == nil {
		d := t.Sub(now)
		if d < 0 {
			return val, 0, true
		}
		if d > maxRetryAfterDelay {
			return val, -1, false
		}
		return val, d, true
	}
	return "", -1, false
}
