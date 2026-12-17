package ckan

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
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
		if len(via) > 0 && via[0].URL != nil {
			initURL := via[0].URL
			if cleanRedirectPath(req.URL.Path) != cleanRedirectPath(initURL.Path) {
				return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect altered approved API route (blocked)"}}
			}
			if req.URL.Query().Encode() != initURL.Query().Encode() {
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

func cleanRedirectPath(p string) string {
	if p == "" {
		return "/"
	}
	cleaned := path.Clean(p)
	if cleaned != "/" {
		cleaned = strings.TrimRight(cleaned, "/")
	}
	return cleaned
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
	total, datasets, warnings, err := decodePackageSearch(ctx, body, norm.Limit)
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
	ds, err := decodePackageShow(ctx, body, id)
	if err != nil {
		return nil, err
	}
	return &DatasetResult{
		Dataset: ds,
		Notes:   []string{MetadataModifiedNote},
		Source:  makeSource("CNMCData Dataset Metadata", "/api/3/action"+actionPackageShow, isLoopbackBaseURL(c.baseURL)),
	}, nil
}

// QueryResource queries tabular rows from a datastore-enabled CNMCData resource via CKAN datastore_search.
func (c *Client) QueryResource(ctx context.Context, opts QueryResourceOptions) (*QueryResourceResult, error) {
	norm, err := ValidateQueryResourceOptions(opts)
	if err != nil {
		return nil, err
	}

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
	if norm.Sort != "" {
		q.Set("sort", norm.Sort)
	}

	body, err := c.getJSON(ctx, actionDatastoreSearch, q, "datastore_search")
	if err != nil {
		return nil, err
	}
	total, totalEst, fields, records, warnings, err := decodeDatastoreSearch(ctx, body, norm.ResourceID, norm.Limit)
	if err != nil {
		return nil, err
	}
	return &QueryResourceResult{
		ResourceID:        norm.ResourceID,
		Query:             norm.Query,
		Filters:           norm.Filters,
		Sort:              norm.Sort,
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
	groups, warnings, err := decodeGroupList(ctx, body)
	if err != nil {
		return nil, err
	}
	upstreamTotal := len(groups)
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
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData response for %s was not valid JSON", actionName)}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if HasUnpairedSurrogateEscape(trimmed) {
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData response for %s contained unpaired UTF-16 surrogate escape", actionName)}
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

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		body, retryWait, err := c.doSingleGET(ctx, endpoint, actionName)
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
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return nil, -1, &nonRetryableError{err: inspectCKANErrorBody(actionName, resp.StatusCode, errBody)}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("CNMCData returned unexpected HTTP %d on %s", resp.StatusCode, actionName),
		}}
	}

	limited := io.LimitReader(resp.Body, maxResponseBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("interrupted response reading %s", actionName)}
	}
	if len(body) > maxResponseBytes {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("CNMCData response for %s exceeded %d-byte safety limit", actionName, maxResponseBytes)}}
	}
	if !utf8.Valid(body) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("CNMCData response for %s contained invalid UTF-8", actionName)}}
	}
	return body, 0, nil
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
		certVerErr  *tls.CertificateVerificationError
	)
	return errors.As(err, &unknownAuth) ||
		errors.As(err, &certInvalid) ||
		errors.As(err, &hostErr) ||
		errors.As(err, &sysRootsErr) ||
		errors.As(err, &constrErr) ||
		errors.As(err, &recHdrErr) ||
		errors.As(err, &certVerErr)
}

// parseRetryAfterHeaders inspects all Retry-After header values per RFC 9110 §10.2.3.
// Absent header (len == 0) is retryable with default delay; present-but-blank, multiple/conflicting,
// invalid, or oversized (>5s) values fail closed with zero retries.
func parseRetryAfterHeaders(values []string, now time.Time) (string, time.Duration, bool) {
	if len(values) == 0 {
		return "", 0, true
	}
	if len(values) > 1 {
		return "", -1, false
	}
	val := strings.TrimSpace(values[0])
	if val == "" {
		return "", -1, false
	}
	if len(val) > maxRetryAfterHintLen || HasInvalidInputText(val) {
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
