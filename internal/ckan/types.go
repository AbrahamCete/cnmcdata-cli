package ckan

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// DefaultBaseURL is the official CNMCData CKAN Action API v3 base URL.
	DefaultBaseURL = "https://catalogodatos.cnmc.es/api/3/action"

	// SourceProvider identifies Spain's national markets and competition regulator.
	SourceProvider = "CNMC (Comisión Nacional de los Mercados y la Competencia)"
	// SourceLicense is the open-data license declared on CNMCData datasets.
	SourceLicense = "CC BY-SA 4.0"
	// SourceAttributionText is the required CNMCData attribution string.
	SourceAttributionText = "CNMCData — Catálogo de Datos Abiertos de la CNMC (https://catalogodatos.cnmc.es)"
	// SourcePortalURL is the public CNMCData open-data portal URL.
	SourcePortalURL = "https://catalogodatos.cnmc.es"

	// TransportLocalLoopbackOverride marks responses obtained via a loopback test override without exposing its URL.
	TransportLocalLoopbackOverride = "local_loopback_override"

	// MetadataModifiedNote explains honestly that catalog metadata_modified can be newer than loaded data rows.
	MetadataModifiedNote = "Dataset metadata_modified reflects CKAN catalog metadata update time, which can be newer than the latest loaded data row (check coverage_period, update_note, or query a datastore resource directly)."
)

// SourceAttribution provides transparent provenance and CC BY-SA 4.0 attribution metadata.
type SourceAttribution struct {
	Provider    string `json:"provider"`
	Dataset     string `json:"dataset"`
	Endpoint    string `json:"endpoint"`
	License     string `json:"license"`
	Attribution string `json:"attribution"`
	URL         string `json:"url"`
	Transport   string `json:"transport,omitempty"`
}

func makeSource(dataset, endpoint string, isLoopback bool) SourceAttribution {
	transport := ""
	if isLoopback {
		transport = TransportLocalLoopbackOverride
	}
	return SourceAttribution{
		Provider:    SourceProvider,
		Dataset:     dataset,
		Endpoint:    endpoint,
		License:     SourceLicense,
		Attribution: SourceAttributionText,
		URL:         SourcePortalURL,
		Transport:   transport,
	}
}

// SearchDatasetsOptions configures a CKAN package_search query.
type SearchDatasetsOptions struct {
	Query  string // Optional free-text search query
	Group  string // Optional CNMC thematic group slug (e.g. grupo_telco)
	Limit  int    // 1..100 (default 20)
	Offset int    // 0..10000 (default 0)
}

// QueryResourceOptions configures a CKAN datastore_search query.
type QueryResourceOptions struct {
	ResourceID string         // Required CKAN resource UUID or slug
	Query      string         // Optional full-text search across datastore rows
	FiltersRaw string         // Optional JSON object string of exact column filters
	Filters    map[string]any // Canonicalized flat scalar filter map
	Sort       string         // Optional "<column> asc|desc"
	Limit      int            // 1..500 (default 20)
	Offset     int            // 0..100000 (default 0)
}

// GroupSummary represents one thematic sector/group from CKAN group_list?all_fields=true.
type GroupSummary struct {
	ID           string `json:"id,omitempty"`
	Name         string `json:"name"`
	Title        string `json:"title,omitempty"`
	DisplayName  string `json:"display_name,omitempty"`
	Description  string `json:"description,omitempty"`
	PackageCount *int   `json:"package_count,omitempty"`
	State        string `json:"state,omitempty"`
	Created      string `json:"created,omitempty"`
}

// GroupsResult is the normalized response for ListGroups.
type GroupsResult struct {
	Query         string            `json:"query,omitempty"`
	UpstreamTotal int               `json:"upstream_total"`
	Count         int               `json:"count"`
	Groups        []GroupSummary    `json:"groups"`
	Warnings      []string          `json:"warnings,omitempty"`
	Source        SourceAttribution `json:"source"`
}

// ResourceSummary represents one resource belonging to a CKAN dataset.
type ResourceSummary struct {
	ID               string `json:"id"`
	Name             string `json:"name,omitempty"`
	Description      string `json:"description,omitempty"`
	Format           string `json:"format,omitempty"`
	Mimetype         string `json:"mimetype,omitempty"`
	DatastoreActive  *bool  `json:"datastore_active,omitempty"`
	URL              string `json:"url,omitempty"`
	URLType          string `json:"url_type,omitempty"`
	State            string `json:"state,omitempty"`
	Size             *int64 `json:"size,omitempty"`
	Created          string `json:"created,omitempty"`
	LastModified     string `json:"last_modified,omitempty"`
	MetadataModified string `json:"metadata_modified,omitempty"`
}

// DatasetSummary represents normalized metadata for one CNMCData CKAN dataset.
type DatasetSummary struct {
	ID                   string            `json:"id,omitempty"`
	Name                 string            `json:"name"`
	Title                string            `json:"title,omitempty"`
	Notes                string            `json:"notes,omitempty"`
	LicenseID            string            `json:"license_id,omitempty"`
	LicenseTitle         string            `json:"license_title,omitempty"`
	LicenseURL           string            `json:"license_url,omitempty"`
	IsOpen               *bool             `json:"is_open,omitempty"`
	State                string            `json:"state,omitempty"`
	Version              string            `json:"version,omitempty"`
	OrganizationName     string            `json:"organization_name,omitempty"`
	OrganizationTitle    string            `json:"organization_title,omitempty"`
	MetadataCreated      string            `json:"metadata_created,omitempty"`
	MetadataModified     string            `json:"metadata_modified,omitempty"`
	CoveragePeriod       string            `json:"coverage_period,omitempty"`
	UpdateFrequency      string            `json:"update_frequency,omitempty"`
	UpdateNote           string            `json:"update_note,omitempty"`
	CatalogModifiedDate  string            `json:"catalog_modified_date,omitempty"`
	NumResources         *int              `json:"num_resources,omitempty"`
	NumTags              *int              `json:"num_tags,omitempty"`
	Groups               []string          `json:"groups,omitempty"`
	Tags                 []string          `json:"tags,omitempty"`
	DatastoreResourceIDs []string          `json:"datastore_resource_ids,omitempty"`
	Resources            []ResourceSummary `json:"resources,omitempty"`
	ResourcesProvided    bool              `json:"-"`
	UnusableResources    int               `json:"-"`
}

// SearchDatasetsResult is the normalized response for SearchDatasets.
type SearchDatasetsResult struct {
	Query    string            `json:"query,omitempty"`
	Group    string            `json:"group,omitempty"`
	Total    *int              `json:"total,omitempty"`
	Offset   int               `json:"offset"`
	Limit    int               `json:"limit"`
	Count    int               `json:"count"`
	Datasets []DatasetSummary  `json:"datasets"`
	Warnings []string          `json:"warnings,omitempty"`
	Notes    []string          `json:"notes,omitempty"`
	Source   SourceAttribution `json:"source"`
}

// DatasetResult is the normalized response for GetDataset.
type DatasetResult struct {
	Dataset  DatasetSummary    `json:"dataset"`
	Warnings []string          `json:"warnings,omitempty"`
	Notes    []string          `json:"notes,omitempty"`
	Source   SourceAttribution `json:"source"`
}

// DatastoreField describes one column in a CKAN datastore_search response.
type DatastoreField struct {
	ID          string `json:"id"`
	Type        string `json:"type,omitempty"`
	Label       string `json:"label,omitempty"`
	Description string `json:"description,omitempty"`
	Notes       string `json:"notes,omitempty"`
}

// QueryResourceResult is the normalized response for QueryResource.
type QueryResourceResult struct {
	ResourceID        string            `json:"resource_id"`
	Query             string            `json:"query,omitempty"`
	Filters           map[string]any    `json:"filters,omitempty"`
	Sort              string            `json:"sort,omitempty"`
	EffectiveSort     string            `json:"effective_sort,omitempty"`
	VerifiedEchoes    []string          `json:"verified_echoes,omitempty"`
	Total             *int              `json:"total,omitempty"`
	TotalWasEstimated *bool             `json:"total_was_estimated,omitempty"`
	Offset            int               `json:"offset"`
	Limit             int               `json:"limit"`
	Count             int               `json:"count"`
	Fields            []DatastoreField  `json:"fields"`
	Records           []map[string]any  `json:"records"`
	Warnings          []string          `json:"warnings,omitempty"`
	Source            SourceAttribution `json:"source"`
}

// PackageListResult is the normalized response for ListPackageIDs.
type PackageListResult struct {
	Count    int               `json:"count"`
	Datasets []string          `json:"datasets"`
	Source   SourceAttribution `json:"source"`
}

// ValidationError signals invalid caller arguments (CLI exit 2, MCP -32602).
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

// NotFoundError signals that CNMCData returned Not Found Error / HTTP 404 (CLI exit 3, MCP not_found).
type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

// UpstreamError signals network, HTTP, rate-limit, redirect, CKAN error, or malformed payload failures (CLI exit 1).
type UpstreamError struct {
	StatusCode int
	Blocked    bool
	RetryAfter string
	Message    string
}

func (e *UpstreamError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Blocked {
		return fmt.Sprintf("upstream rate-limited or blocked request (HTTP %d)", e.StatusCode)
	}
	return fmt.Sprintf("upstream error (HTTP %d)", e.StatusCode)
}

// ParseExactJSONInt64 validates strict RFC 8259 JSON number grammar and parses an exact
// int64 without float64 precision loss, underflow-to-zero, or overflow wrap.
func ParseExactJSONInt64(trimmed []byte) (int64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return 0, fmt.Errorf("invalid integer token")
	}
	if !isStrictJSONNumber(trimmed) {
		return 0, fmt.Errorf("expected valid JSON number")
	}
	if !bytes.ContainsAny(trimmed, ".eE") {
		v, err := strconv.ParseInt(string(trimmed), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("integer out of range")
		}
		return v, nil
	}
	s := string(trimmed)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		exp, err := strconv.Atoi(s[idx+1:])
		if err != nil || exp > 30 || exp < -30 {
			return 0, fmt.Errorf("integer exponent out of supported range")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0, fmt.Errorf("invalid numeric token")
	}
	if !rat.IsInt() {
		return 0, fmt.Errorf("number is not an integer")
	}
	num := rat.Num()
	if !num.IsInt64() {
		return 0, fmt.Errorf("integer out of int64 range")
	}
	return num.Int64(), nil
}

// ParseBoundedJSONDecimal validates strict RFC 8259 JSON number grammar, enforces bounded
// token length (<= 64 bytes) and decimal exponent ([-30, +30]), rejects nonzero underflow
// to float64 zero, and returns both the exact *big.Rat and the float64 value.
func ParseBoundedJSONDecimal(trimmed []byte) (*big.Rat, float64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return nil, 0, fmt.Errorf("invalid number token")
	}
	if !isStrictJSONNumber(trimmed) {
		return nil, 0, fmt.Errorf("expected valid JSON number")
	}
	s := string(trimmed)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		exp, err := strconv.Atoi(s[idx+1:])
		if err != nil || exp > 30 || exp < -30 {
			return nil, 0, fmt.Errorf("number exponent out of supported range")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, 0, fmt.Errorf("invalid numeric token")
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, 0, fmt.Errorf("number out of finite range")
	}
	if rat.Sign() != 0 && v == 0 {
		return nil, 0, fmt.Errorf("nonzero number underflows finite precision")
	}
	if v == 0 {
		v = 0
	}
	return rat, v, nil
}

// HasUnpairedSurrogateEscape reports whether valid JSON bytes contain any string literal
// with an unpaired UTF-16 surrogate escape (\uD800..\uDFFF without a valid high+low pair).
func HasUnpairedSurrogateEscape(raw []byte) bool {
	inStr := false
	n := len(raw)
	for i := 0; i < n; i++ {
		c := raw[i]
		if !inStr {
			if c == '"' {
				inStr = true
			}
			continue
		}
		if c == '"' {
			inStr = false
			continue
		}
		if c != '\\' {
			continue
		}
		if i+1 >= n {
			return false
		}
		next := raw[i+1]
		if next != 'u' {
			i++
			continue
		}
		if i+6 > n {
			return false
		}
		u1, ok := parseHex4(raw[i+2 : i+6])
		if !ok {
			i++
			continue
		}
		if u1 >= 0xD800 && u1 <= 0xDBFF {
			if i+12 > n || raw[i+6] != '\\' || raw[i+7] != 'u' {
				return true
			}
			u2, ok2 := parseHex4(raw[i+8 : i+12])
			if !ok2 || u2 < 0xDC00 || u2 > 0xDFFF {
				return true
			}
			i += 11
			continue
		}
		if u1 >= 0xDC00 && u1 <= 0xDFFF {
			return true
		}
		i += 5
	}
	return false
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v uint16
	for i := 0; i < 4; i++ {
		c := b[i]
		var d uint16
		switch {
		case c >= '0' && c <= '9':
			d = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint16(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	return v, true
}

// EscapeJSONDisplayControls escapes DEL, C1 controls (including U+009B CSI), Unicode BiDi
// controls (U+061C, U+200E, U+200F, U+202A..U+202E, U+2066..U+2069), and line/paragraph
// separators (U+2028, U+2029) as RFC 8259 \uXXXX escapes while preserving parsed JSON values.
func EscapeJSONDisplayControls(raw []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(raw))
	for i := 0; i < len(raw); {
		r, size := utf8.DecodeRune(raw[i:])
		if shouldEscapeDisplayRune(r) {
			fmt.Fprintf(&out, "\\u%04x", r)
		} else {
			out.Write(raw[i : i+size])
		}
		i += size
	}
	return out.Bytes()
}

func shouldEscapeDisplayRune(r rune) bool {
	return r == 0x7f ||
		(r >= 0x80 && r <= 0x9f) ||
		r == 0x061c ||
		r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x2028 || r == 0x2029
}

// isStrictJSONNumber checks RFC 8259 section 6 number grammar.
func isStrictJSONNumber(b []byte) bool {
	i := 0
	n := len(b)
	if i < n && b[i] == '-' {
		i++
	}
	if i >= n {
		return false
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		i++
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i == n
}
