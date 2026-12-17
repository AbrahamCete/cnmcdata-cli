package ckan

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	DefaultDatasetsLimit = 20
	MinLimit             = 1
	MaxDatasetsLimit     = 100
	MaxDatasetsOffset    = 10000
	DefaultResourceLimit = 20
	MaxResourceLimit     = 500
	MaxResourceOffset    = 100000
	MaxQueryLength       = 200
	MaxIdentifierLength  = 128
	MaxSortLength        = 140
	MaxFilterKeys        = 32
	MaxFilterValueLength = 200
	MaxFiltersRawBytes   = 8192
)

// HasInvalidInputText reports whether s contains invalid UTF-8, any Unicode control character
// (C0, DEL, C1 including CSI U+009B), Unicode BiDi formatting controls, or line/paragraph separators.
func HasInvalidInputText(s string) bool {
	if !utf8.ValidString(s) {
		return true
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
		if r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) ||
			(r >= 0x2066 && r <= 0x2069) ||
			r == 0x2028 || r == 0x2029 {
			return true
		}
	}
	return false
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isSlugIdent(s string) bool {
	if len(s) == 0 || len(s) > MaxIdentifierLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

func isFieldIdent(s string) bool {
	if len(s) == 0 || len(s) > MaxIdentifierLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
			continue
		}
		return false
	}
	return true
}

// ValidateDatasetID strictly validates a CKAN dataset slug or UUID (`^[A-Za-z0-9_-]{1,128}$`).
func ValidateDatasetID(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "invalid dataset_id: must be valid UTF-8 without control characters"}
	}
	if !isSlugIdent(raw) {
		return "", &ValidationError{Message: fmt.Sprintf("invalid dataset_id %q: expected 1..%d ASCII characters matching [A-Za-z0-9_-]", raw, MaxIdentifierLength)}
	}
	return raw, nil
}

// ValidateResourceID strictly validates a CKAN resource UUID or slug (`^[A-Za-z0-9_-]{1,128}$`).
func ValidateResourceID(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "invalid resource_id: must be valid UTF-8 without control characters"}
	}
	if !isSlugIdent(raw) {
		return "", &ValidationError{Message: fmt.Sprintf("invalid resource_id %q: expected 1..%d ASCII characters matching [A-Za-z0-9_-]", raw, MaxIdentifierLength)}
	}
	return raw, nil
}

// ValidateGroupSlug strictly validates a CKAN group slug (`^[A-Za-z0-9_-]{1,128}$`).
func ValidateGroupSlug(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "invalid group: must be valid UTF-8 without control characters"}
	}
	if !isSlugIdent(raw) {
		return "", &ValidationError{Message: fmt.Sprintf("invalid group %q: expected 1..%d ASCII characters matching [A-Za-z0-9_-] (run 'cnmcdata groups' to list valid slugs)", raw, MaxIdentifierLength)}
	}
	return raw, nil
}

// ValidateSortExpr strictly validates a CKAN datastore_search sort expression (`^[A-Za-z0-9_]+ (asc|desc)$`).
func ValidateSortExpr(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "invalid sort: must be valid UTF-8 without control characters"}
	}
	if len(raw) == 0 || len(raw) > MaxSortLength {
		return "", &ValidationError{Message: `invalid sort: expected "<column> asc" or "<column> desc"`}
	}
	idx := strings.IndexByte(raw, ' ')
	if idx <= 0 || strings.IndexByte(raw[idx+1:], ' ') >= 0 {
		return "", &ValidationError{Message: fmt.Sprintf(`invalid sort %q: expected "<column> asc" or "<column> desc" with a single space`, raw)}
	}
	col := raw[:idx]
	dir := raw[idx+1:]
	if !isFieldIdent(col) {
		return "", &ValidationError{Message: fmt.Sprintf("invalid sort column %q: expected ASCII characters matching [A-Za-z0-9_]", col)}
	}
	if dir != "asc" && dir != "desc" {
		return "", &ValidationError{Message: fmt.Sprintf("invalid sort direction %q: expected lowercase \"asc\" or \"desc\"", dir)}
	}
	return col + " " + dir, nil
}

// ValidateFiltersJSON strictly validates a flat JSON object of scalar values (string, finite number, bool)
// with safe field keys (`^[A-Za-z0-9_]{1,128}$`), rejecting duplicate keys, nulls, nested objects/arrays,
// unpaired UTF-16 surrogates, control characters, and trailing tokens.
// Returns the normalized map and canonical compact JSON wire string.
func ValidateFiltersJSON(raw string) (map[string]any, string, error) {
	if HasInvalidInputText(raw) {
		return nil, "", &ValidationError{Message: "invalid filters: must be valid UTF-8 without control characters"}
	}
	if len(raw) > MaxFiltersRawBytes {
		return nil, "", &ValidationError{Message: fmt.Sprintf("invalid filters: exceeds %d-byte limit", MaxFiltersRawBytes)}
	}
	trimmed := trimJSONWhitespace([]byte(raw))
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, "", &ValidationError{Message: `invalid filters: expected a non-empty JSON object (e.g. '{"concepto":"Líneas"}')`}
	}
	if !json.Valid(trimmed) {
		return nil, "", &ValidationError{Message: "invalid filters: malformed JSON object"}
	}
	if HasUnpairedSurrogateEscape(trimmed) {
		return nil, "", &ValidationError{Message: "invalid filters: unpaired UTF-16 surrogate escape"}
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, "", &ValidationError{Message: "invalid filters: malformed JSON object"}
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, "", &ValidationError{Message: "invalid filters: expected a JSON object"}
	}

	out := make(map[string]any)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, "", &ValidationError{Message: "invalid filters: malformed JSON object key"}
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, "", &ValidationError{Message: "invalid filters: expected string key"}
		}
		if _, dup := out[key]; dup {
			return nil, "", &ValidationError{Message: fmt.Sprintf("invalid filters: duplicate key %q", key)}
		}
		if len(out) >= MaxFilterKeys {
			return nil, "", &ValidationError{Message: fmt.Sprintf("invalid filters: at most %d filter keys are supported", MaxFilterKeys)}
		}
		if !isFieldIdent(key) {
			return nil, "", &ValidationError{Message: fmt.Sprintf("invalid filter key %q: expected ASCII characters matching [A-Za-z0-9_]", key)}
		}
		var valRaw json.RawMessage
		if err := dec.Decode(&valRaw); err != nil {
			return nil, "", &ValidationError{Message: fmt.Sprintf("invalid filter value for %q", key)}
		}
		val, err := parseStrictFilterScalar(key, valRaw)
		if err != nil {
			return nil, "", err
		}
		out[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, "", &ValidationError{Message: "invalid filters: unterminated JSON object"}
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return nil, "", &ValidationError{Message: "invalid filters: expected closing brace"}
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, "", &ValidationError{Message: "invalid filters: unexpected trailing tokens"}
	}
	if len(out) == 0 {
		return nil, "", &ValidationError{Message: "invalid filters: JSON object must contain at least one key"}
	}

	canon, err := marshalCanonicalFilters(out)
	if err != nil {
		return nil, "", &ValidationError{Message: "invalid filters: failed to encode canonical JSON"}
	}
	return out, canon, nil
}

func parseStrictFilterScalar(key string, raw json.RawMessage) (any, error) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 {
		return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: empty value", key)}
	}
	switch t[0] {
	case '"':
		if HasUnpairedSurrogateEscape(t) {
			return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: unpaired UTF-16 surrogate escape", key)}
		}
		var s string
		if err := json.Unmarshal(t, &s); err != nil {
			return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: malformed string", key)}
		}
		if HasInvalidInputText(s) {
			return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: must be valid UTF-8 without control characters", key)}
		}
		if utf8.RuneCountInString(s) > MaxFilterValueLength {
			return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: exceeds %d characters", key, MaxFilterValueLength)}
		}
		return s, nil
	case 't', 'f':
		if bytes.Equal(t, []byte("true")) {
			return true, nil
		}
		if bytes.Equal(t, []byte("false")) {
			return false, nil
		}
		return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: malformed boolean", key)}
	case 'n':
		return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: null is not allowed (expected string, number, or boolean)", key)}
	case '{', '[':
		return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: nested objects and arrays are not allowed (expected scalar string, number, or boolean)", key)}
	default:
		if (t[0] >= '0' && t[0] <= '9') || t[0] == '-' {
			if n, err := ParseExactJSONInt64(t); err == nil {
				return n, nil
			}
			_, f, err := ParseBoundedJSONDecimal(t)
			if err != nil {
				return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: expected finite JSON number", key)}
			}
			return f, nil
		}
		return nil, &ValidationError{Message: fmt.Sprintf("invalid filter value for %q: expected string, number, or boolean", key)}
	}
}

func marshalCanonicalFilters(m map[string]any) (string, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		kb, err := marshalCompactNoEscapeHTML(k)
		if err != nil {
			return "", err
		}
		vb, err := marshalCompactNoEscapeHTML(m[k])
		if err != nil {
			return "", err
		}
		buf.Write(kb)
		buf.WriteByte(':')
		buf.Write(vb)
	}
	buf.WriteByte('}')
	return buf.String(), nil
}

func marshalCompactNoEscapeHTML(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// ValidateOptionalTextFilter checks an optional search/filter string: valid UTF-8,
// no control/BiDi chars, <= MaxQueryLength runes, non-blank, and non-empty after accent/punctuation folding.
func ValidateOptionalTextFilter(raw, fieldName string) error {
	if raw == "" {
		return nil
	}
	if HasInvalidInputText(raw) {
		return &ValidationError{Message: fmt.Sprintf("invalid %s: must be valid UTF-8 without control characters", fieldName)}
	}
	if utf8.RuneCountInString(raw) > MaxQueryLength {
		return &ValidationError{Message: fmt.Sprintf("invalid %s: must be <= %d characters", fieldName, MaxQueryLength)}
	}
	if strings.TrimSpace(raw) == "" {
		return &ValidationError{Message: fmt.Sprintf("invalid %s: must not be blank", fieldName)}
	}
	if foldText(raw) == "" {
		return &ValidationError{Message: fmt.Sprintf("invalid %s: must contain at least one letter or digit", fieldName)}
	}
	return nil
}

// ValidateSearchDatasetsOptions validates package_search parameters pre-I/O.
func ValidateSearchDatasetsOptions(opts SearchDatasetsOptions) (SearchDatasetsOptions, error) {
	if err := ValidateOptionalTextFilter(opts.Query, "query"); err != nil {
		return SearchDatasetsOptions{}, err
	}
	group := opts.Group
	if group != "" {
		var err error
		group, err = ValidateGroupSlug(group)
		if err != nil {
			return SearchDatasetsOptions{}, err
		}
	}
	limit := opts.Limit
	if limit < MinLimit || limit > MaxDatasetsLimit {
		return SearchDatasetsOptions{}, &ValidationError{Message: fmt.Sprintf("invalid limit %d: must be between %d and %d", limit, MinLimit, MaxDatasetsLimit)}
	}
	if opts.Offset < 0 || opts.Offset > MaxDatasetsOffset {
		return SearchDatasetsOptions{}, &ValidationError{Message: fmt.Sprintf("invalid offset %d: must be between 0 and %d", opts.Offset, MaxDatasetsOffset)}
	}
	return SearchDatasetsOptions{
		Query:  strings.TrimSpace(opts.Query),
		Group:  group,
		Limit:  limit,
		Offset: opts.Offset,
	}, nil
}

// ValidateQueryResourceOptions validates datastore_search parameters pre-I/O.
func ValidateQueryResourceOptions(opts QueryResourceOptions) (QueryResourceOptions, error) {
	rid, err := ValidateResourceID(opts.ResourceID)
	if err != nil {
		return QueryResourceOptions{}, err
	}
	if err := ValidateOptionalTextFilter(opts.Query, "query"); err != nil {
		return QueryResourceOptions{}, err
	}
	sortExpr := opts.Sort
	if sortExpr != "" {
		sortExpr, err = ValidateSortExpr(sortExpr)
		if err != nil {
			return QueryResourceOptions{}, err
		}
	}
	var filtersMap map[string]any
	var filtersCanon string
	if opts.FiltersRaw != "" {
		filtersMap, filtersCanon, err = ValidateFiltersJSON(opts.FiltersRaw)
		if err != nil {
			return QueryResourceOptions{}, err
		}
	} else if len(opts.Filters) > 0 {
		rawBytes, merr := marshalCanonicalFilters(opts.Filters)
		if merr != nil {
			return QueryResourceOptions{}, &ValidationError{Message: "invalid filters: unsupported value type"}
		}
		filtersMap, filtersCanon, err = ValidateFiltersJSON(rawBytes)
		if err != nil {
			return QueryResourceOptions{}, err
		}
	}
	limit := opts.Limit
	if limit < MinLimit || limit > MaxResourceLimit {
		return QueryResourceOptions{}, &ValidationError{Message: fmt.Sprintf("invalid limit %d: must be between %d and %d", limit, MinLimit, MaxResourceLimit)}
	}
	if opts.Offset < 0 || opts.Offset > MaxResourceOffset {
		return QueryResourceOptions{}, &ValidationError{Message: fmt.Sprintf("invalid offset %d: must be between 0 and %d", opts.Offset, MaxResourceOffset)}
	}
	return QueryResourceOptions{
		ResourceID: rid,
		Query:      strings.TrimSpace(opts.Query),
		FiltersRaw: filtersCanon,
		Filters:    filtersMap,
		Sort:       sortExpr,
		Limit:      limit,
		Offset:     opts.Offset,
	}, nil
}

// ValidateGroupsQuery validates an optional group filter string pre-I/O.
func ValidateGroupsQuery(query string) error {
	return ValidateOptionalTextFilter(query, "query")
}

// foldText normalizes strings for accent-insensitive Spanish matching (NFC and NFD safe).
func foldText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		switch r {
		case 'á', 'à', 'ä', 'â':
			b.WriteByte('a')
		case 'é', 'è', 'ë', 'ê':
			b.WriteByte('e')
		case 'í', 'ì', 'ï', 'î':
			b.WriteByte('i')
		case 'ó', 'ò', 'ö', 'ô':
			b.WriteByte('o')
		case 'ú', 'ù', 'ü', 'û':
			b.WriteByte('u')
		case 'ñ':
			b.WriteByte('n')
		case 'ç':
			b.WriteByte('c')
		default:
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == ' ' {
				b.WriteRune(r)
			} else {
				b.WriteByte(' ')
			}
		}
	}
	return strings.Join(strings.Fields(b.String()), " ")
}
