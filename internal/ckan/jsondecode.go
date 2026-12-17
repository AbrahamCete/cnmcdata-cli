package ckan

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxUpstreamJSONDepth   = 32
	maxPackageSearchRows   = 1000
	maxGroupRows           = 500
	maxPackageListRows     = 10000
	maxDatastoreRows       = 2000
	maxDatastoreFields     = 512
	maxNestedArrayElements = 2000
	maxObjectKeys          = 512
	maxTotalElements       = 250000
	maxTotalTokens         = 600000
	maxNumberTokenBytes    = 128
	maxKeyBytes            = 1024
	maxAggregateKeyBytes   = 4 << 20
	maxDecodeErrLen        = 240
)

type streamLimits struct {
	maxRootArray     int
	namedArrayKey    string
	maxNamedArray    int
	maxNestedArray   int
	maxTotalElements int
	maxTotalTokens   int
}

// validateUpstreamJSONWithLimits performs single-pass zero-copy streaming JSON validation
// BEFORE any typed slice/struct allocation: enforces valid UTF-8, RFC 8259 syntax, unpaired
// UTF-16 surrogate rejection, bounded nesting depth, per-object key caps, key byte caps,
// number token byte caps, duplicate-key rejection (without leaking raw key strings),
// per-array & aggregate member/element caps, aggregate token caps, and cancellation.
func validateUpstreamJSONWithLimits(ctx context.Context, raw []byte, lim streamLimits) error {
	if !utf8.Valid(raw) {
		return errors.New("invalid UTF-8 in JSON payload")
	}
	if lim.maxNestedArray <= 0 {
		lim.maxNestedArray = maxNestedArrayElements
	}
	if lim.maxTotalElements <= 0 {
		lim.maxTotalElements = maxTotalElements
	}
	if lim.maxTotalTokens <= 0 {
		lim.maxTotalTokens = maxTotalTokens
	}

	type frame struct {
		kind        byte // '{' or '['
		state       byte // 0: start/expect first, 1: expect colon (obj), 2: expect val (obj), 3: expect comma or end
		seenKeys    map[string]struct{}
		pendingKey  string
		elemCount   int
		elemLimit   int
		limitReason string
	}

	var stack []frame
	i := 0
	n := len(raw)
	totalElems := 0
	totalTokens := 0
	totalKeyBytes := 0
	sawRoot := false

	skipWS := func() {
		for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
			i++
		}
	}

	bumpToken := func() error {
		totalTokens++
		if totalTokens > lim.maxTotalTokens {
			return errors.New("JSON total token safety limit exceeded")
		}
		if ctx != nil && totalTokens&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return nil
	}

	bumpArrayElem := func(arr *frame) error {
		arr.elemCount++
		totalElems++
		if arr.elemLimit > 0 && arr.elemCount > arr.elemLimit {
			return errors.New(arr.limitReason)
		}
		if totalElems > lim.maxTotalElements {
			return errors.New("JSON total element safety limit exceeded")
		}
		return nil
	}

	finishValue := func() {
		if len(stack) == 0 {
			sawRoot = true
			return
		}
		top := &stack[len(stack)-1]
		top.state = 3
		if top.kind == '{' {
			top.pendingKey = ""
		}
	}

	for {
		skipWS()
		if len(stack) == 0 {
			if sawRoot {
				if i < n {
					return errors.New("unexpected trailing JSON tokens")
				}
				return nil
			}
			if i >= n {
				return errors.New("truncated JSON payload")
			}
		} else {
			if i >= n {
				return errors.New("truncated JSON payload")
			}
			top := &stack[len(stack)-1]
			if top.kind == '{' {
				switch top.state {
				case 0: // start of object: '}' or key string
					if raw[i] == '}' {
						if err := bumpToken(); err != nil {
							return err
						}
						i++
						stack = stack[:len(stack)-1]
						finishValue()
						continue
					}
					if raw[i] != '"' {
						return errors.New("expected string object key")
					}
					if err := bumpToken(); err != nil {
						return err
					}
					end, hasEsc, err := scanJSONString(raw, i)
					if err != nil {
						return err
					}
					rawKeyLen := end - i - 2
					if rawKeyLen > maxKeyBytes {
						return errors.New("JSON object key exceeded length safety limit")
					}
					totalKeyBytes += rawKeyLen
					if totalKeyBytes > maxAggregateKeyBytes {
						return errors.New("JSON aggregate key byte safety limit exceeded")
					}
					var key string
					if !hasEsc {
						key = string(raw[i+1 : end-1])
					} else {
						if err := json.Unmarshal(raw[i:end], &key); err != nil {
							return errors.New("malformed JSON string key")
						}
					}
					if _, dup := top.seenKeys[key]; dup {
						return fmt.Errorf("duplicate object key at depth %d", len(stack))
					}
					if len(top.seenKeys) >= maxObjectKeys {
						return errors.New("JSON object exceeded key safety limit")
					}
					totalElems++
					if totalElems > lim.maxTotalElements {
						return errors.New("JSON total element safety limit exceeded")
					}
					top.seenKeys[key] = struct{}{}
					top.pendingKey = key
					top.state = 1
					i = end
					continue
				case 1: // expect ':'
					if raw[i] != ':' {
						return errors.New("malformed JSON syntax")
					}
					i++
					top.state = 2
					continue
				case 3: // expect ',' or '}'
					if raw[i] == '}' {
						if err := bumpToken(); err != nil {
							return err
						}
						i++
						stack = stack[:len(stack)-1]
						finishValue()
						continue
					}
					if raw[i] != ',' {
						return errors.New("malformed JSON syntax")
					}
					i++
					skipWS()
					if i >= n || raw[i] != '"' {
						return errors.New("expected string object key")
					}
					top.state = 0
					continue
				}
			} else { // '['
				switch top.state {
				case 0: // start of array: ']' or value
					if raw[i] == ']' {
						if err := bumpToken(); err != nil {
							return err
						}
						i++
						stack = stack[:len(stack)-1]
						finishValue()
						continue
					}
					if err := bumpArrayElem(top); err != nil {
						return err
					}
					// fall through to parse value
				case 3: // expect ',' or ']'
					if raw[i] == ']' {
						if err := bumpToken(); err != nil {
							return err
						}
						i++
						stack = stack[:len(stack)-1]
						finishValue()
						continue
					}
					if raw[i] != ',' {
						return errors.New("malformed JSON syntax")
					}
					i++
					skipWS()
					if i >= n || raw[i] == ']' {
						return errors.New("malformed JSON syntax")
					}
					if err := bumpArrayElem(top); err != nil {
						return err
					}
					// fall through to parse value
				}
			}
		}

		// Parse a JSON value at raw[i]
		if err := bumpToken(); err != nil {
			return err
		}
		switch raw[i] {
		case '{':
			if len(stack) >= maxUpstreamJSONDepth {
				return errors.New("JSON nesting depth exceeded")
			}
			stack = append(stack, frame{
				kind:     '{',
				state:    0,
				seenKeys: make(map[string]struct{}),
			})
			i++
		case '[':
			if len(stack) >= maxUpstreamJSONDepth {
				return errors.New("JSON nesting depth exceeded")
			}
			elemLimit := lim.maxNestedArray
			limitReason := "JSON nested array exceeded element safety limit"
			if len(stack) == 0 && lim.maxRootArray > 0 {
				elemLimit = lim.maxRootArray
				limitReason = fmt.Sprintf("response exceeded %d-row safety limit", lim.maxRootArray)
			} else if len(stack) > 0 && stack[len(stack)-1].kind == '{' && lim.namedArrayKey != "" && stack[len(stack)-1].pendingKey == lim.namedArrayKey && lim.maxNamedArray > 0 {
				elemLimit = lim.maxNamedArray
				limitReason = fmt.Sprintf("response exceeded %d-row safety limit", lim.maxNamedArray)
			}
			stack = append(stack, frame{
				kind:        '[',
				state:       0,
				elemLimit:   elemLimit,
				limitReason: limitReason,
			})
			i++
		case '"':
			end, _, err := scanJSONString(raw, i)
			if err != nil {
				return err
			}
			i = end
			finishValue()
		case 't':
			if i+4 > n || string(raw[i:i+4]) != "true" {
				return errors.New("malformed JSON syntax")
			}
			i += 4
			finishValue()
		case 'f':
			if i+5 > n || string(raw[i:i+5]) != "false" {
				return errors.New("malformed JSON syntax")
			}
			i += 5
			finishValue()
		case 'n':
			if i+4 > n || string(raw[i:i+4]) != "null" {
				return errors.New("malformed JSON syntax")
			}
			i += 4
			finishValue()
		default:
			if raw[i] == '-' || (raw[i] >= '0' && raw[i] <= '9') {
				end, err := scanJSONNumber(raw, i)
				if err != nil {
					return err
				}
				if end-i > maxNumberTokenBytes {
					return errors.New("JSON number token exceeded length safety limit")
				}
				i = end
				finishValue()
			} else {
				return errors.New("malformed JSON syntax")
			}
		}
	}
}

// scanJSONString validates an RFC 8259 string literal starting at raw[start] == '"',
// rejecting unescaped control characters, invalid escapes, and unpaired UTF-16 surrogates.
// Returns the exclusive end index (past closing '"') and whether any backslash escape was seen.
func scanJSONString(raw []byte, start int) (end int, hasEscape bool, err error) {
	n := len(raw)
	if start >= n || raw[start] != '"' {
		return 0, false, errors.New("malformed JSON string")
	}
	for i := start + 1; i < n; i++ {
		c := raw[i]
		if c == '"' {
			return i + 1, hasEscape, nil
		}
		if c < 0x20 {
			return 0, false, errors.New("unescaped control character in JSON string")
		}
		if c != '\\' {
			continue
		}
		hasEscape = true
		i++
		if i >= n {
			return 0, false, errors.New("unterminated JSON string escape")
		}
		switch raw[i] {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		case 'u':
			if i+5 > n {
				return 0, false, errors.New("truncated unicode escape in JSON string")
			}
			u1, ok := parseHex4(raw[i+1 : i+5])
			if !ok {
				return 0, false, errors.New("invalid unicode escape in JSON string")
			}
			if u1 >= 0xD800 && u1 <= 0xDBFF {
				if i+11 > n || raw[i+5] != '\\' || raw[i+6] != 'u' {
					return 0, false, errors.New("unpaired UTF-16 surrogate escape")
				}
				u2, ok2 := parseHex4(raw[i+7 : i+11])
				if !ok2 || u2 < 0xDC00 || u2 > 0xDFFF {
					return 0, false, errors.New("unpaired UTF-16 surrogate escape")
				}
				i += 10
			} else if u1 >= 0xDC00 && u1 <= 0xDFFF {
				return 0, false, errors.New("unpaired UTF-16 surrogate escape")
			} else {
				i += 4
			}
		default:
			return 0, false, errors.New("invalid escape character in JSON string")
		}
	}
	return 0, false, errors.New("unterminated JSON string")
}

// scanJSONNumber validates an RFC 8259 section 6 number starting at raw[start].
func scanJSONNumber(raw []byte, start int) (int, error) {
	n := len(raw)
	i := start
	if i < n && raw[i] == '-' {
		i++
	}
	if i >= n {
		return 0, errors.New("malformed JSON number")
	}
	if raw[i] == '0' {
		i++
	} else if raw[i] >= '1' && raw[i] <= '9' {
		i++
		for i < n && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	} else {
		return 0, errors.New("malformed JSON number")
	}
	if i < n && raw[i] == '.' {
		i++
		if i >= n || raw[i] < '0' || raw[i] > '9' {
			return 0, errors.New("malformed JSON number")
		}
		for i < n && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	}
	if i < n && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		if i < n && (raw[i] == '+' || raw[i] == '-') {
			i++
		}
		if i >= n || raw[i] < '0' || raw[i] > '9' {
			return 0, errors.New("malformed JSON number")
		}
		for i < n && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	}
	return i, nil
}

// scanJSONValueEnd returns the exclusive end index of a validated JSON value starting at raw[start].
// Performs zero allocations by advancing directly over raw bytes.
func scanJSONValueEnd(raw []byte, start int) (int, error) {
	n := len(raw)
	if start >= n {
		return 0, errors.New("unexpected end of JSON value")
	}
	switch raw[start] {
	case '"':
		end, _, err := scanJSONString(raw, start)
		return end, err
	case '{', '[':
		depth := 0
		for i := start; i < n; i++ {
			switch raw[i] {
			case '"':
				end, _, err := scanJSONString(raw, i)
				if err != nil {
					return 0, err
				}
				i = end - 1
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, nil
				}
			}
		}
		return 0, errors.New("unterminated JSON container")
	case 't':
		if start+4 <= n && string(raw[start:start+4]) == "true" {
			return start + 4, nil
		}
		return 0, errors.New("malformed JSON boolean")
	case 'f':
		if start+5 <= n && string(raw[start:start+5]) == "false" {
			return start + 5, nil
		}
		return 0, errors.New("malformed JSON boolean")
	case 'n':
		if start+4 <= n && string(raw[start:start+4]) == "null" {
			return start + 4, nil
		}
		return 0, errors.New("malformed JSON null")
	default:
		if raw[start] == '-' || (raw[start] >= '0' && raw[start] <= '9') {
			return scanJSONNumber(raw, start)
		}
		return 0, errors.New("malformed JSON value")
	}
}

func skipJSONWS(raw []byte, i int) int {
	for i < len(raw) && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
		i++
	}
	return i
}

// iterJSONArray yields zero-copy slices for every element of a validated JSON array.
func iterJSONArray(raw json.RawMessage, handle func(elem json.RawMessage) error) (int, error) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || t[0] != '[' {
		return 0, errors.New("expected JSON array")
	}
	i := skipJSONWS(t, 1)
	if i < len(t) && t[i] == ']' {
		return 0, nil
	}
	count := 0
	for i < len(t) {
		valEnd, err := scanJSONValueEnd(t, i)
		if err != nil {
			return count, err
		}
		count++
		if err := handle(t[i:valEnd]); err != nil {
			return count, err
		}
		i = skipJSONWS(t, valEnd)
		if i >= len(t) {
			return count, errors.New("unterminated JSON array")
		}
		if t[i] == ']' {
			return count, nil
		}
		if t[i] != ',' {
			return count, errors.New("malformed JSON array")
		}
		i = skipJSONWS(t, i+1)
	}
	return count, errors.New("unterminated JSON array")
}

func boundedErrorText(msg string) string {
	if len(msg) <= maxDecodeErrLen {
		return msg
	}
	return msg[:maxDecodeErrLen]
}

// decodeExactObject decodes a JSON object strictly matching known canonical keys by exact case,
// rejecting case-insensitive aliases of any known key while skipping unrelated extension fields
// with zero-copy slicing.
func decodeExactObject(raw json.RawMessage, knownLower map[string]string, handle func(key string, val json.RawMessage) error) error {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || t[0] != '{' {
		return errors.New("expected JSON object")
	}
	i := skipJSONWS(t, 1)
	if i < len(t) && t[i] == '}' {
		return nil
	}
	for i < len(t) {
		if t[i] != '"' {
			return errors.New("expected string object key")
		}
		keyEnd, hasEsc, err := scanJSONString(t, i)
		if err != nil {
			return errors.New("malformed JSON object key")
		}
		var key string
		if !hasEsc {
			key = string(t[i+1 : keyEnd-1])
		} else {
			if err := json.Unmarshal(t[i:keyEnd], &key); err != nil {
				return errors.New("malformed JSON object key")
			}
		}
		i = skipJSONWS(t, keyEnd)
		if i >= len(t) || t[i] != ':' {
			return errors.New("malformed JSON object")
		}
		i = skipJSONWS(t, i+1)
		valEnd, err := scanJSONValueEnd(t, i)
		if err != nil {
			return errors.New("malformed JSON object value")
		}
		if canon, isKnown := knownLower[strings.ToLower(key)]; isKnown {
			if key != canon {
				return fmt.Errorf("ambiguous case-alias field for %s", canon)
			}
			if err := handle(canon, t[i:valEnd]); err != nil {
				return err
			}
		}
		i = skipJSONWS(t, valEnd)
		if i >= len(t) {
			return errors.New("unterminated JSON object")
		}
		if t[i] == '}' {
			return nil
		}
		if t[i] != ',' {
			return errors.New("malformed JSON object")
		}
		i = skipJSONWS(t, i+1)
	}
	return errors.New("unterminated JSON object")
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(trimJSONWhitespace(raw), []byte("null"))
}

func decodeOptionalStringField(raw json.RawMessage, field string) (*string, error) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, nil
	}
	if t[0] != '"' {
		return nil, fmt.Errorf("invalid string field %s", field)
	}
	var s string
	if err := json.Unmarshal(t, &s); err != nil {
		return nil, fmt.Errorf("invalid string field %s", field)
	}
	return &s, nil
}

func decodeOptionalBoolField(raw json.RawMessage, field string) (*bool, error) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, nil
	}
	if bytes.Equal(t, []byte("true")) {
		v := true
		return &v, nil
	}
	if bytes.Equal(t, []byte("false")) {
		v := false
		return &v, nil
	}
	return nil, fmt.Errorf("invalid boolean field %s", field)
}

func decodeOptionalIntField(raw json.RawMessage, field string) (*int, error) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, nil
	}
	v, err := ParseExactJSONInt64(t)
	if err != nil {
		return nil, fmt.Errorf("invalid integer field %s", field)
	}
	iv := int(v)
	return &iv, nil
}

func decodeOptionalInt64Field(raw json.RawMessage, field string) (*int64, error) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, nil
	}
	v, err := ParseExactJSONInt64(t)
	if err != nil {
		return nil, fmt.Errorf("invalid integer field %s", field)
	}
	return &v, nil
}

func trimStringPtr(s *string) string {
	if s == nil {
		return ""
	}
	return strings.TrimSpace(*s)
}

var (
	ckanEnvelopeKnownKeys = map[string]string{
		"success": "success",
		"result":  "result",
		"error":   "error",
		"help":    "help",
	}

	ckanErrorKnownKeys = map[string]string{
		"__type":  "__type",
		"message": "message",
	}

	packageSearchResultKnownKeys = map[string]string{
		"count":   "count",
		"results": "results",
	}

	datasetKnownKeys = map[string]string{
		"id":                "id",
		"name":              "name",
		"title":             "title",
		"notes":             "notes",
		"license_id":        "license_id",
		"license_title":     "license_title",
		"license_url":       "license_url",
		"isopen":            "isopen",
		"state":             "state",
		"version":           "version",
		"organization":      "organization",
		"metadata_created":  "metadata_created",
		"metadata_modified": "metadata_modified",
		"num_resources":     "num_resources",
		"num_tags":          "num_tags",
		"extras":            "extras",
		"groups":            "groups",
		"tags":              "tags",
		"resources":         "resources",
	}

	orgKnownKeys = map[string]string{
		"name":  "name",
		"title": "title",
	}

	extraKnownKeys = map[string]string{
		"key":   "key",
		"value": "value",
	}

	groupRefKnownKeys = map[string]string{
		"name": "name",
	}

	tagRefKnownKeys = map[string]string{
		"name":         "name",
		"display_name": "display_name",
	}

	resourceKnownKeys = map[string]string{
		"id":                "id",
		"name":              "name",
		"description":       "description",
		"format":            "format",
		"mimetype":          "mimetype",
		"datastore_active":  "datastore_active",
		"url":               "url",
		"url_type":          "url_type",
		"state":             "state",
		"size":              "size",
		"created":           "created",
		"last_modified":     "last_modified",
		"metadata_modified": "metadata_modified",
	}

	groupKnownKeys = map[string]string{
		"id":            "id",
		"name":          "name",
		"title":         "title",
		"display_name":  "display_name",
		"description":   "description",
		"package_count": "package_count",
		"state":         "state",
		"created":       "created",
	}

	datastoreResultKnownKeys = map[string]string{
		"resource_id":         "resource_id",
		"total":               "total",
		"total_was_estimated": "total_was_estimated",
		"limit":               "limit",
		"offset":              "offset",
		"filters":             "filters",
		"q":                   "q",
		"sort":                "sort",
		"fields":              "fields",
		"records":             "records",
	}

	datastoreFieldKnownKeys = map[string]string{
		"id":   "id",
		"type": "type",
		"info": "info",
	}

	datastoreFieldInfoKnownKeys = map[string]string{
		"label":       "label",
		"description": "description",
		"notes":       "notes",
	}
)

// allowlistedCKANErrorType maps standard CKAN public error __type labels via a strict allowlist,
// preventing arbitrary upstream strings (URLs, tokens, headers) from ever being reflected.
func allowlistedCKANErrorType(raw string) string {
	switch raw {
	case "Validation Error", "Authorization Error", "Search Query Error", "Search Error", "Server Error", "Bad Request":
		return raw
	default:
		return ""
	}
}

// classifyCKANErrorObject strictly parses a CKAN error object and classifies it into
// *NotFoundError (only on exact canonical "__type": "Not Found Error") or redacted *UpstreamError.
func classifyCKANErrorObject(action string, statusCode int, errRaw json.RawMessage) error {
	et := trimJSONWhitespace(errRaw)
	if len(et) == 0 || et[0] != '{' {
		return &UpstreamError{
			StatusCode: statusCode,
			Message:    fmt.Sprintf("CNMCData %s returned malformed error object", action),
		}
	}
	var errTypePtr *string
	if err := decodeExactObject(et, ckanErrorKnownKeys, func(key string, val json.RawMessage) error {
		if key == "__type" {
			var derr error
			errTypePtr, derr = decodeOptionalStringField(val, "__type")
			return derr
		}
		return nil
	}); err != nil {
		return &UpstreamError{
			StatusCode: statusCode,
			Message:    boundedErrorText(fmt.Sprintf("CNMCData %s returned invalid error object: %s", action, err.Error())),
		}
	}
	if errTypePtr != nil {
		if *errTypePtr == "Not Found Error" {
			return &NotFoundError{Message: fmt.Sprintf("CNMCData %s resource not found", action)}
		}
		if label := allowlistedCKANErrorType(*errTypePtr); label != "" {
			return &UpstreamError{
				StatusCode: statusCode,
				Message:    fmt.Sprintf("CNMCData %s failed (CKAN %s)", action, label),
			}
		}
	}
	if statusCode > 0 && statusCode != 200 {
		return &UpstreamError{
			StatusCode: statusCode,
			Message:    fmt.Sprintf("CNMCData %s failed (HTTP %d)", action, statusCode),
		}
	}
	return &UpstreamError{
		StatusCode: statusCode,
		Message:    fmt.Sprintf("CNMCData %s reported success=false", action),
	}
}

// inspectCKANErrorBody inspects a bounded HTTP 404 or 409 response body.
// Valid CKAN JSON envelopes are strictly verified (rejecting conflicting success/result states
// and case-alias fields in either order); plain non-JSON HTTP 404 keeps the documented 404 fallback.
func inspectCKANErrorBody(action string, statusCode int, body []byte) error {
	trimmed := trimJSONWhitespace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		if statusCode == 404 {
			return &NotFoundError{Message: fmt.Sprintf("CNMCData %s resource not found (HTTP 404)", action)}
		}
		return &UpstreamError{StatusCode: statusCode, Message: fmt.Sprintf("CNMCData %s returned HTTP %d", action, statusCode)}
	}
	if err := validateUpstreamJSONWithLimits(context.Background(), trimmed, streamLimits{
		maxNestedArray:   200,
		maxTotalElements: 2000,
		maxTotalTokens:   8000,
	}); err != nil {
		return &UpstreamError{StatusCode: statusCode, Message: fmt.Sprintf("CNMCData %s returned invalid error envelope (HTTP %d)", action, statusCode)}
	}

	var (
		success   *bool
		hasResult bool
		resultRaw json.RawMessage
		hasErr    bool
		errRaw    json.RawMessage
	)
	if err := decodeExactObject(trimmed, ckanEnvelopeKnownKeys, func(key string, val json.RawMessage) error {
		var derr error
		switch key {
		case "success":
			success, derr = decodeOptionalBoolField(val, key)
		case "result":
			if !isJSONNull(val) {
				hasResult = true
				resultRaw = val
			}
		case "error":
			if !isJSONNull(val) {
				hasErr = true
				errRaw = val
			}
		}
		return derr
	}); err != nil {
		return &UpstreamError{StatusCode: statusCode, Message: boundedErrorText(fmt.Sprintf("CNMCData %s returned invalid error envelope: %s", action, err.Error()))}
	}
	_ = resultRaw

	if success == nil || *success || hasResult {
		return &UpstreamError{
			StatusCode: statusCode,
			Message:    fmt.Sprintf("CNMCData %s returned contradictory error envelope (HTTP %d)", action, statusCode),
		}
	}
	if hasErr {
		return classifyCKANErrorObject(action, statusCode, errRaw)
	}
	if statusCode == 404 {
		return &NotFoundError{Message: fmt.Sprintf("CNMCData %s resource not found (HTTP 404)", action)}
	}
	return &UpstreamError{StatusCode: statusCode, Message: fmt.Sprintf("CNMCData %s failed (HTTP %d)", action, statusCode)}
}

// decodeCKANEnvelope performs single-pass streaming JSON validation and verifies the CKAN
// {success: true, result: ...} contract. Rejects contradictory success+error/result states
// and maps canonical success=false cleanly to *NotFoundError or redacted *UpstreamError.
func decodeCKANEnvelope(ctx context.Context, body []byte, action string, lim streamLimits) (json.RawMessage, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if len(body) == 0 || body[0] != '{' {
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData %s endpoint did not return a JSON object", action)}
	}
	if err := validateUpstreamJSONWithLimits(ctx, body, lim); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, &UpstreamError{Message: boundedErrorText(fmt.Sprintf("CNMCData %s endpoint returned invalid JSON: %s", action, err.Error()))}
	}

	var (
		success   *bool
		hasResult bool
		resultRaw json.RawMessage
		hasErrObj bool
		errObjRaw json.RawMessage
	)
	if err := decodeExactObject(body, ckanEnvelopeKnownKeys, func(key string, val json.RawMessage) error {
		var err error
		switch key {
		case "success":
			success, err = decodeOptionalBoolField(val, key)
		case "result":
			hasResult = true
			resultRaw = val
		case "error":
			if !isJSONNull(val) {
				hasErrObj = true
				errObjRaw = val
			}
		}
		return err
	}); err != nil {
		return nil, &UpstreamError{Message: boundedErrorText(fmt.Sprintf("CNMCData %s endpoint returned invalid JSON: %s", action, err.Error()))}
	}

	if success == nil {
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData %s response missing boolean success field", action)}
	}
	if !*success {
		if hasResult && !isJSONNull(resultRaw) {
			return nil, &UpstreamError{StatusCode: 200, Message: fmt.Sprintf("CNMCData %s returned contradictory success=false with result payload", action)}
		}
		if hasErrObj {
			return nil, classifyCKANErrorObject(action, 200, errObjRaw)
		}
		return nil, &UpstreamError{StatusCode: 200, Message: fmt.Sprintf("CNMCData %s reported success=false", action)}
	}
	if hasErrObj {
		return nil, &UpstreamError{StatusCode: 200, Message: fmt.Sprintf("CNMCData %s returned contradictory success=true with error object", action)}
	}
	if !hasResult || isJSONNull(resultRaw) {
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData %s response missing result payload", action)}
	}
	return trimJSONWhitespace(resultRaw), nil
}

type decodedDatasetMeta struct {
	summary        DatasetSummary
	warnings       []string
	groupsProvided bool
}

func decodeDatasetObject(raw json.RawMessage) (decodedDatasetMeta, bool, error) {
	var (
		id           *string
		name         *string
		title        *string
		notes        *string
		licenseID    *string
		licenseTitle *string
		licenseURL   *string
		isOpen       *bool
		state        *string
		version      *string
		orgRaw       json.RawMessage
		metaCreated  *string
		metaModified *string
		numResources *int
		numTags      *int
		extrasRaw    json.RawMessage
		groupsRaw    json.RawMessage
		groupsProv   bool
		tagsRaw      json.RawMessage
		resourcesRaw json.RawMessage
		resProv      bool
	)

	err := decodeExactObject(raw, datasetKnownKeys, func(key string, val json.RawMessage) error {
		var err error
		switch key {
		case "id":
			id, err = decodeOptionalStringField(val, key)
		case "name":
			name, err = decodeOptionalStringField(val, key)
		case "title":
			title, err = decodeOptionalStringField(val, key)
		case "notes":
			notes, err = decodeOptionalStringField(val, key)
		case "license_id":
			licenseID, err = decodeOptionalStringField(val, key)
		case "license_title":
			licenseTitle, err = decodeOptionalStringField(val, key)
		case "license_url":
			licenseURL, err = decodeOptionalStringField(val, key)
		case "isopen":
			isOpen, err = decodeOptionalBoolField(val, key)
		case "state":
			state, err = decodeOptionalStringField(val, key)
		case "version":
			version, err = decodeOptionalStringField(val, key)
		case "organization":
			if !isJSONNull(val) {
				orgRaw = val
			}
		case "metadata_created":
			metaCreated, err = decodeOptionalStringField(val, key)
		case "metadata_modified":
			metaModified, err = decodeOptionalStringField(val, key)
		case "num_resources":
			numResources, err = decodeOptionalIntField(val, key)
		case "num_tags":
			numTags, err = decodeOptionalIntField(val, key)
		case "extras":
			if !isJSONNull(val) {
				extrasRaw = val
			}
		case "groups":
			if !isJSONNull(val) {
				groupsRaw = val
				groupsProv = true
			}
		case "tags":
			if !isJSONNull(val) {
				tagsRaw = val
			}
		case "resources":
			if !isJSONNull(val) {
				resourcesRaw = val
				resProv = true
			}
		}
		return err
	})
	if err != nil {
		return decodedDatasetMeta{}, false, err
	}

	dsName := trimStringPtr(name)
	dsID := trimStringPtr(id)
	if dsName == "" && dsID == "" {
		return decodedDatasetMeta{}, false, nil
	}
	if numResources != nil && *numResources < 0 {
		return decodedDatasetMeta{}, false, errors.New("negative num_resources")
	}
	if numTags != nil && *numTags < 0 {
		return decodedDatasetMeta{}, false, errors.New("negative num_tags")
	}

	var warnings []string

	var orgName, orgTitle string
	if len(orgRaw) > 0 {
		if err := decodeExactObject(orgRaw, orgKnownKeys, func(key string, val json.RawMessage) error {
			s, err := decodeOptionalStringField(val, key)
			if err != nil {
				return err
			}
			if key == "name" {
				orgName = trimStringPtr(s)
			} else if key == "title" {
				orgTitle = trimStringPtr(s)
			}
			return nil
		}); err != nil {
			return decodedDatasetMeta{}, false, err
		}
	}

	var coveragePeriod, updateFreq, updateNote, catalogModDate string
	if len(extrasRaw) > 0 {
		type extraTrack struct {
			seen     bool
			nonEmpty bool
			val      string
			warned   bool
		}
		tracked := map[string]*extraTrack{
			"periodo":                 {},
			"frecuenciaActualizacion": {},
			"novedad":                 {},
			"modified":                {},
		}
		if _, err := iterJSONArray(extrasRaw, func(er json.RawMessage) error {
			var kStr, vStr *string
			if err := decodeExactObject(er, extraKnownKeys, func(key string, val json.RawMessage) error {
				s, err := decodeOptionalStringField(val, key)
				if err != nil {
					return err
				}
				if key == "key" {
					kStr = s
				} else if key == "value" {
					vStr = s
				}
				return nil
			}); err != nil {
				return err
			}
			k := trimStringPtr(kStr)
			tr, ok := tracked[k]
			if !ok {
				return nil
			}
			v := trimStringPtr(vStr)
			if !tr.seen {
				tr.seen = true
				if v != "" {
					tr.nonEmpty = true
					tr.val = v
				}
				return nil
			}
			// Repeated recognized metadata key: detect conflict and never let null/empty erase a populated value.
			if tr.nonEmpty {
				if v != tr.val && !tr.warned {
					tr.warned = true
					warnings = append(warnings, fmt.Sprintf("conflicting repeated extras entries for %q; preserving first non-empty value", k))
				}
			} else {
				if v != "" {
					tr.nonEmpty = true
					tr.val = v
					if !tr.warned {
						tr.warned = true
						warnings = append(warnings, fmt.Sprintf("conflicting repeated extras entries for %q (empty/null and populated); preserving non-empty value", k))
					}
				}
			}
			return nil
		}); err != nil {
			return decodedDatasetMeta{}, false, errors.New("invalid extras array")
		}
		coveragePeriod = tracked["periodo"].val
		updateFreq = tracked["frecuenciaActualizacion"].val
		updateNote = tracked["novedad"].val
		catalogModDate = tracked["modified"].val
	}

	var groups []string
	if len(groupsRaw) > 0 {
		if _, err := iterJSONArray(groupsRaw, func(gr json.RawMessage) error {
			var gName *string
			if err := decodeExactObject(gr, groupRefKnownKeys, func(key string, val json.RawMessage) error {
				if key == "name" {
					var err error
					gName, err = decodeOptionalStringField(val, key)
					return err
				}
				return nil
			}); err != nil {
				return err
			}
			if s := trimStringPtr(gName); s != "" {
				groups = append(groups, s)
			}
			return nil
		}); err != nil {
			return decodedDatasetMeta{}, false, errors.New("invalid groups array")
		}
	}

	var tags []string
	if len(tagsRaw) > 0 {
		if _, err := iterJSONArray(tagsRaw, func(tr json.RawMessage) error {
			var tName, tDisp *string
			if err := decodeExactObject(tr, tagRefKnownKeys, func(key string, val json.RawMessage) error {
				s, err := decodeOptionalStringField(val, key)
				if err != nil {
					return err
				}
				if key == "name" {
					tName = s
				} else if key == "display_name" {
					tDisp = s
				}
				return nil
			}); err != nil {
				return err
			}
			label := trimStringPtr(tDisp)
			if label == "" {
				label = trimStringPtr(tName)
			}
			if label != "" {
				tags = append(tags, label)
			}
			return nil
		}); err != nil {
			return decodedDatasetMeta{}, false, errors.New("invalid tags array")
		}
	}

	var resources []ResourceSummary
	var datastoreIDs []string
	unusableResources := 0
	unusableActiveResources := 0
	rawResCount := 0
	if len(resourcesRaw) > 0 {
		seenTrimmedIDs := map[string]struct{}{}
		count, rerr := iterJSONArray(resourcesRaw, func(rr json.RawMessage) error {
			resSummary, rawID, validID, err := decodeResourceObject(rr)
			if err != nil {
				return err
			}
			if trimmed := strings.TrimSpace(rawID); trimmed != "" {
				if _, dup := seenTrimmedIDs[trimmed]; dup {
					return errors.New("duplicate or colliding resource identifier")
				}
				seenTrimmedIDs[trimmed] = struct{}{}
			}
			if !validID {
				unusableResources++
				if resSummary.DatastoreActive != nil && *resSummary.DatastoreActive {
					unusableActiveResources++
				}
				return nil
			}
			resources = append(resources, resSummary)
			if resSummary.DatastoreActive != nil && *resSummary.DatastoreActive {
				datastoreIDs = append(datastoreIDs, resSummary.ID)
			}
			return nil
		})
		if rerr != nil {
			return decodedDatasetMeta{}, false, rerr
		}
		rawResCount = count
		if unusableResources > 0 {
			if unusableActiveResources > 0 {
				warnings = append(warnings, fmt.Sprintf("skipped %d unusable resource(s) with missing or invalid identifier (%d marked datastore_active)", unusableResources, unusableActiveResources))
			} else {
				warnings = append(warnings, fmt.Sprintf("skipped %d unusable resource(s) with missing or invalid identifier", unusableResources))
			}
		}
		if numResources != nil && *numResources != rawResCount {
			warnings = append(warnings, fmt.Sprintf("upstream num_resources (%d) differs from returned resources count (%d)", *numResources, rawResCount))
		}
	}

	return decodedDatasetMeta{
		summary: DatasetSummary{
			ID:                   dsID,
			Name:                 dsName,
			Title:                trimStringPtr(title),
			Notes:                trimStringPtr(notes),
			LicenseID:            trimStringPtr(licenseID),
			LicenseTitle:         trimStringPtr(licenseTitle),
			LicenseURL:           trimStringPtr(licenseURL),
			IsOpen:               isOpen,
			State:                trimStringPtr(state),
			Version:              trimStringPtr(version),
			OrganizationName:     orgName,
			OrganizationTitle:    orgTitle,
			MetadataCreated:      trimStringPtr(metaCreated),
			MetadataModified:     trimStringPtr(metaModified),
			CoveragePeriod:       coveragePeriod,
			UpdateFrequency:      updateFreq,
			UpdateNote:           updateNote,
			CatalogModifiedDate:  catalogModDate,
			NumResources:         numResources,
			NumTags:              numTags,
			Groups:               groups,
			Tags:                 tags,
			DatastoreResourceIDs: datastoreIDs,
			Resources:            resources,
			ResourcesProvided:    resProv,
			UnusableResources:    unusableResources,
		},
		warnings:       warnings,
		groupsProvided: groupsProv,
	}, true, nil
}

func decodeResourceObject(raw json.RawMessage) (ResourceSummary, string, bool, error) {
	var (
		id, name, desc, format, mime, urlStr, urlType, state, created, lastMod, metaMod *string
		dsActive                                                                        *bool
		size                                                                            *int64
	)
	err := decodeExactObject(raw, resourceKnownKeys, func(key string, val json.RawMessage) error {
		var err error
		switch key {
		case "id":
			id, err = decodeOptionalStringField(val, key)
		case "name":
			name, err = decodeOptionalStringField(val, key)
		case "description":
			desc, err = decodeOptionalStringField(val, key)
		case "format":
			format, err = decodeOptionalStringField(val, key)
		case "mimetype":
			mime, err = decodeOptionalStringField(val, key)
		case "datastore_active":
			dsActive, err = decodeOptionalBoolField(val, key)
		case "url":
			urlStr, err = decodeOptionalStringField(val, key)
		case "url_type":
			urlType, err = decodeOptionalStringField(val, key)
		case "state":
			state, err = decodeOptionalStringField(val, key)
		case "size":
			size, err = decodeOptionalInt64Field(val, key)
		case "created":
			created, err = decodeOptionalStringField(val, key)
		case "last_modified":
			lastMod, err = decodeOptionalStringField(val, key)
		case "metadata_modified":
			metaMod, err = decodeOptionalStringField(val, key)
		}
		return err
	})
	if err != nil {
		return ResourceSummary{}, "", false, err
	}
	if size != nil && *size < 0 {
		return ResourceSummary{}, "", false, errors.New("negative resource size")
	}
	rawID := ""
	if id != nil {
		rawID = *id
	}
	summary := ResourceSummary{
		ID:               rawID,
		Name:             trimStringPtr(name),
		Description:      trimStringPtr(desc),
		Format:           trimStringPtr(format),
		Mimetype:         trimStringPtr(mime),
		DatastoreActive:  dsActive,
		URL:              trimStringPtr(urlStr),
		URLType:          trimStringPtr(urlType),
		State:            trimStringPtr(state),
		Size:             size,
		Created:          trimStringPtr(created),
		LastModified:     trimStringPtr(lastMod),
		MetadataModified: trimStringPtr(metaMod),
	}
	// Require exact valid resource_id (no leading/trailing padding, usable unchanged in datastore_search).
	if _, verr := ValidateResourceID(rawID); verr != nil {
		return summary, rawID, false, nil
	}
	return summary, rawID, true, nil
}

func decodePackageSearch(ctx context.Context, body []byte, reqLimit, reqOffset int, reqGroup string) (*int, []DatasetSummary, []string, error) {
	resultRaw, err := decodeCKANEnvelope(ctx, body, "package_search", streamLimits{
		namedArrayKey:    "results",
		maxNamedArray:    maxPackageSearchRows,
		maxNestedArray:   maxNestedArrayElements,
		maxTotalElements: maxTotalElements,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	if len(resultRaw) == 0 || resultRaw[0] != '{' {
		return nil, nil, nil, &UpstreamError{Message: "CNMCData package_search result is not a JSON object"}
	}

	var (
		totalCount *int
		hasResults bool
		resultsRaw json.RawMessage
	)
	if err := decodeExactObject(resultRaw, packageSearchResultKnownKeys, func(key string, val json.RawMessage) error {
		var err error
		switch key {
		case "count":
			totalCount, err = decodeOptionalIntField(val, key)
		case "results":
			hasResults = true
			resultsRaw = val
		}
		return err
	}); err != nil {
		return nil, nil, nil, &UpstreamError{Message: boundedErrorText("CNMCData package_search result invalid: " + err.Error())}
	}
	resTrim := trimJSONWhitespace(resultsRaw)
	if !hasResults || len(resTrim) == 0 || resTrim[0] != '[' {
		return nil, nil, nil, &UpstreamError{Message: "CNMCData package_search missing results array"}
	}

	datasets := []DatasetSummary{}
	var warnings []string
	rawCount := 0
	unusable := 0
	idx := 0
	_, iterErr := iterJSONArray(resTrim, func(itemRaw json.RawMessage) error {
		if ctx != nil && idx&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		idx++
		rawCount++
		if reqLimit > 0 && rawCount > reqLimit {
			return &UpstreamError{Message: fmt.Sprintf("CNMCData package_search returned more datasets than requested limit %d", reqLimit)}
		}
		meta, ok, derr := decodeDatasetObject(itemRaw)
		if derr != nil {
			return &UpstreamError{Message: boundedErrorText("CNMCData package_search dataset invalid: " + derr.Error())}
		}
		if !ok {
			unusable++
			return nil
		}
		if reqGroup != "" && meta.groupsProvided {
			matched := false
			for _, g := range meta.summary.Groups {
				if g == reqGroup {
					matched = true
					break
				}
			}
			if !matched {
				return &UpstreamError{Message: "CNMCData package_search returned a dataset whose groups do not include the requested group"}
			}
		}
		datasets = append(datasets, meta.summary)
		warnings = append(warnings, meta.warnings...)
		return nil
	})
	if iterErr != nil {
		return nil, nil, nil, iterErr
	}
	if totalCount != nil {
		if *totalCount < 0 {
			return nil, nil, nil, &UpstreamError{Message: "CNMCData package_search returned negative count"}
		}
		if rawCount > 0 && int64(reqOffset)+int64(rawCount) > int64(*totalCount) {
			return nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData package_search count (%d) is inconsistent with offset (%d) + returned results (%d)", *totalCount, reqOffset, rawCount)}
		}
	}
	if rawCount > 0 && len(datasets) == 0 {
		return nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData package_search returned %d unusable dataset entries", unusable)}
	}
	if unusable > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d unusable upstream dataset entries missing both name and id", unusable))
	}
	return totalCount, datasets, warnings, nil
}

func decodePackageShow(ctx context.Context, body []byte, requestedID string) (DatasetSummary, []string, error) {
	resultRaw, err := decodeCKANEnvelope(ctx, body, "package_show", streamLimits{
		maxNestedArray:   maxNestedArrayElements,
		maxTotalElements: maxTotalElements,
	})
	if err != nil {
		return DatasetSummary{}, nil, err
	}
	if len(resultRaw) == 0 || resultRaw[0] != '{' {
		return DatasetSummary{}, nil, &UpstreamError{Message: "CNMCData package_show result is not a JSON object"}
	}
	meta, ok, err := decodeDatasetObject(resultRaw)
	if err != nil {
		return DatasetSummary{}, nil, &UpstreamError{Message: boundedErrorText("CNMCData package_show dataset invalid: " + err.Error())}
	}
	if !ok {
		return DatasetSummary{}, nil, &UpstreamError{Message: "CNMCData package_show returned dataset missing both name and id"}
	}
	if meta.summary.Name != requestedID && meta.summary.ID != requestedID {
		return DatasetSummary{}, nil, &UpstreamError{Message: "CNMCData package_show returned a dataset whose id and name do not match the requested identifier"}
	}
	return meta.summary, meta.warnings, nil
}

func decodeDatastoreSearch(ctx context.Context, body []byte, req QueryResourceOptions, effSort string) (
	total *int, totalEst *bool, fields []DatastoreField, records []map[string]any, verifiedEchoes []string, warnings []string, err error,
) {
	resultRaw, err := decodeCKANEnvelope(ctx, body, "datastore_search", streamLimits{
		namedArrayKey:    "records",
		maxNamedArray:    maxDatastoreRows,
		maxNestedArray:   maxNestedArrayElements,
		maxTotalElements: maxTotalElements,
	})
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	if len(resultRaw) == 0 || resultRaw[0] != '{' {
		return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search result is not a JSON object"}
	}

	var (
		respResID     *string
		hasLimit      bool
		echoLimit     *int
		hasOffset     bool
		echoOffset    *int
		hasQ          bool
		echoQ         *string
		hasSort       bool
		echoSort      *string
		hasFilters    bool
		echoFilterRaw json.RawMessage
		hasRecords    bool
		recordsRaw    json.RawMessage
		fieldsRaw     json.RawMessage
	)
	if err := decodeExactObject(resultRaw, datastoreResultKnownKeys, func(key string, val json.RawMessage) error {
		var derr error
		switch key {
		case "resource_id":
			respResID, derr = decodeOptionalStringField(val, key)
		case "total":
			total, derr = decodeOptionalIntField(val, key)
		case "total_was_estimated":
			totalEst, derr = decodeOptionalBoolField(val, key)
		case "limit":
			hasLimit = true
			if isJSONNull(val) {
				return errors.New("null limit field")
			}
			echoLimit, derr = decodeOptionalIntField(val, key)
		case "offset":
			hasOffset = true
			if isJSONNull(val) {
				return errors.New("null offset field")
			}
			echoOffset, derr = decodeOptionalIntField(val, key)
		case "q":
			hasQ = true
			echoQ, derr = decodeOptionalStringField(val, key)
		case "sort":
			hasSort = true
			echoSort, derr = decodeOptionalStringField(val, key)
		case "filters":
			hasFilters = true
			echoFilterRaw = val
		case "fields":
			if !isJSONNull(val) {
				fieldsRaw = val
			}
		case "records":
			hasRecords = true
			recordsRaw = val
		}
		return derr
	}); err != nil {
		return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: boundedErrorText("CNMCData datastore_search result invalid: " + err.Error())}
	}

	// Strict exact resource_id verification: missing, null, blank, padded, or mismatched is rejected.
	if respResID == nil || *respResID != req.ResourceID {
		return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search missing or mismatched resource_id"}
	}
	verifiedEchoes = append(verifiedEchoes, "resource_id")

	// Verify provided canonical echoes against normalized request without inventing confirmation for omitted defaults.
	if hasLimit {
		if echoLimit == nil || *echoLimit != req.Limit {
			return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search echoed limit does not match requested limit"}
		}
		verifiedEchoes = append(verifiedEchoes, "limit")
	}
	if hasOffset {
		if echoOffset == nil || *echoOffset != req.Offset {
			return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search echoed offset does not match requested offset"}
		}
		verifiedEchoes = append(verifiedEchoes, "offset")
	}
	if hasQ {
		if echoQ == nil {
			if req.Query != "" {
				return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search echoed null q contradicting requested query"}
			}
		} else {
			if *echoQ != req.Query {
				return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search echoed q does not match requested query"}
			}
			verifiedEchoes = append(verifiedEchoes, "q")
		}
	}
	if hasSort {
		if echoSort == nil {
			if effSort != "" {
				return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search echoed null sort contradicting requested sort"}
			}
		} else {
			if !sameCanonicalSortEcho(*echoSort, effSort) {
				return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search echoed sort does not match effective sort"}
			}
			verifiedEchoes = append(verifiedEchoes, "sort")
		}
	}
	if hasFilters {
		if isJSONNull(echoFilterRaw) {
			if len(req.Filters) > 0 {
				return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search echoed null filters contradicting requested filters"}
			}
		} else {
			if err := verifyEchoedFilters(echoFilterRaw, req.Filters); err != nil {
				return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search echoed filters do not match requested filters"}
			}
			verifiedEchoes = append(verifiedEchoes, "filters")
		}
	}
	sort.Strings(verifiedEchoes)

	recTrim := trimJSONWhitespace(recordsRaw)
	if !hasRecords || len(recTrim) == 0 || recTrim[0] != '[' {
		return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search missing records array"}
	}

	fields = []DatastoreField{}
	declaredFieldSet := map[string]bool{}
	if len(fieldsRaw) > 0 {
		ft := trimJSONWhitespace(fieldsRaw)
		if len(ft) == 0 || ft[0] != '[' {
			return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search returned invalid fields array"}
		}
		seenTrimmedFields := map[string]bool{}
		blankFields := 0
		paddedFields := 0
		fieldCount := 0
		_, ferr := iterJSONArray(ft, func(fr json.RawMessage) error {
			fieldCount++
			if fieldCount > maxDatastoreFields {
				return &UpstreamError{Message: fmt.Sprintf("CNMCData datastore_search exceeded %d-field safety limit", maxDatastoreFields)}
			}
			f, rawID, ok, derr := decodeDatastoreField(fr)
			if derr != nil {
				return &UpstreamError{Message: boundedErrorText("CNMCData datastore_search field invalid: " + derr.Error())}
			}
			if !ok {
				blankFields++
				return nil
			}
			normID := strings.TrimSpace(rawID)
			if seenTrimmedFields[normID] {
				return &UpstreamError{Message: "CNMCData datastore_search returned duplicate or colliding field id"}
			}
			seenTrimmedFields[normID] = true
			if rawID != normID {
				paddedFields++
			}
			fields = append(fields, f)
			declaredFieldSet[f.ID] = true
			return nil
		})
		if ferr != nil {
			return nil, nil, nil, nil, nil, nil, ferr
		}
		if blankFields > 0 {
			warnings = append(warnings, fmt.Sprintf("skipped %d datastore field declaration(s) with blank id", blankFields))
		}
		if paddedFields > 0 {
			warnings = append(warnings, fmt.Sprintf("%d datastore field declaration(s) contained leading or trailing whitespace", paddedFields))
		}
	}

	records = []map[string]any{}
	rawRecordCount := 0
	undeclaredKeys := false
	dupRowIDs := false
	seenRowIDs := map[string]bool{}
	idx := 0
	_, rerr := iterJSONArray(recTrim, func(rr json.RawMessage) error {
		if ctx != nil && idx&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		idx++
		rawRecordCount++
		if req.Limit > 0 && rawRecordCount > req.Limit {
			return &UpstreamError{Message: fmt.Sprintf("CNMCData datastore_search returned more records than requested limit %d", req.Limit)}
		}
		rec, derr := decodeDatastoreRecord(rr)
		if derr != nil {
			return &UpstreamError{Message: boundedErrorText("CNMCData datastore_search record invalid: " + derr.Error())}
		}
		if len(declaredFieldSet) > 0 && !undeclaredKeys {
			for k := range rec {
				if !declaredFieldSet[k] {
					undeclaredKeys = true
					break
				}
			}
		}
		if rawIDVal, hasID := rec["_id"]; hasID && rawIDVal != nil {
			idKey := fmt.Sprintf("%T:%v", rawIDVal, rawIDVal)
			if seenRowIDs[idKey] {
				dupRowIDs = true
			} else {
				seenRowIDs[idKey] = true
			}
		}
		records = append(records, rec)
		return nil
	})
	if rerr != nil {
		return nil, nil, nil, nil, nil, nil, rerr
	}

	if total != nil {
		if *total < 0 {
			return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search returned negative total"}
		}
		isEstimated := totalEst != nil && *totalEst
		if !isEstimated && rawRecordCount > 0 {
			if int64(req.Offset)+int64(rawRecordCount) > int64(*total) {
				return nil, nil, nil, nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData datastore_search total (%d) is inconsistent with offset (%d) + returned records (%d)", *total, req.Offset, rawRecordCount)}
			}
		}
	}

	if undeclaredKeys {
		warnings = append(warnings, "some record keys are not declared in fields metadata")
	}
	if dupRowIDs {
		warnings = append(warnings, "upstream returned duplicate _id values within the same page")
	}

	return total, totalEst, fields, records, verifiedEchoes, warnings, nil
}

func sameCanonicalSortEcho(echoed, expected string) bool {
	if expected == "" {
		return strings.TrimSpace(echoed) == ""
	}
	normClause := func(s string) string {
		parts := strings.Split(s, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			fields := strings.Fields(strings.TrimSpace(p))
			if len(fields) == 0 {
				return ""
			}
			out = append(out, strings.Join(fields, " "))
		}
		return strings.Join(out, ",")
	}
	return normClause(echoed) == normClause(expected)
}

func verifyEchoedFilters(raw json.RawMessage, reqFilters map[string]any) error {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || t[0] != '{' {
		return errors.New("echoed filters is not an object")
	}
	echoed := map[string]json.RawMessage{}
	i := skipJSONWS(t, 1)
	if i < len(t) && t[i] != '}' {
		for i < len(t) {
			if t[i] != '"' {
				return errors.New("invalid filter key")
			}
			keyEnd, hasEsc, err := scanJSONString(t, i)
			if err != nil {
				return err
			}
			var key string
			if !hasEsc {
				key = string(t[i+1 : keyEnd-1])
			} else {
				if err := json.Unmarshal(t[i:keyEnd], &key); err != nil {
					return err
				}
			}
			i = skipJSONWS(t, keyEnd)
			if i >= len(t) || t[i] != ':' {
				return errors.New("malformed filter object")
			}
			i = skipJSONWS(t, i+1)
			valEnd, err := scanJSONValueEnd(t, i)
			if err != nil {
				return err
			}
			echoed[key] = trimJSONWhitespace(t[i:valEnd])
			i = skipJSONWS(t, valEnd)
			if i >= len(t) {
				return errors.New("unterminated filter object")
			}
			if t[i] == '}' {
				break
			}
			if t[i] != ',' {
				return errors.New("malformed filter object")
			}
			i = skipJSONWS(t, i+1)
		}
	}
	if len(echoed) != len(reqFilters) {
		return errors.New("filter key count mismatch")
	}
	for k, wantVal := range reqFilters {
		gotRaw, ok := echoed[k]
		if !ok {
			return errors.New("missing filter key")
		}
		if !filterScalarEquals(wantVal, gotRaw) {
			return errors.New("filter value mismatch")
		}
	}
	return nil
}

func filterScalarEquals(want any, gotRaw json.RawMessage) bool {
	if len(gotRaw) == 0 {
		return false
	}
	switch w := want.(type) {
	case string:
		if gotRaw[0] != '"' {
			return false
		}
		var gs string
		return json.Unmarshal(gotRaw, &gs) == nil && gs == w
	case bool:
		if w {
			return bytes.Equal(gotRaw, []byte("true"))
		}
		return bytes.Equal(gotRaw, []byte("false"))
	case int64:
		gotRat, ok := parseJSONNumberRat(gotRaw)
		if !ok {
			return false
		}
		return gotRat.Cmp(new(big.Rat).SetInt64(w)) == 0
	case json.Number:
		wantRat, ok1 := parseJSONNumberRat([]byte(w.String()))
		gotRat, ok2 := parseJSONNumberRat(gotRaw)
		if !ok1 || !ok2 {
			return false
		}
		return wantRat.Cmp(gotRat) == 0
	case float64:
		gotRat, ok := parseJSONNumberRat(gotRaw)
		if !ok {
			return false
		}
		wantRat, ok2 := new(big.Rat).SetString(strconv.FormatFloat(w, 'g', -1, 64))
		return ok2 && wantRat.Cmp(gotRat) == 0
	default:
		return false
	}
}

func parseJSONNumberRat(b []byte) (*big.Rat, bool) {
	if len(b) == 0 || (b[0] != '-' && (b[0] < '0' || b[0] > '9')) {
		return nil, false
	}
	if !isStrictJSONNumber(b) || len(b) > maxNumberTokenBytes {
		return nil, false
	}
	rat, _, err := ParseBoundedJSONDecimal(b)
	if err != nil {
		return nil, false
	}
	return rat, true
}

func decodeDatastoreField(raw json.RawMessage) (DatastoreField, string, bool, error) {
	var (
		id, typ *string
		infoRaw json.RawMessage
	)
	err := decodeExactObject(raw, datastoreFieldKnownKeys, func(key string, val json.RawMessage) error {
		var derr error
		switch key {
		case "id":
			id, derr = decodeOptionalStringField(val, key)
		case "type":
			typ, derr = decodeOptionalStringField(val, key)
		case "info":
			if !isJSONNull(val) {
				infoRaw = val
			}
		}
		return derr
	})
	if err != nil {
		return DatastoreField{}, "", false, err
	}
	rawID := ""
	if id != nil {
		rawID = *id
	}
	fid := strings.TrimSpace(rawID)
	if fid == "" {
		return DatastoreField{}, rawID, false, nil
	}
	var label, desc, notes string
	if len(infoRaw) > 0 {
		it := trimJSONWhitespace(infoRaw)
		if len(it) > 0 && it[0] == '{' {
			if err := decodeExactObject(it, datastoreFieldInfoKnownKeys, func(key string, val json.RawMessage) error {
				s, derr := decodeOptionalStringField(val, key)
				if derr != nil {
					return derr
				}
				switch key {
				case "label":
					label = trimStringPtr(s)
				case "description":
					desc = trimStringPtr(s)
				case "notes":
					notes = trimStringPtr(s)
				}
				return nil
			}); err != nil {
				return DatastoreField{}, rawID, false, err
			}
		}
	}
	return DatastoreField{
		ID:          rawID,
		Type:        trimStringPtr(typ),
		Label:       label,
		Description: desc,
		Notes:       notes,
	}, rawID, true, nil
}

func decodeDatastoreRecord(raw json.RawMessage) (map[string]any, error) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || t[0] != '{' {
		return nil, errors.New("record is not a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(t))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, errors.New("malformed record object")
	}
	if m == nil {
		return nil, errors.New("record is null")
	}
	return m, nil
}

func decodeGroupList(ctx context.Context, body []byte) (int, []GroupSummary, []string, error) {
	resultRaw, err := decodeCKANEnvelope(ctx, body, "group_list", streamLimits{
		namedArrayKey:    "result",
		maxNamedArray:    maxGroupRows,
		maxNestedArray:   maxNestedArrayElements,
		maxTotalElements: maxTotalElements,
	})
	if err != nil {
		return 0, nil, nil, err
	}
	if len(resultRaw) == 0 || resultRaw[0] != '[' {
		return 0, nil, nil, &UpstreamError{Message: "CNMCData group_list result is not a JSON array"}
	}

	groups := []GroupSummary{}
	rawCount := 0
	unusable := 0
	idx := 0
	_, iterErr := iterJSONArray(resultRaw, func(itemRaw json.RawMessage) error {
		if ctx != nil && idx&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		idx++
		rawCount++
		if rawCount > maxGroupRows {
			return &UpstreamError{Message: fmt.Sprintf("CNMCData group_list exceeded %d-row safety limit", maxGroupRows)}
		}
		var (
			id, name, title, disp, desc, state, created *string
			pkgCount                                    *int
		)
		if err := decodeExactObject(itemRaw, groupKnownKeys, func(key string, val json.RawMessage) error {
			var derr error
			switch key {
			case "id":
				id, derr = decodeOptionalStringField(val, key)
			case "name":
				name, derr = decodeOptionalStringField(val, key)
			case "title":
				title, derr = decodeOptionalStringField(val, key)
			case "display_name":
				disp, derr = decodeOptionalStringField(val, key)
			case "description":
				desc, derr = decodeOptionalStringField(val, key)
			case "package_count":
				pkgCount, derr = decodeOptionalIntField(val, key)
			case "state":
				state, derr = decodeOptionalStringField(val, key)
			case "created":
				created, derr = decodeOptionalStringField(val, key)
			}
			return derr
		}); err != nil {
			return &UpstreamError{Message: boundedErrorText("CNMCData group_list item invalid: " + err.Error())}
		}
		gName := trimStringPtr(name)
		if gName == "" {
			unusable++
			return nil
		}
		if pkgCount != nil && *pkgCount < 0 {
			return &UpstreamError{Message: "CNMCData group_list returned negative package_count"}
		}
		groups = append(groups, GroupSummary{
			ID:           trimStringPtr(id),
			Name:         gName,
			Title:        trimStringPtr(title),
			DisplayName:  trimStringPtr(disp),
			Description:  trimStringPtr(desc),
			PackageCount: pkgCount,
			State:        trimStringPtr(state),
			Created:      trimStringPtr(created),
		})
		return nil
	})
	if iterErr != nil {
		return 0, nil, nil, iterErr
	}
	if rawCount > 0 && len(groups) == 0 {
		return 0, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData group_list returned %d unusable group rows", unusable)}
	}
	var warnings []string
	if unusable > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d unusable upstream group rows missing name", unusable))
	}
	return rawCount, groups, warnings, nil
}

func decodePackageList(ctx context.Context, body []byte) ([]string, error) {
	resultRaw, err := decodeCKANEnvelope(ctx, body, "package_list", streamLimits{
		namedArrayKey:    "result",
		maxNamedArray:    maxPackageListRows,
		maxNestedArray:   maxNestedArrayElements,
		maxTotalElements: maxTotalElements,
	})
	if err != nil {
		return nil, err
	}
	if len(resultRaw) == 0 || resultRaw[0] != '[' {
		return nil, &UpstreamError{Message: "CNMCData package_list result is not a JSON array"}
	}
	items := []string{}
	seen := map[string]bool{}
	rawCount := 0
	_, iterErr := iterJSONArray(resultRaw, func(elem json.RawMessage) error {
		rawCount++
		if rawCount > maxPackageListRows {
			return &UpstreamError{Message: fmt.Sprintf("CNMCData package_list exceeded %d-item safety limit", maxPackageListRows)}
		}
		t := trimJSONWhitespace(elem)
		if len(t) == 0 || t[0] != '"' {
			return &UpstreamError{Message: "CNMCData package_list returned non-string dataset identifier"}
		}
		var s string
		if err := json.Unmarshal(t, &s); err != nil {
			return &UpstreamError{Message: "CNMCData package_list returned malformed dataset identifier"}
		}
		if _, verr := ValidateDatasetID(s); verr != nil {
			return &UpstreamError{Message: "CNMCData package_list returned invalid dataset identifier"}
		}
		if seen[s] {
			return &UpstreamError{Message: "CNMCData package_list returned duplicate dataset identifier"}
		}
		seen[s] = true
		items = append(items, s)
		return nil
	})
	if iterErr != nil {
		return nil, iterErr
	}
	return items, nil
}
