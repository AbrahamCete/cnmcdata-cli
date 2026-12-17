package ckan

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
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
	maxDecodeErrLen        = 240
	maxRedactedTypeLen     = 64
)

type streamLimits struct {
	maxRootArray     int
	namedArrayKey    string
	maxNamedArray    int
	maxNestedArray   int
	maxTotalElements int
}

// validateUpstreamJSONWithLimits performs single-pass streaming validation BEFORE any typed
// slice/struct allocation: enforces bounded nesting depth, per-object key caps, duplicate-key
// rejection (without leaking raw key strings), per-array & total element caps, and cancellation.
func validateUpstreamJSONWithLimits(ctx context.Context, raw []byte, lim streamLimits) error {
	if lim.maxNestedArray <= 0 {
		lim.maxNestedArray = maxNestedArrayElements
	}
	if lim.maxTotalElements <= 0 {
		lim.maxTotalElements = maxTotalElements
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	type frame struct {
		kind        byte
		expectKey   bool
		seenKeys    map[string]struct{}
		pendingKey  string
		elemCount   int
		elemLimit   int
		limitReason string
	}
	var stack []frame
	sawRoot := false
	totalElems := 0
	tokensSeen := 0

	for {
		if ctx != nil && tokensSeen&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			if !sawRoot || len(stack) != 0 {
				return errors.New("truncated JSON payload")
			}
			return nil
		}
		if err != nil {
			return errors.New("malformed JSON syntax")
		}
		if sawRoot && len(stack) == 0 {
			return errors.New("unexpected trailing JSON tokens")
		}
		tokensSeen++

		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{':
				if len(stack) >= maxUpstreamJSONDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				if len(stack) > 0 && stack[len(stack)-1].kind == '[' {
					arr := &stack[len(stack)-1]
					arr.elemCount++
					totalElems++
					if arr.elemLimit > 0 && arr.elemCount > arr.elemLimit {
						return errors.New(arr.limitReason)
					}
					if totalElems > lim.maxTotalElements {
						return errors.New("JSON total element safety limit exceeded")
					}
				}
				sawRoot = true
				stack = append(stack, frame{
					kind:      '{',
					expectKey: true,
					seenKeys:  make(map[string]struct{}),
				})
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
				} else if len(stack) > 0 && stack[len(stack)-1].kind == '[' {
					arr := &stack[len(stack)-1]
					arr.elemCount++
					totalElems++
					if arr.elemLimit > 0 && arr.elemCount > arr.elemLimit {
						return errors.New(arr.limitReason)
					}
					if totalElems > lim.maxTotalElements {
						return errors.New("JSON total element safety limit exceeded")
					}
				}
				sawRoot = true
				stack = append(stack, frame{
					kind:        '[',
					elemLimit:   elemLimit,
					limitReason: limitReason,
				})
			case '}':
				if len(stack) == 0 || stack[len(stack)-1].kind != '{' {
					return errors.New("mismatched closing brace")
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
					stack[len(stack)-1].expectKey = true
					stack[len(stack)-1].pendingKey = ""
				}
			case ']':
				if len(stack) == 0 || stack[len(stack)-1].kind != '[' {
					return errors.New("mismatched closing bracket")
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
					stack[len(stack)-1].expectKey = true
					stack[len(stack)-1].pendingKey = ""
				}
			default:
				return errors.New("unexpected JSON delimiter")
			}
			continue
		}

		sawRoot = true
		if len(stack) > 0 {
			top := &stack[len(stack)-1]
			if top.kind == '{' {
				if top.expectKey {
					key, ok := tok.(string)
					if !ok {
						return errors.New("expected string object key")
					}
					if _, dup := top.seenKeys[key]; dup {
						return fmt.Errorf("duplicate object key at depth %d", len(stack))
					}
					if len(top.seenKeys) >= maxObjectKeys {
						return errors.New("JSON object exceeded key safety limit")
					}
					top.seenKeys[key] = struct{}{}
					top.pendingKey = key
					top.expectKey = false
				} else {
					top.expectKey = true
					top.pendingKey = ""
				}
			} else if top.kind == '[' {
				top.elemCount++
				totalElems++
				if top.elemLimit > 0 && top.elemCount > top.elemLimit {
					return errors.New(top.limitReason)
				}
				if totalElems > lim.maxTotalElements {
					return errors.New("JSON total element safety limit exceeded")
				}
			}
		}
	}
}

func boundedErrorText(msg string) string {
	if len(msg) <= maxDecodeErrLen {
		return msg
	}
	return msg[:maxDecodeErrLen]
}

// decodeExactObject decodes a JSON object strictly matching known canonical keys by exact case,
// rejecting case-insensitive aliases of any known key while ignoring unrelated extension fields.
func decodeExactObject(raw json.RawMessage, knownLower map[string]string, handle func(key string, val json.RawMessage) error) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("expected JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return errors.New("malformed JSON object")
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return errors.New("expected JSON object")
	}
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return errors.New("malformed JSON object key")
		}
		key, ok := keyTok.(string)
		if !ok {
			return errors.New("expected string object key")
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return errors.New("malformed JSON object value")
		}
		if canon, isKnown := knownLower[strings.ToLower(key)]; isKnown {
			if key != canon {
				return fmt.Errorf("ambiguous case-alias field for %s", canon)
			}
			if err := handle(canon, val); err != nil {
				return err
			}
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return errors.New("malformed JSON object")
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return errors.New("unterminated JSON object")
	}
	return nil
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

// sanitizeRedactedCKANType extracts a safe printable ASCII CKAN __type label for diagnostics,
// never leaking raw URLs, HTML, or arbitrary upstream payloads.
func sanitizeRedactedCKANType(raw string) string {
	t := strings.TrimSpace(raw)
	if t == "" {
		return ""
	}
	var b strings.Builder
	for i := 0; i < len(t) && b.Len() < maxRedactedTypeLen; i++ {
		c := t[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == ' ' || c == '_' || c == '-' {
			b.WriteByte(c)
		}
	}
	return strings.TrimSpace(b.String())
}

// inspectCKANErrorBody inspects a non-200 or success=false CKAN JSON error envelope and returns
// either *NotFoundError (when error.__type == "Not Found Error") or *UpstreamError with redacted text.
func inspectCKANErrorBody(action string, statusCode int, body []byte) error {
	trimmed := trimJSONWhitespace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) || HasUnpairedSurrogateEscape(trimmed) {
		if statusCode == 404 {
			return &NotFoundError{Message: fmt.Sprintf("CNMCData %s resource not found (HTTP 404)", action)}
		}
		return &UpstreamError{StatusCode: statusCode, Message: fmt.Sprintf("CNMCData %s returned HTTP %d", action, statusCode)}
	}
	if err := validateUpstreamJSONWithLimits(context.Background(), trimmed, streamLimits{
		maxNestedArray:   200,
		maxTotalElements: 2000,
	}); err != nil {
		if statusCode == 404 {
			return &NotFoundError{Message: fmt.Sprintf("CNMCData %s resource not found (HTTP 404)", action)}
		}
		return &UpstreamError{StatusCode: statusCode, Message: fmt.Sprintf("CNMCData %s returned HTTP %d", action, statusCode)}
	}

	var errRaw json.RawMessage
	var hasErr bool
	_ = decodeExactObject(trimmed, ckanEnvelopeKnownKeys, func(key string, val json.RawMessage) error {
		if key == "error" && !isJSONNull(val) {
			hasErr = true
			errRaw = val
		}
		return nil
	})
	errType := ""
	if hasErr {
		et := trimJSONWhitespace(errRaw)
		if len(et) > 0 && et[0] == '{' {
			_ = decodeExactObject(et, ckanErrorKnownKeys, func(key string, val json.RawMessage) error {
				if key == "__type" {
					if s, err := decodeOptionalStringField(val, "__type"); err == nil && s != nil {
						errType = strings.TrimSpace(*s)
					}
				}
				return nil
			})
		}
	}
	if errType == "Not Found Error" || statusCode == 404 {
		return &NotFoundError{Message: fmt.Sprintf("CNMCData %s resource not found", action)}
	}
	safeType := sanitizeRedactedCKANType(errType)
	if safeType != "" {
		return &UpstreamError{
			StatusCode: statusCode,
			Message:    fmt.Sprintf("CNMCData %s failed (CKAN %s)", action, safeType),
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

// decodeCKANEnvelope performs single-pass streaming JSON validation and verifies the CKAN
// {success: true, result: ...} contract. Maps success=false cleanly to *NotFoundError or *UpstreamError.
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
		if hasErrObj {
			return nil, inspectCKANErrorBody(action, 200, body)
		}
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData %s reported success=false", action)}
	}
	if !hasResult || isJSONNull(resultRaw) {
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData %s response missing result payload", action)}
	}
	_ = errObjRaw
	return trimJSONWhitespace(resultRaw), nil
}

func decodeDatasetObject(raw json.RawMessage) (DatasetSummary, bool, error) {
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
		tagsRaw      json.RawMessage
		resourcesRaw json.RawMessage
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
			}
		case "tags":
			if !isJSONNull(val) {
				tagsRaw = val
			}
		case "resources":
			if !isJSONNull(val) {
				resourcesRaw = val
			}
		}
		return err
	})
	if err != nil {
		return DatasetSummary{}, false, err
	}

	dsName := trimStringPtr(name)
	dsID := trimStringPtr(id)
	if dsName == "" && dsID == "" {
		return DatasetSummary{}, false, nil
	}
	if numResources != nil && *numResources < 0 {
		return DatasetSummary{}, false, errors.New("negative num_resources")
	}
	if numTags != nil && *numTags < 0 {
		return DatasetSummary{}, false, errors.New("negative num_tags")
	}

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
			return DatasetSummary{}, false, err
		}
	}

	var coveragePeriod, updateFreq, updateNote, catalogModDate string
	if len(extrasRaw) > 0 {
		et := trimJSONWhitespace(extrasRaw)
		if len(et) == 0 || et[0] != '[' {
			return DatasetSummary{}, false, errors.New("invalid extras array")
		}
		var rawExtras []json.RawMessage
		if err := json.Unmarshal(et, &rawExtras); err != nil {
			return DatasetSummary{}, false, errors.New("invalid extras array")
		}
		for _, er := range rawExtras {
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
				return DatasetSummary{}, false, err
			}
			switch trimStringPtr(kStr) {
			case "periodo":
				coveragePeriod = trimStringPtr(vStr)
			case "frecuenciaActualizacion":
				updateFreq = trimStringPtr(vStr)
			case "novedad":
				updateNote = trimStringPtr(vStr)
			case "modified":
				catalogModDate = trimStringPtr(vStr)
			}
		}
	}

	var groups []string
	if len(groupsRaw) > 0 {
		gt := trimJSONWhitespace(groupsRaw)
		if len(gt) == 0 || gt[0] != '[' {
			return DatasetSummary{}, false, errors.New("invalid groups array")
		}
		var rawGroups []json.RawMessage
		if err := json.Unmarshal(gt, &rawGroups); err != nil {
			return DatasetSummary{}, false, errors.New("invalid groups array")
		}
		for _, gr := range rawGroups {
			var gName *string
			if err := decodeExactObject(gr, groupRefKnownKeys, func(key string, val json.RawMessage) error {
				if key == "name" {
					var err error
					gName, err = decodeOptionalStringField(val, key)
					return err
				}
				return nil
			}); err != nil {
				return DatasetSummary{}, false, err
			}
			if s := trimStringPtr(gName); s != "" {
				groups = append(groups, s)
			}
		}
	}

	var tags []string
	if len(tagsRaw) > 0 {
		tt := trimJSONWhitespace(tagsRaw)
		if len(tt) == 0 || tt[0] != '[' {
			return DatasetSummary{}, false, errors.New("invalid tags array")
		}
		var rawTags []json.RawMessage
		if err := json.Unmarshal(tt, &rawTags); err != nil {
			return DatasetSummary{}, false, errors.New("invalid tags array")
		}
		for _, tr := range rawTags {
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
				return DatasetSummary{}, false, err
			}
			label := trimStringPtr(tDisp)
			if label == "" {
				label = trimStringPtr(tName)
			}
			if label != "" {
				tags = append(tags, label)
			}
		}
	}

	var resources []ResourceSummary
	var datastoreIDs []string
	if len(resourcesRaw) > 0 {
		rt := trimJSONWhitespace(resourcesRaw)
		if len(rt) == 0 || rt[0] != '[' {
			return DatasetSummary{}, false, errors.New("invalid resources array")
		}
		var rawRes []json.RawMessage
		if err := json.Unmarshal(rt, &rawRes); err != nil {
			return DatasetSummary{}, false, errors.New("invalid resources array")
		}
		for _, rr := range rawRes {
			resSummary, ok, err := decodeResourceObject(rr)
			if err != nil {
				return DatasetSummary{}, false, err
			}
			if !ok {
				continue
			}
			resources = append(resources, resSummary)
			if resSummary.DatastoreActive != nil && *resSummary.DatastoreActive {
				datastoreIDs = append(datastoreIDs, resSummary.ID)
			}
		}
	}

	return DatasetSummary{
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
	}, true, nil
}

func decodeResourceObject(raw json.RawMessage) (ResourceSummary, bool, error) {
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
		return ResourceSummary{}, false, err
	}
	rid := trimStringPtr(id)
	if rid == "" {
		return ResourceSummary{}, false, nil
	}
	if size != nil && *size < 0 {
		return ResourceSummary{}, false, errors.New("negative resource size")
	}
	return ResourceSummary{
		ID:               rid,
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
	}, true, nil
}

func decodePackageSearch(ctx context.Context, body []byte, reqLimit int) (*int, []DatasetSummary, []string, error) {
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

	var rawItems []json.RawMessage
	if err := json.Unmarshal(resTrim, &rawItems); err != nil {
		return nil, nil, nil, &UpstreamError{Message: "CNMCData package_search returned invalid results array"}
	}
	if reqLimit > 0 && len(rawItems) > reqLimit {
		return nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData package_search returned %d datasets exceeding requested limit %d", len(rawItems), reqLimit)}
	}
	if totalCount != nil {
		if *totalCount < 0 {
			return nil, nil, nil, &UpstreamError{Message: "CNMCData package_search returned negative count"}
		}
		if *totalCount < len(rawItems) {
			return nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData package_search count (%d) is smaller than returned results (%d)", *totalCount, len(rawItems))}
		}
	}

	datasets := make([]DatasetSummary, 0, len(rawItems))
	unusable := 0
	for idx, itemRaw := range rawItems {
		if ctx != nil && idx&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, nil, err
			}
		}
		ds, ok, err := decodeDatasetObject(itemRaw)
		if err != nil {
			return nil, nil, nil, &UpstreamError{Message: boundedErrorText("CNMCData package_search dataset invalid: " + err.Error())}
		}
		if !ok {
			unusable++
			continue
		}
		datasets = append(datasets, ds)
	}
	if len(rawItems) > 0 && len(datasets) == 0 {
		return nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData package_search returned %d unusable dataset entries", unusable)}
	}
	var warnings []string
	if unusable > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d unusable upstream dataset entries missing both name and id", unusable))
	}
	return totalCount, datasets, warnings, nil
}

func decodePackageShow(ctx context.Context, body []byte, requestedID string) (DatasetSummary, error) {
	resultRaw, err := decodeCKANEnvelope(ctx, body, "package_show", streamLimits{
		maxNestedArray:   maxNestedArrayElements,
		maxTotalElements: maxTotalElements,
	})
	if err != nil {
		return DatasetSummary{}, err
	}
	if len(resultRaw) == 0 || resultRaw[0] != '{' {
		return DatasetSummary{}, &UpstreamError{Message: "CNMCData package_show result is not a JSON object"}
	}
	ds, ok, err := decodeDatasetObject(resultRaw)
	if err != nil {
		return DatasetSummary{}, &UpstreamError{Message: boundedErrorText("CNMCData package_show dataset invalid: " + err.Error())}
	}
	if !ok {
		return DatasetSummary{}, &UpstreamError{Message: "CNMCData package_show returned dataset missing both name and id"}
	}
	if ds.Name != requestedID && ds.ID != requestedID {
		return DatasetSummary{}, &UpstreamError{Message: "CNMCData package_show returned a dataset whose id and name do not match the requested identifier"}
	}
	return ds, nil
}

func decodeDatastoreSearch(ctx context.Context, body []byte, requestedResourceID string, reqLimit int) (
	total *int, totalEst *bool, fields []DatastoreField, records []map[string]any, warnings []string, err error,
) {
	resultRaw, err := decodeCKANEnvelope(ctx, body, "datastore_search", streamLimits{
		namedArrayKey:    "records",
		maxNamedArray:    maxDatastoreRows,
		maxNestedArray:   maxNestedArrayElements,
		maxTotalElements: maxTotalElements,
	})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	if len(resultRaw) == 0 || resultRaw[0] != '{' {
		return nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search result is not a JSON object"}
	}

	var (
		respResID  *string
		hasRecords bool
		recordsRaw json.RawMessage
		fieldsRaw  json.RawMessage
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
		return nil, nil, nil, nil, nil, &UpstreamError{Message: boundedErrorText("CNMCData datastore_search result invalid: " + err.Error())}
	}

	if rID := trimStringPtr(respResID); rID != "" && rID != requestedResourceID {
		return nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search returned a mismatched resource_id"}
	}

	recTrim := trimJSONWhitespace(recordsRaw)
	if !hasRecords || len(recTrim) == 0 || recTrim[0] != '[' {
		return nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search missing records array"}
	}

	fields = []DatastoreField{}
	if len(fieldsRaw) > 0 {
		ft := trimJSONWhitespace(fieldsRaw)
		if len(ft) == 0 || ft[0] != '[' {
			return nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search returned invalid fields array"}
		}
		var rawFields []json.RawMessage
		if err := json.Unmarshal(ft, &rawFields); err != nil {
			return nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search returned invalid fields array"}
		}
		if len(rawFields) > maxDatastoreFields {
			return nil, nil, nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData datastore_search exceeded %d-field safety limit", maxDatastoreFields)}
		}
		for _, fr := range rawFields {
			f, ok, ferr := decodeDatastoreField(fr)
			if ferr != nil {
				return nil, nil, nil, nil, nil, &UpstreamError{Message: boundedErrorText("CNMCData datastore_search field invalid: " + ferr.Error())}
			}
			if ok {
				fields = append(fields, f)
			}
		}
	}

	var rawRecords []json.RawMessage
	if err := json.Unmarshal(recTrim, &rawRecords); err != nil {
		return nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search returned invalid records array"}
	}
	if reqLimit > 0 && len(rawRecords) > reqLimit {
		return nil, nil, nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData datastore_search returned %d records exceeding requested limit %d", len(rawRecords), reqLimit)}
	}
	if total != nil {
		if *total < 0 {
			return nil, nil, nil, nil, nil, &UpstreamError{Message: "CNMCData datastore_search returned negative total"}
		}
		if *total < len(rawRecords) {
			return nil, nil, nil, nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData datastore_search total (%d) is smaller than returned records (%d)", *total, len(rawRecords))}
		}
	}

	records = make([]map[string]any, 0, len(rawRecords))
	for idx, rr := range rawRecords {
		if ctx != nil && idx&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, nil, nil, nil, err
			}
		}
		rec, rerr := decodeDatastoreRecord(rr)
		if rerr != nil {
			return nil, nil, nil, nil, nil, &UpstreamError{Message: boundedErrorText("CNMCData datastore_search record invalid: " + rerr.Error())}
		}
		records = append(records, rec)
	}
	return total, totalEst, fields, records, warnings, nil
}

func decodeDatastoreField(raw json.RawMessage) (DatastoreField, bool, error) {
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
		return DatastoreField{}, false, err
	}
	fid := trimStringPtr(id)
	if fid == "" {
		return DatastoreField{}, false, nil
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
				return DatastoreField{}, false, err
			}
		}
	}
	return DatastoreField{
		ID:          fid,
		Type:        trimStringPtr(typ),
		Label:       label,
		Description: desc,
		Notes:       notes,
	}, true, nil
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

func decodeGroupList(ctx context.Context, body []byte) ([]GroupSummary, []string, error) {
	resultRaw, err := decodeCKANEnvelope(ctx, body, "group_list", streamLimits{
		namedArrayKey:    "result",
		maxNamedArray:    maxGroupRows,
		maxNestedArray:   maxNestedArrayElements,
		maxTotalElements: maxTotalElements,
	})
	if err != nil {
		return nil, nil, err
	}
	if len(resultRaw) == 0 || resultRaw[0] != '[' {
		return nil, nil, &UpstreamError{Message: "CNMCData group_list result is not a JSON array"}
	}
	var rawItems []json.RawMessage
	if err := json.Unmarshal(resultRaw, &rawItems); err != nil {
		return nil, nil, &UpstreamError{Message: "CNMCData group_list returned invalid array"}
	}
	if len(rawItems) > maxGroupRows {
		return nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData group_list exceeded %d-row safety limit", maxGroupRows)}
	}

	groups := make([]GroupSummary, 0, len(rawItems))
	unusable := 0
	for idx, itemRaw := range rawItems {
		if ctx != nil && idx&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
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
			return nil, nil, &UpstreamError{Message: boundedErrorText("CNMCData group_list item invalid: " + err.Error())}
		}
		gName := trimStringPtr(name)
		if gName == "" {
			unusable++
			continue
		}
		if pkgCount != nil && *pkgCount < 0 {
			return nil, nil, &UpstreamError{Message: "CNMCData group_list returned negative package_count"}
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
	}
	if len(rawItems) > 0 && len(groups) == 0 {
		return nil, nil, &UpstreamError{Message: fmt.Sprintf("CNMCData group_list returned %d unusable group rows", unusable)}
	}
	var warnings []string
	if unusable > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d unusable upstream group rows missing name", unusable))
	}
	return groups, warnings, nil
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
	var items []string
	if err := json.Unmarshal(resultRaw, &items); err != nil {
		return nil, &UpstreamError{Message: "CNMCData package_list returned invalid string array"}
	}
	if len(items) > maxPackageListRows {
		return nil, &UpstreamError{Message: fmt.Sprintf("CNMCData package_list exceeded %d-item safety limit", maxPackageListRows)}
	}
	return items, nil
}
