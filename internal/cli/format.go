package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/AbrahamCete/cnmcdata-cli/internal/ckan"
)

// sanitizeText removes ANSI escape sequences (CSI/OSC/ESC), ASCII/C1 control chars,
// Unicode BiDi overrides/isolates/marks, and Unicode line/paragraph separators.
func sanitizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	runes := []rune(s)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if r == 0x1b {
			if i+1 < len(runes) {
				next := runes[i+1]
				if next == '[' {
					i += 2
					for i < len(runes) && (runes[i] < 0x40 || runes[i] > 0x7e) {
						i++
					}
					continue
				}
				if next == ']' {
					i += 2
					for i < len(runes) {
						if runes[i] == 0x07 {
							break
						}
						if runes[i] == 0x1b && i+1 < len(runes) && runes[i+1] == '\\' {
							i++
							break
						}
						i++
					}
					continue
				}
				i++
			}
			continue
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			if r == '\t' || r == '\n' || r == '\r' {
				b.WriteByte(' ')
			}
			continue
		}
		if r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) ||
			(r >= 0x2066 && r <= 0x2069) ||
			r == 0x2028 || r == 0x2029 {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func writeJSON(ctx context.Context, w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	return writeBytesContext(ctx, w, ckan.EscapeJSONDisplayControls(buf.Bytes()))
}

func fallbackDash(s string) string {
	c := sanitizeText(strings.TrimSpace(s))
	if c == "" {
		return "-"
	}
	return c
}

func formatOptInt(v *int) string {
	if v == nil {
		return "N/D"
	}
	return strconv.Itoa(*v)
}

func formatOptBool(v *bool) string {
	if v == nil {
		return "Unknown"
	}
	if *v {
		return "Yes"
	}
	return "No"
}

func writeSourceLine(buf *bytes.Buffer, src ckan.SourceAttribution) {
	if src.Transport == ckan.TransportLocalLoopbackOverride {
		fmt.Fprintf(buf, "Source: %s (%s) [local loopback override]\n",
			sanitizeText(src.Attribution), sanitizeText(src.License))
		return
	}
	fmt.Fprintf(buf, "Source: %s (%s)\n", sanitizeText(src.Attribution), sanitizeText(src.License))
}

func datasetDatastoreFlagHuman(ds ckan.DatasetSummary) string {
	if len(ds.DatastoreResourceIDs) > 0 {
		return fmt.Sprintf("Yes (%d)", len(ds.DatastoreResourceIDs))
	}
	if ds.NumResources != nil && *ds.NumResources == 0 && len(ds.Resources) == 0 && ds.UnusableResources == 0 {
		return "No"
	}
	if !ds.ResourcesProvided || ds.UnusableResources > 0 {
		return "Unknown"
	}
	if ds.NumResources != nil && *ds.NumResources != len(ds.Resources) {
		return "Unknown"
	}
	for _, r := range ds.Resources {
		if r.DatastoreActive == nil {
			return "Unknown"
		}
		if *r.DatastoreActive {
			return "Yes"
		}
	}
	return "No"
}

func truncate(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	if max <= 1 {
		return string(r[:max])
	}
	return string(r[:max-1]) + "…"
}

func writeWarningsAndNotes(buf *bytes.Buffer, warnings, notes []string) {
	for _, w := range warnings {
		fmt.Fprintf(buf, "Warning: %s\n", sanitizeText(w))
	}
	for _, n := range notes {
		fmt.Fprintf(buf, "Note: %s\n", sanitizeText(n))
	}
}

func renderDatasetsHuman(ctx context.Context, w io.Writer, res *ckan.SearchDatasetsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "CNMCData Datasets (showing %d; total=%s; offset=%d; limit=%d)\n",
		res.Count, formatOptInt(res.Total), res.Offset, res.Limit)
	if len(res.Datasets) == 0 {
		if res.Total != nil && *res.Total == 0 {
			fmt.Fprintln(&buf, "No datasets match the current filters.")
		} else {
			fmt.Fprintln(&buf, "No datasets on this page.")
		}
	} else {
		fmt.Fprintf(&buf, "%-16s  %-10s  %-22s  %-14s  %s\n",
			"NAME", "MODIFIED", "PERIOD", "DATASTORE", "TITLE")
		for _, ds := range res.Datasets {
			mod := ds.MetadataModified
			if len(mod) > 10 {
				mod = mod[:10]
			}
			dsFlag := datasetDatastoreFlagHuman(ds)
			fmt.Fprintf(&buf, "%-16s  %-10s  %-22s  %-14s  %s\n",
				truncate(fallbackDash(ds.Name), 16),
				truncate(fallbackDash(mod), 10),
				truncate(fallbackDash(ds.CoveragePeriod), 22),
				truncate(dsFlag, 14),
				truncate(fallbackDash(ds.Title), 60),
			)
		}
	}
	writeWarningsAndNotes(&buf, res.Warnings, res.Notes)
	writeSourceLine(&buf, res.Source)
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderDatasetHuman(ctx context.Context, w io.Writer, res *ckan.DatasetResult) error {
	ds := res.Dataset
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Dataset: %s (%s)\n", fallbackDash(ds.Title), fallbackDash(ds.Name))
	if ds.ID != "" {
		fmt.Fprintf(&buf, "UUID: %s\n", sanitizeText(ds.ID))
	}
	if ds.OrganizationTitle != "" || ds.OrganizationName != "" {
		org := ds.OrganizationTitle
		if org == "" {
			org = ds.OrganizationName
		}
		fmt.Fprintf(&buf, "Organization: %s\n", sanitizeText(org))
	}
	if len(ds.Groups) > 0 {
		sanitized := make([]string, len(ds.Groups))
		for i, g := range ds.Groups {
			sanitized[i] = sanitizeText(g)
		}
		fmt.Fprintf(&buf, "Groups: %s\n", strings.Join(sanitized, ", "))
	}
	if ds.LicenseID != "" {
		fmt.Fprintf(&buf, "License: %s\n", sanitizeText(ds.LicenseID))
	}
	fmt.Fprintf(&buf, "Metadata modified: %s | Coverage period: %s | Frequency: %s\n",
		fallbackDash(ds.MetadataModified),
		fallbackDash(ds.CoveragePeriod),
		fallbackDash(ds.UpdateFrequency),
	)
	if ds.UpdateNote != "" {
		fmt.Fprintf(&buf, "Update note: %s\n", sanitizeText(ds.UpdateNote))
	}
	if ds.Notes != "" {
		fmt.Fprintf(&buf, "Summary: %s\n", truncate(sanitizeText(ds.Notes), 200))
	}
	if len(ds.Resources) == 0 {
		switch {
		case !ds.ResourcesProvided:
			if ds.NumResources != nil && *ds.NumResources == 0 {
				fmt.Fprintln(&buf, "Resources: none")
			} else if ds.NumResources != nil && *ds.NumResources > 0 {
				fmt.Fprintf(&buf, "Resources: not supplied (num_resources=%d)\n", *ds.NumResources)
			} else {
				fmt.Fprintln(&buf, "Resources: not supplied")
			}
		case ds.UnusableResources > 0:
			fmt.Fprintf(&buf, "Resources: none usable (%d skipped)\n", ds.UnusableResources)
		case ds.NumResources != nil && *ds.NumResources > 0:
			fmt.Fprintf(&buf, "Resources: none returned (num_resources=%d)\n", *ds.NumResources)
		default:
			fmt.Fprintln(&buf, "Resources: none")
		}
	} else {
		if ds.NumResources != nil && *ds.NumResources != len(ds.Resources) {
			fmt.Fprintf(&buf, "\nResources (%d shown; upstream num_resources=%d):\n", len(ds.Resources), *ds.NumResources)
		} else {
			fmt.Fprintf(&buf, "\nResources (%d):\n", len(ds.Resources))
		}
		fmt.Fprintf(&buf, "%-36s  %-8s  %-9s  %s\n", "RESOURCE ID", "FORMAT", "DATASTORE", "NAME")
		for _, r := range ds.Resources {
			fmt.Fprintf(&buf, "%-36s  %-8s  %-9s  %s\n",
				truncate(fallbackDash(r.ID), 36),
				truncate(fallbackDash(r.Format), 8),
				formatOptBool(r.DatastoreActive),
				truncate(fallbackDash(r.Name), 40),
			)
		}
	}
	writeWarningsAndNotes(&buf, res.Warnings, res.Notes)
	writeSourceLine(&buf, res.Source)
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderQueryHuman(ctx context.Context, w io.Writer, res *ckan.QueryResourceResult) error {
	var buf bytes.Buffer
	totalLabel := formatOptInt(res.Total)
	if res.Total != nil && res.TotalWasEstimated != nil && *res.TotalWasEstimated {
		totalLabel = fmt.Sprintf("~%d (estimated)", *res.Total)
	}
	fmt.Fprintf(&buf, "CNMCData Datastore Query — resource %s (showing %d; total=%s; offset=%d; limit=%d)\n",
		sanitizeText(res.ResourceID), res.Count, totalLabel, res.Offset, res.Limit)
	if res.EffectiveSort != "" {
		fmt.Fprintf(&buf, "Effective sort: %s\n", sanitizeText(res.EffectiveSort))
	}
	if len(res.Fields) > 0 {
		names := make([]string, 0, len(res.Fields))
		for _, f := range res.Fields {
			names = append(names, sanitizeText(f.ID))
		}
		fmt.Fprintf(&buf, "Fields (%d): %s\n", len(res.Fields), truncate(strings.Join(names, ", "), 140))
	}
	if len(res.Records) == 0 {
		exactZero := res.Total != nil && *res.Total == 0 && (res.TotalWasEstimated == nil || !*res.TotalWasEstimated)
		if exactZero {
			fmt.Fprintln(&buf, "No records match the current query.")
		} else {
			fmt.Fprintln(&buf, "No records on this page.")
		}
	} else {
		cols := selectDisplayColumns(res.Fields, res.Records, 6)
		for i, col := range cols {
			if i > 0 {
				buf.WriteString("  ")
			}
			fmt.Fprintf(&buf, "%-18s", truncate(sanitizeText(col), 18))
		}
		buf.WriteByte('\n')
		for _, rec := range res.Records {
			for i, col := range cols {
				if i > 0 {
					buf.WriteString("  ")
				}
				fmt.Fprintf(&buf, "%-18s", truncate(formatCellValue(rec[col]), 18))
			}
			buf.WriteByte('\n')
		}
	}
	writeWarningsAndNotes(&buf, res.Warnings, nil)
	writeSourceLine(&buf, res.Source)
	return writeBytesContext(ctx, w, buf.Bytes())
}

func selectDisplayColumns(fields []ckan.DatastoreField, records []map[string]any, maxCols int) []string {
	populated := map[string]bool{}
	for _, rec := range records {
		for k := range rec {
			populated[k] = true
		}
	}

	var cols []string
	seen := map[string]bool{}
	for _, f := range fields {
		if f.ID == "_id" && (len(fields) > 1 || len(populated) > 1) {
			continue
		}
		if len(populated) > 0 && !populated[f.ID] {
			continue
		}
		if !seen[f.ID] {
			cols = append(cols, f.ID)
			seen[f.ID] = true
		}
		if len(cols) >= maxCols {
			return cols
		}
	}
	// Include any populated keys present in records that were not declared in fields.
	if len(cols) < maxCols && len(populated) > 0 {
		extra := make([]string, 0, len(populated))
		for k := range populated {
			if seen[k] || (k == "_id" && len(populated) > 1) {
				continue
			}
			extra = append(extra, k)
		}
		sort.Strings(extra)
		for _, k := range extra {
			cols = append(cols, k)
			seen[k] = true
			if len(cols) >= maxCols {
				return cols
			}
		}
	}
	if len(cols) > 0 {
		return cols
	}
	// Fallback when records have no keys: use declared fields.
	for _, f := range fields {
		if f.ID == "_id" && len(fields) > 1 {
			continue
		}
		cols = append(cols, f.ID)
		if len(cols) >= maxCols {
			return cols
		}
	}
	return cols
}

func formatCellValue(v any) string {
	if v == nil {
		return "-"
	}
	switch t := v.(type) {
	case string:
		return fallbackDash(t)
	case json.Number:
		return sanitizeText(t.String())
	case bool:
		if t {
			return "true"
		}
		return "false"
	default:
		return sanitizeText(fmt.Sprintf("%v", t))
	}
}

func renderGroupsHuman(ctx context.Context, w io.Writer, res *ckan.GroupsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "CNMCData Thematic Groups (showing %d of %d)\n", res.Count, res.UpstreamTotal)
	if len(res.Groups) == 0 {
		fmt.Fprintln(&buf, "No groups match the current filter.")
	} else {
		fmt.Fprintf(&buf, "%-28s  %-8s  %s\n", "SLUG", "DATASETS", "TITLE")
		for _, g := range res.Groups {
			title := g.Title
			if title == "" {
				title = g.DisplayName
			}
			fmt.Fprintf(&buf, "%-28s  %-8s  %s\n",
				truncate(sanitizeText(g.Name), 28),
				formatOptInt(g.PackageCount),
				truncate(fallbackDash(title), 50),
			)
		}
	}
	writeWarningsAndNotes(&buf, res.Warnings, nil)
	writeSourceLine(&buf, res.Source)
	return writeBytesContext(ctx, w, buf.Bytes())
}
