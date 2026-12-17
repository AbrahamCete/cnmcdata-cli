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
		return "-"
	}
	if *v {
		return "Yes"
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
		fmt.Fprintln(&buf, "No datasets match the current filters.")
	} else {
		fmt.Fprintf(&buf, "%-16s  %-10s  %-22s  %-14s  %s\n",
			"NAME", "MODIFIED", "PERIOD", "DATASTORE", "TITLE")
		for _, ds := range res.Datasets {
			mod := ds.MetadataModified
			if len(mod) > 10 {
				mod = mod[:10]
			}
			dsFlag := "No"
			if len(ds.DatastoreResourceIDs) > 0 {
				dsFlag = fmt.Sprintf("Yes (%d)", len(ds.DatastoreResourceIDs))
			}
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
	fmt.Fprintf(&buf, "Source: %s (%s)\n", sanitizeText(res.Source.Attribution), sanitizeText(res.Source.License))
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
		fmt.Fprintln(&buf, "Resources: none")
	} else {
		fmt.Fprintf(&buf, "\nResources (%d):\n", len(ds.Resources))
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
	fmt.Fprintf(&buf, "Source: %s (%s)\n", sanitizeText(res.Source.Attribution), sanitizeText(res.Source.License))
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderQueryHuman(ctx context.Context, w io.Writer, res *ckan.QueryResourceResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "CNMCData Datastore Query — resource %s (showing %d; total=%s; offset=%d; limit=%d)\n",
		sanitizeText(res.ResourceID), res.Count, formatOptInt(res.Total), res.Offset, res.Limit)
	if len(res.Fields) > 0 {
		names := make([]string, 0, len(res.Fields))
		for _, f := range res.Fields {
			names = append(names, sanitizeText(f.ID))
		}
		fmt.Fprintf(&buf, "Fields (%d): %s\n", len(res.Fields), truncate(strings.Join(names, ", "), 140))
	}
	if len(res.Records) == 0 {
		fmt.Fprintln(&buf, "No records match the current query.")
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
	fmt.Fprintf(&buf, "Source: %s (%s)\n", sanitizeText(res.Source.Attribution), sanitizeText(res.Source.License))
	return writeBytesContext(ctx, w, buf.Bytes())
}

func selectDisplayColumns(fields []ckan.DatastoreField, records []map[string]any, maxCols int) []string {
	var cols []string
	for _, f := range fields {
		if f.ID == "_id" && len(fields) > 1 {
			continue
		}
		cols = append(cols, f.ID)
		if len(cols) >= maxCols {
			return cols
		}
	}
	if len(cols) > 0 {
		return cols
	}
	if len(records) == 0 {
		return nil
	}
	keys := make([]string, 0, len(records[0]))
	for k := range records[0] {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) > maxCols {
		keys = keys[:maxCols]
	}
	return keys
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
	fmt.Fprintf(&buf, "Source: %s (%s)\n", sanitizeText(res.Source.Attribution), sanitizeText(res.Source.License))
	return writeBytesContext(ctx, w, buf.Bytes())
}
