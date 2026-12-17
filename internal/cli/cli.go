package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/cnmcdata-cli/internal/ckan"
)

const defaultCommandTimeout = 25 * time.Second

// App encapsulates CLI dependencies for testable execution.
type App struct {
	Version string
	Client  *ckan.Client
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
	RunMCP  func(ctx context.Context, client *ckan.Client, in io.Reader, out io.Writer) error
}

// Run executes the CLI command and returns a stable exit code (0/1/2/3).
func (a *App) Run(ctx context.Context, args []string) int {
	if a.Client == nil {
		a.Client = ckan.NewClient()
	}
	if a.Version == "" {
		a.Version = "dev"
	}

	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	}

	cmd := args[0]
	rest := args[1:]

	switch cmd {
	case "-h", "--help":
		if len(rest) > 0 {
			return writeError(ctx, a.Stderr, EffectiveHumanFlag(rest), &ckan.ValidationError{Message: fmt.Sprintf("unexpected argument %q for %s", rest[0], cmd)})
		}
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	case "help":
		return a.runHelp(ctx, rest)
	case "version", "--version":
		return a.runVersion(ctx, rest)
	case "datasets":
		return a.runDatasets(ctx, rest)
	case "dataset":
		return a.runDataset(ctx, rest)
	case "query":
		return a.runQuery(ctx, rest)
	case "groups":
		return a.runGroups(ctx, rest)
	case "mcp":
		return a.runMCP(ctx, rest)
	default:
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &ckan.ValidationError{Message: fmt.Sprintf("unknown command %q (run 'cnmcdata help' for usage)", cmd)})
	}
}

func (a *App) runHelp(ctx context.Context, args []string) int {
	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	}
	if len(args) > 1 {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &ckan.ValidationError{Message: "help accepts at most one command name"})
	}
	if strings.HasPrefix(args[0], "-") {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &ckan.ValidationError{Message: fmt.Sprintf("unknown flag %q for help", args[0])})
	}
	text, ok := commandHelpText(args[0])
	if !ok {
		return writeError(ctx, a.Stderr, false, &ckan.ValidationError{Message: fmt.Sprintf("unknown help topic %q", args[0])})
	}
	if err := writeBytesContext(ctx, a.Stdout, []byte(text)); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runVersion(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("version")
	var human bool
	fs.BoolVar(&human, "human", false, "human-readable output")
	pos, err := parseFlags(fs, args, map[string]bool{"--human": true, "-human": true}, nil)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: fmt.Sprintf("unexpected argument %q", pos[0])})
	}
	if human {
		if err := writeBytesContext(ctx, a.Stdout, []byte(fmt.Sprintf("cnmcdata-cli %s\n", sanitizeText(a.Version)))); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, map[string]string{"name": "cnmcdata-cli", "version": a.Version}); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runMCP(ctx context.Context, args []string) int {
	if len(args) > 0 {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &ckan.ValidationError{Message: fmt.Sprintf("mcp does not accept arguments (got %q)", args[0])})
	}
	if a.RunMCP == nil {
		return writeError(ctx, a.Stderr, false, fmt.Errorf("MCP server runner is not configured"))
	}
	if err := a.RunMCP(ctx, a.Client, a.Stdin, a.Stdout); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runDatasets(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("datasets")
	var (
		query     string
		group     string
		limitStr  string
		offsetStr string
		human     bool
		timeout   time.Duration
	)
	fs.StringVar(&query, "query", "", "free-text search query")
	fs.StringVar(&group, "group", "", "CNMC thematic group slug (e.g. grupo_telco)")
	fs.StringVar(&limitStr, "limit", strconv.Itoa(ckan.DefaultDatasetsLimit), "maximum datasets to return (1..100)")
	fs.StringVar(&offsetStr, "offset", "0", "number of datasets to skip (0..10000)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--query": true, "-query": true,
		"--group": true, "-group": true,
		"--limit": true, "-limit": true,
		"--offset": true, "-offset": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: fmt.Sprintf("datasets does not accept positional arguments (got %q; use --query)", pos[0])})
	}
	limit, err := parseStrictBase10Int(limitStr, "limit")
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	offset, err := parseStrictBase10Int(offsetStr, "offset")
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	opts := ckan.SearchDatasetsOptions{
		Query:  query,
		Group:  group,
		Limit:  limit,
		Offset: offset,
	}
	if _, err := ckan.ValidateSearchDatasetsOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.SearchDatasets(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if err := reqCtx.Err(); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderDatasetsHuman(reqCtx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(reqCtx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runDataset(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("dataset")
	var (
		idFlag  string
		human   bool
		timeout time.Duration
	)
	fs.StringVar(&idFlag, "id", "", "dataset slug or UUID (alternative to positional argument)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--id": true, "-id": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 1 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: fmt.Sprintf("dataset accepts at most one dataset ID (unexpected %q)", pos[1])})
	}
	if idFlag != "" && len(pos) == 1 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: "specify dataset ID either positionally or with --id, not both"})
	}
	datasetID := idFlag
	if len(pos) == 1 {
		datasetID = pos[0]
	}
	if datasetID == "" {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: "dataset ID is required (usage: cnmcdata dataset <dataset-id>)"})
	}
	if _, err := ckan.ValidateDatasetID(datasetID); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.GetDataset(reqCtx, datasetID)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if err := reqCtx.Err(); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderDatasetHuman(reqCtx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(reqCtx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runQuery(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("query")
	var (
		resIDFlag  string
		query      string
		filtersRaw string
		sortExpr   string
		limitStr   string
		offsetStr  string
		human      bool
		timeout    time.Duration
	)
	fs.StringVar(&resIDFlag, "resource-id", "", "datastore resource UUID or slug (alternative to positional argument)")
	fs.StringVar(&query, "query", "", "optional full-text search across datastore rows")
	fs.StringVar(&filtersRaw, "filters", "", `optional JSON object of exact scalar filters (e.g. '{"concepto":"Líneas"}')`)
	fs.StringVar(&sortExpr, "sort", "", `optional sort expression ("<column> asc" or "<column> desc")`)
	fs.StringVar(&limitStr, "limit", strconv.Itoa(ckan.DefaultResourceLimit), "maximum rows to return (1..500)")
	fs.StringVar(&offsetStr, "offset", "0", "number of rows to skip (0..100000)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--resource-id": true, "-resource-id": true,
		"--query": true, "-query": true,
		"--filters": true, "-filters": true,
		"--sort": true, "-sort": true,
		"--limit": true, "-limit": true,
		"--offset": true, "-offset": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 1 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: fmt.Sprintf("query accepts at most one resource ID (unexpected %q)", pos[1])})
	}
	if resIDFlag != "" && len(pos) == 1 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: "specify resource ID either positionally or with --resource-id, not both"})
	}
	resourceID := resIDFlag
	if len(pos) == 1 {
		resourceID = pos[0]
	}
	if resourceID == "" {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: "resource ID is required (usage: cnmcdata query <resource-id>)"})
	}

	limit, err := parseStrictBase10Int(limitStr, "limit")
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	offset, err := parseStrictBase10Int(offsetStr, "offset")
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	opts := ckan.QueryResourceOptions{
		ResourceID: resourceID,
		Query:      query,
		FiltersRaw: filtersRaw,
		Sort:       sortExpr,
		Limit:      limit,
		Offset:     offset,
	}
	if _, err := ckan.ValidateQueryResourceOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.QueryResource(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if err := reqCtx.Err(); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderQueryHuman(reqCtx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(reqCtx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runGroups(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("groups")
	var (
		query   string
		human   bool
		timeout time.Duration
	)
	fs.StringVar(&query, "query", "", "optional accent-insensitive filter on group slug or title")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--query": true, "-query": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &ckan.ValidationError{Message: fmt.Sprintf("groups does not accept positional arguments (got %q; use --query)", pos[0])})
	}
	if err := ckan.ValidateGroupsQuery(query); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.ListGroups(reqCtx, query)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if err := reqCtx.Err(); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderGroupsHuman(reqCtx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(reqCtx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func parseStrictBase10Int(raw, flagName string) (int, error) {
	if ckan.HasInvalidInputText(raw) {
		return 0, &ckan.ValidationError{Message: fmt.Sprintf("invalid --%s: contains invalid UTF-8 or control characters", flagName)}
	}
	if raw == "" {
		return 0, &ckan.ValidationError{Message: fmt.Sprintf("--%s must not be empty", flagName)}
	}
	start := 0
	if raw[0] == '-' {
		start = 1
		if len(raw) == 1 {
			return 0, &ckan.ValidationError{Message: fmt.Sprintf("invalid --%s %q: expected base-10 integer", flagName, raw)}
		}
	}
	digits := raw[start:]
	if len(digits) > 1 && digits[0] == '0' {
		return 0, &ckan.ValidationError{Message: fmt.Sprintf("invalid --%s %q: leading zeros are not allowed (base-10 integer expected)", flagName, raw)}
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, &ckan.ValidationError{Message: fmt.Sprintf("invalid --%s %q: expected base-10 integer", flagName, raw)}
		}
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, &ckan.ValidationError{Message: fmt.Sprintf("invalid --%s %q: integer out of range", flagName, raw)}
	}
	return v, nil
}

// EffectiveHumanFlag mirrors Go's flag bool parsing (strconv.ParseBool, respecting "--").
func EffectiveHumanFlag(args []string) bool {
	human := false
	for _, tok := range args {
		if tok == "--" {
			break
		}
		if tok == "--human" || tok == "-human" {
			human = true
			continue
		}
		if strings.HasPrefix(tok, "--human=") || strings.HasPrefix(tok, "-human=") {
			idx := strings.IndexByte(tok, '=')
			if v, err := strconv.ParseBool(tok[idx+1:]); err == nil {
				human = v
			}
		}
	}
	return human
}

func canonicalFlagName(tok string) string {
	return "--" + strings.TrimLeft(tok, "-")
}

func parseFlags(fs *flag.FlagSet, args []string, boolFlags, valFlags map[string]bool) ([]string, error) {
	var flagArgs []string
	var posArgs []string
	seenFlags := map[string]bool{}

	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			posArgs = append(posArgs, tok)
			continue
		}
		if tok == "-h" || tok == "--help" {
			return nil, &ckan.ValidationError{Message: fmt.Sprintf("run 'cnmcdata help %s' for command usage", fs.Name())}
		}
		if eq := strings.IndexByte(tok, '='); eq >= 0 {
			name := tok[:eq]
			val := tok[eq+1:]
			canon := canonicalFlagName(name)
			if valFlags[name] {
				if seenFlags[canon] {
					return nil, &ckan.ValidationError{Message: fmt.Sprintf("duplicate flag %s", canon)}
				}
				seenFlags[canon] = true
				if !utf8.ValidString(val) {
					return nil, &ckan.ValidationError{Message: fmt.Sprintf("%s contains invalid UTF-8", canon)}
				}
				if strings.TrimSpace(val) == "" {
					return nil, &ckan.ValidationError{Message: fmt.Sprintf("%s must not be empty", canon)}
				}
				flagArgs = append(flagArgs, tok)
				continue
			}
			if boolFlags[name] {
				if seenFlags[canon] {
					return nil, &ckan.ValidationError{Message: fmt.Sprintf("duplicate flag %s", canon)}
				}
				seenFlags[canon] = true
				if _, err := strconv.ParseBool(val); err != nil {
					return nil, &ckan.ValidationError{Message: fmt.Sprintf("invalid boolean value %q for %s", val, canon)}
				}
				flagArgs = append(flagArgs, tok)
				continue
			}
			return nil, &ckan.ValidationError{Message: fmt.Sprintf("unknown flag %q", name)}
		}
		if boolFlags[tok] {
			canon := canonicalFlagName(tok)
			if seenFlags[canon] {
				return nil, &ckan.ValidationError{Message: fmt.Sprintf("duplicate flag %s", canon)}
			}
			seenFlags[canon] = true
			flagArgs = append(flagArgs, tok)
			continue
		}
		if valFlags[tok] {
			canon := canonicalFlagName(tok)
			if seenFlags[canon] {
				return nil, &ckan.ValidationError{Message: fmt.Sprintf("duplicate flag %s", canon)}
			}
			seenFlags[canon] = true
			if i+1 >= len(args) {
				return nil, &ckan.ValidationError{Message: fmt.Sprintf("flag %s requires a value", tok)}
			}
			next := args[i+1]
			if next == "--" || (strings.HasPrefix(next, "-") && next != "-") {
				return nil, &ckan.ValidationError{Message: fmt.Sprintf("flag %s requires a value (got option %q; pass %s=%s for a literal leading dash)", tok, next, tok, next)}
			}
			if !utf8.ValidString(next) {
				return nil, &ckan.ValidationError{Message: fmt.Sprintf("%s contains invalid UTF-8", canon)}
			}
			if strings.TrimSpace(next) == "" {
				return nil, &ckan.ValidationError{Message: fmt.Sprintf("%s must not be empty", canon)}
			}
			flagArgs = append(flagArgs, tok, next)
			i++
			continue
		}
		return nil, &ckan.ValidationError{Message: fmt.Sprintf("unknown flag %q", tok)}
	}

	if err := fs.Parse(flagArgs); err != nil {
		return nil, &ckan.ValidationError{Message: err.Error()}
	}
	posArgs = append(posArgs, fs.Args()...)
	return posArgs, nil
}

func writeUsage(ctx context.Context, w io.Writer) error {
	const usage = `cnmcdata — Spain CNMCData Open-Data Portal (CKAN API) CLI & read-only stdio MCP server

Usage:
  cnmcdata <command> [flags]

Commands:
  datasets           Search CNMCData datasets (telecoms, energy, gas, postal, rail, e-commerce)
  dataset            Show dataset metadata, resources, and datastore resource IDs
  query              Query tabular rows from a datastore-enabled CNMCData resource
  groups             List CNMCData thematic sectors/groups
  mcp                Run read-only JSON-RPC 2.0 MCP server over stdio
  version            Print CLI version
  help [command]     Show general or per-command help (plain text)

Common flags:
  --human            Terminal-safe human output (default: JSON for data commands and version; help is text, mcp is JSON-RPC stdio)
  --timeout <dur>    Network and response-processing deadline (default: 25s)

Exit codes:
  0  Success
  1  Upstream, network, rate-limit (403/429), malformed response, or stdout write error
  2  Invalid arguments, flags, ID/sort/filter bounds, or invalid CNMCDATA_BASE_URL
  3  Dataset or resource not found (CKAN Not Found Error / HTTP 404)
`
	return writeBytesContext(ctx, w, []byte(usage))
}

func commandHelpText(cmd string) (string, bool) {
	switch cmd {
	case "datasets":
		return "Usage: cnmcdata datasets [--query <text>] [--group <slug>] [--limit 20] [--offset 0] [--human] [--timeout 25s]\n" +
			"Search datasets in Spain's CNMCData CKAN catalog (/api/3/action/package_search).\n" +
			"Limit range: 1..100 (default 20). Run 'cnmcdata groups' to inspect valid group slugs.\n", true
	case "dataset":
		return "Usage: cnmcdata dataset <dataset-id> [--human] [--timeout 25s]\n" +
			"       cnmcdata dataset --id <dataset-id> [--human] [--timeout 25s]\n" +
			"Fetch dataset metadata and resource IDs via CKAN package_show (e.g. ds_24495_1).\n" +
			"Note: metadata_modified reflects catalog metadata updates and may be newer than the latest data row.\n", true
	case "query":
		return "Usage: cnmcdata query <resource-id> [--query <text>] [--filters <json-object>] [--sort '<col> asc|desc']\n" +
			"       [--limit 20] [--offset 0] [--human] [--timeout 25s]\n" +
			"Query rows from a datastore-enabled CKAN resource (/api/3/action/datastore_search).\n" +
			"Limit range: 1..500 (default 20). Filters must be a flat JSON object of string/number/boolean scalars.\n", true
	case "groups":
		return "Usage: cnmcdata groups [--query <text>] [--human] [--timeout 25s]\n" +
			"List thematic sectors/groups published by CNMCData (/api/3/action/group_list?all_fields=true).\n", true
	case "mcp":
		return "Usage: cnmcdata mcp\nRun the strictly read-only JSON-RPC 2.0 MCP server over stdin/stdout.\n", true
	case "version":
		return "Usage: cnmcdata version [--human]\nPrint the CLI version (JSON by default, plain text with --human).\n", true
	case "help":
		return "Usage: cnmcdata help [command]\nShow general usage or detailed help for one command (datasets, dataset, query, groups, mcp, version, help).\n", true
	default:
		return "", false
	}
}
