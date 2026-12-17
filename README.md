# cnmcdata-cli

Standalone, zero-dependency Go CLI and read-only stdio MCP server for Spain's **CNMCData Open-Data Portal** (`https://catalogodatos.cnmc.es`), published by the Comisión Nacional de los Mercados y la Competencia (CNMC) via the official CKAN Action API v3 under **CC BY-SA 4.0**.

## Features

- **Zero external dependencies**: Go 1.24 standard library only, compiled with `CGO_ENABLED=0` and embedded `time/tzdata`.
- **Read-only HTTP `GET` client**: Keyless access to CNMCData CKAN endpoints (`package_search`, `package_show`, `datastore_search`, `group_list`, `package_list`).
- **Descriptive `User-Agent` by default**: Always sends `cnmcdata-cli/0.1 (+https://github.com/AbrahamCete/cnmcdata-cli)` as recommended by CNMC's API FAQ (CNMC returns HTTP `403` to Go's default `Go-http-client/1.1`).
- **JSON-first CLI with sanitized `--human` mode**: Structured JSON output on all data commands and `version`; plain text on `help`; terminal-safe ANSI/C1/BiDi stripping in `--human` mode; stable exit codes (`0`, `1`, `2`, `3`).
- **Hardened read-only stdio MCP server (`cnmcdata mcp`)**: 4 strictly read-only tools (`readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`) with compact JSON wire framing, symmetric 2 MiB per-frame caps, 8 MiB outbound queue cap, strict `initialize` -> `notifications/initialized` lifecycle handshake, single-pass JSON validation, and universal active request ID reservation.

## Installation

### Build from source (Go 1.24+)

```bash
CGO_ENABLED=0 go build -o cnmcdata ./cmd/cnmcdata
```

### Prebuilt binaries

Download release archives for Linux, macOS, and Windows (`amd64` and `arm64`) from GitHub Releases and verify against `checksums.txt`.

## CLI Usage

```bash
# List CNMC thematic groups (telecoms, electricity, gas, petroleum, rail, postal, e-commerce)
cnmcdata groups
cnmcdata groups --query telecomunicaciones --human

# Search datasets (~208 datasets)
cnmcdata datasets --query "banda ancha" --limit 5
cnmcdata datasets --group grupo_telco --limit 10 --offset 0 --human

# Inspect one dataset and discover datastore-active resource IDs
cnmcdata dataset ds_24495_1
cnmcdata dataset ds_24537_1 --human

# Query tabular rows from a datastore-active resource
cnmcdata query e6ba208c-47c5-4de0-89b5-790eec910f53 \
  --filters '{"concepto":"Líneas"}' \
  --sort 'mes desc' \
  --limit 10

# Start the read-only stdio MCP server
cnmcdata mcp

# Version and help
cnmcdata version
cnmcdata help query
```

### Subcommands

| Command | Endpoint | Description |
|---|---|---|
| `datasets` | `/api/3/action/package_search` | Search datasets by free text (`--query`) and/or thematic group (`--group`, 2..100 lowercase ASCII `[a-z0-9_-]`), with `--limit` (`1..100`, default `20`) and `--offset` (`0..10000`). |
| `dataset <id>` | `/api/3/action/package_show` | Show dataset metadata, `coverage_period`, `update_note`, and resource list (accepts positional `<id>` or `--id <id>`). |
| `query <resource-id>` | `/api/3/action/datastore_search` | Query rows from a datastore-active resource with `--query`, exact-precision flat JSON `--filters`, `--sort '<col> asc|desc'` (appends a trusted internal `_id` tie-breaker exposed in `effective_sort`), `--limit` (`1..500`, default `20`), and `--offset` (`0..100000`). |
| `groups` | `/api/3/action/group_list?all_fields=true` | List CNMC thematic sectors/groups with optional client-side `--query` filter. |
| `mcp` | stdio JSON-RPC 2.0 | Run the read-only MCP server. |
| `version` | local | Print CLI version (JSON by default, plain text with `--human`). |
| `help [cmd]` | local | Print general or command-specific plain-text help. |

### Exit Codes

- `0`: Success.
- `1`: Upstream, network, HTTP `403`/`429`, non-retryable HTTP `5xx`, CKAN error, malformed payload, or stdout write error.
- `2`: Invalid arguments, flags, ID/sort/filter validation error, or invalid `CNMCDATA_BASE_URL`.
- `3`: Dataset or resource not found (CKAN `Not Found Error` / HTTP `404`).

## MCP Server

Configure any stdio-capable MCP client with:

```json
{
  "mcpServers": {
    "cnmcdata": {
      "command": "cnmcdata",
      "args": ["mcp"]
    }
  }
}
```

### Tools

All tools are strictly read-only (`readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`):

- `cnmcdata_search_datasets`: Search datasets (`query`, `group`, `limit`, `offset`).
- `cnmcdata_get_dataset`: Fetch dataset metadata and resource IDs (`dataset_id`).
- `cnmcdata_query_resource`: Query datastore rows (`resource_id`, `query`, `filters`, `sort`, `limit`, `offset`).
- `cnmcdata_list_groups`: List thematic groups (`query`).

## Data Honesty, Transport & Limitations

- **Source & License**: Data is served from CNMCData (`https://catalogodatos.cnmc.es/api/3/action/`) under **Creative Commons Attribution-ShareAlike 4.0 International (CC BY-SA 4.0)**. Preserve attribution to CNMC when redistributing outputs.
- **Descriptive `User-Agent` requirement**: CNMC's server returns HTTP `403` to Go's default `Go-http-client/1.1` user agent. This client always identifies itself honestly as `cnmcdata-cli/0.1 (+https://github.com/AbrahamCete/cnmcdata-cli)` and never attempts to bypass rate limits, WAFs, or CAPTCHAs.
- **`metadata_modified` vs data coverage period**: CKAN's `metadata_modified` timestamp reflects catalog metadata updates and can be newer than the latest loaded data row inside a dataset (for example, `ds_24537_1` metadata updated in December while daily gas rows reach May). Always check `coverage_period`, `update_note`, or query the datastore resource directly.
- **Deterministic sort & mutable-data pagination**: Public `--sort` accepts a single safe column (`<column> asc|desc`); for non-`_id` columns, the client appends a trusted internal `_id` tie-breaker (`effective_sort`) so offset pagination across tied values stays disjoint. Note that upstream datasets are mutable, so concurrent portal updates between separate offset requests can still shift page boundaries.
- **No fabricated values & echo verification**: Absent or `null` upstream counts and flags (`total`, `package_count`, `datastore_active`, `size`, `num_resources`) are omitted in JSON and shown as `Unknown` / `not supplied` in `--human` mode rather than defaulted to `0` or `false`. Provided CKAN query echoes (`resource_id`, `limit`, `offset`, `filters`, `q`, `sort`) are verified against normalized requests (`verified_echoes`), and estimated totals (`total_was_estimated: true`) are clearly labeled as approximate.
- **Network, proxies & local testing**: Normal requests to `catalogodatos.cnmc.es` respect standard `HTTPS_PROXY`/`HTTP_PROXY` environment variables. `CNMCDATA_BASE_URL` is strictly limited to loopback hosts (`localhost`, `127.0.0.1`, `[::1]`) without credentials, query, or fragment; setting it empty or invalid fails closed with exit code `2`, disables proxies (`Proxy: nil`), enforces a loopback-only dialer, and marks both JSON (`source.transport`) and `--human` (`[local loopback override]`) outputs without exposing the URL.
- **Transport, JSON & MCP limits**: Strict same-origin + raw path + query redirect guard; 16 MiB decompressed response cap; single-pass zero-copy streaming JSON validation with depth, key, token, member, and number-byte budgets rejecting duplicate keys, case-variant schema keys, and unpaired UTF-16 surrogates; HTTP keep-alive reuse disabled by default with a single wire-attempt budget (zero retries on `403`/`429`/`500`/`502`/`504`, TLS, or encoding errors; at most one bounded retry on `503` with strict ASCII `Retry-After <= 5s` or transient network errors). MCP enforces symmetric 2 MiB per-frame caps (input and output), an 8 MiB outbound queue cap, a 1 MiB single-queue ingress budget, a 5s blocked-writer progress deadline, full-frame depth-64 validation, universal active request ID reservation, and the `initialize` -> `notifications/initialized` lifecycle handshake.

## Testing

```bash
# Offline deterministic unit tests with race detector
go test -race -cover -count=1 ./...

# Opt-in live integration tests against catalogodatos.cnmc.es
CNMCDATA_LIVE=1 go test -v -count=1 -run TestLive ./...
```

## License

MIT License — see [LICENSE](LICENSE).
