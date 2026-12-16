# slippy-api

REST API for querying and managing CI/CD routing slips stored in ClickHouse. Built with [huma v2](https://huma.rocks/) on Go's standard library `net/http`, with optional Dragonfly/Redis caching and OpenTelemetry instrumentation.

## Overview

Slippy API provides a lightweight HTTP interface for querying and writing routing slips — the state-tracking records that follow a code change through the CI/CD pipeline. Each routing slip captures a correlation ID, repository, branch, commit SHA, pipeline step statuses, and a full audit history.

The API is backed by the shared [`slippy`](slippy/) library in this repository for Postgres persistence and exposes an auto-generated OpenAPI 3.1 specification.

## Architecture

```
┌────────────-─┐     ┌──────────────┐     ┌───────────────────┐     ┌────────────┐
│   Client     │────▶│  Auth        │────▶│  Handler          │────▶│ ClickHouse │
│  (Bearer)    │     │  Middleware  │     │  (huma routes)    │     │  (slippy)  │
└────────────-─┘     └──────────────┘     └───────────────────┘     └────────────┘
                                               │
                                               ▼ (optional)
                                         ┌───────────┐
                                         │ Dragonfly │
                                         │  Cache    │
                                         └───────────┘
```

The application follows Clean Architecture with clear dependency boundaries:

| Layer | Package | Responsibility |
|---|---|---|
| **Domain** | `internal/domain` | `SlipReader` / `SlipWriter` / `ImageTagReader` / `CIJobLogReader` / `AutomationTestResultsReader` / `AutomationTestsReader` interfaces, type aliases for upstream `Slip`/`SlipWithCommit` |
| **Infrastructure** | `internal/infrastructure` | `SlipStoreAdapter` (read-only adapter), `SlipWriterAdapter` (write ops backed by `*slippy.Client`, with OTel instrumentation), `SlipResolverAdapter` (ancestry resolution via `slippy.Client.ResolveSlip()`), `CachedSlipReader` (Dragonfly/Redis decorator), `BuildInfoReader` (image tag resolution), `CIJobLogStore` (CI job log queries), `AutomationTestResultsStore` (run-summary queries against `autotest_results.RunResults`), `AutomationTestsStore` (per-test queries against `autotest_results.TestResultsCor`) |
| **Handler** | `internal/handler` | HTTP route registration, request/response types, error mapping |
| **Middleware** | `internal/middleware` | Bearer token authentication with constant-time comparison |
| **Config** | `internal/config` | Environment variable loading and validation |
| **Main** | `main.go` | Wiring, server startup, graceful shutdown |

## API Endpoints

Every endpoint requires a `Bearer` token in the `Authorization` header except these eight, which are served with no credential:

| Route | Why it needs no credential |
|---|---|
| `GET /health`, `GET /v1/health` | Allowlisted in `publicRoutes` (below). Two routes, one handler — the `("", "/v1")` fan-out group registers the probe on both prefixes. |
| `GET /openapi.json`, `/openapi-3.0.json`, `/openapi.yaml`, `/openapi-3.0.yaml`, `/docs`, `/schemas/{schema}` | huma registers these on the adapter directly, outside the middleware chain, so they are not allowlisted — they never reach the middleware at all. All six come from `huma.DefaultConfig`. |

Authentication is **fail-closed**: the middleware rejects any operation that requires no credential unless its route appears in the `publicRoutes` allowlist in [`internal/middleware/auth.go`](slippy-api/internal/middleware/auth.go). A route that forgets its `Security` declaration returns `401` rather than shipping world-readable, and the route audit in `main_test.go` fails the build for it.

`buildHandler` re-checks the policy at startup and returns an error rather than a handler, so the process refuses to boot. A test can be bypassed — the branch ruleset requires the unit-test check but carries bypass actors with `bypass_mode: always` — so anything whose failure the middleware cannot mitigate at request time is asserted here too:

| Condition | Consequence if it shipped |
|---|---|
| Requires no credential and not allowlisted | `401` for every caller — an in-place path rename that left `publicRoutes` on the old path |
| Allowlisted **but** requires a credential | Also `401` for every caller — the allowlist entry goes dead, because the middleware consults it only for operations that require no credential |
| Registered but absent from `operationTiers` | Never tier-checked at all — one author, one lapse, and a mutation declaring `apiKey` is served to the read key |
| Public-tier in `operationTiers` but demands a credential | The probe outage above with the path renamed *and* the declaration added; each half alone is caught, the combination is not |
| Not public-tier in `operationTiers` but requires no credential | An **open route** — allowlisted, so it serves to anyone while the inventory says a key is required. The mirror of the row above, and the only one of the pair that opens rather than closes |
| Write-tier in `operationTiers` but served at the read tier | Silent privilege escalation — the route keeps working while `SLIPPY_API_KEY` gains a mutation |
| `operationTiers` row with a live gate naming no registered operation | A stale row, which silently narrows every check read against the table |

Rows 1, 2 and 4 are the same total, simultaneous probe outage (kubelet liveness *and* readiness, every replica) arriving by different routes; refusing to boot turns any of them into a rollout that never completes. Rows 3 and 5 are the opposite shape — the route keeps working and nothing surfaces at all while the read key gains a mutation — which is why they cannot be left to runtime. All classes are reported together rather than one per boot.

Each `operationTiers` row carries a **gate** naming the optional collaborator whose presence registers it, and the stale-row check runs only for rows whose gate is up. That is what lets the reverse direction be enforced at startup without breaking the supported degraded-ClickHouse boot, where four collaborators are nil and their routes are intentionally absent. Read-tier declarations stay CI-only: a mistake there costs one route a `403` rather than the fleet.

Two limits on the audit are worth knowing, and they differ in kind. It walks the OpenAPI document built by a fully-wired test fixture, so it does not **build-check** operations marked `Hidden` (huma omits those from the document) or routes behind a config branch the fixture does not enable — but those are still subject to the middleware at runtime, so an omission there fails closed with a `401`, not open. Only the six adapter routes above genuinely **bypass** auth. `TestBuildHandler_CredentialFreeAdapterRoutes` proves those six are served; `TestBuildHandler_CredentialFreeSurfaceIsClosed` proves there are only six, by set-differencing the routes actually registered on the mux against the documented operations — so a huma upgrade adding a seventh, or a `Hidden` route, fails the build rather than widening the surface silently.

### Read Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Health check (no auth required; allowlisted on both `/health` and `/v1/health`). Returns `{"status":"ok"}` |
| `GET` | `/slips/{correlationID}` | Get a routing slip by its correlation ID |
| `GET` | `/slips/by-commit/{owner}/{repo}/{commitSHA}` | Get a routing slip by repository and commit SHA |
| `POST` | `/slips/find-by-commits` | Find the first matching slip for an ordered list of commits |
| `POST` | `/slips/find-all-by-commits` | Find all matching slips for a list of commits |
| `GET` | `/slips/{correlationID}/image-tags` | Resolve per-component image tags for a routing slip |
| `GET` | `/logs/{correlationID}` | Query CI job logs with cursor pagination and per-column filtering |
| `GET` | `/v1/automation-test-results/by-correlation/{correlationID}` | Run-summary rows from `autotest_results.RunResults`. Filter by `environment`, `stack`, `stage`, `attempt`. When `attempt` is omitted, returns the latest attempt per (env, stack, stage) tuple. |
| `GET` | `/v1/automation-test-results/by-correlation/{correlationID}/tests` | Per-test rows from `autotest_results.TestResultsCor` for a slip, paginated. Same parent filters plus `status` (default `Failed`; pass `*` or `all` to disable), `limit`, `cursor`. Bounded to a 14-day lookback for partition pruning. |
| `GET` | `/v1/automation-test-results/by-correlation/{correlationID}/tests/{testId}` | Single test row (with stack trace). 404 when not in scope. |
| `GET` | `/openapi.json` | Auto-generated OpenAPI 3.1 specification |
| `GET` | `/docs` | Interactive API documentation (Stoplight Elements) |

### Write Endpoints

Write endpoints are available on the `/v1` prefix only and require `SLIPPY_WRITE_API_KEY`. That variable is **required** — `config.Load` refuses to start without it, so unsetting it takes the whole service down, read endpoints included. To contain a leaked write key without an outage, set it to a fresh random value nobody holds: the service boots, reads keep serving, and the leaked key gets `403` on every mutation.

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/slips` | Create a routing slip for a push event (201 Created) |
| `POST` | `/v1/slips/{correlationID}/steps/{stepName}/start` | Mark a pipeline step as running (204 No Content). The optional body takes `component_name` and `claimed_by`, the run starting the step (1-128 characters of `A-Za-z0-9._:/-`); the slip read shows it as the step's `claimed_by` while a step started without `component_name` is running (for a start with `component_name` it shows only on that start's `state_history` entry) |
| `POST` | `/v1/slips/{correlationID}/steps/{stepName}/complete` | Mark a pipeline step as completed (204 No Content) |
| `POST` | `/v1/slips/{correlationID}/steps/{stepName}/fail` | Mark a pipeline step as failed (204 No Content) |
| `POST` | `/v1/slips/{correlationID}/steps/{stepName}/skip` | Mark a pipeline step as skipped (204 No Content) |
| `PUT` | `/v1/slips/{correlationID}/components/{componentName}/image-tag` | Set the built container image tag for a component (204 No Content) |

The start, complete, fail and skip bodies take an optional `environment`: the environment whose run writes the step, such as `uat` or `feature14` (a lowercase DNS label, at most 63 characters). Send it on every write to a deploy or tests step, because several environments write the same step. It is recorded on the write's `state_history` entry.

### Request/Response Examples

**GET /slips/{correlationID}**

```bash
curl -H "Authorization: Bearer $API_KEY" \
  https://slippy-api.example.com/slips/abc-123-def
```

```json
{
  "correlation_id": "abc-123-def",
  "repository": "MyCarrier-DevOps/my-service",
  "branch": "main",
  "commit_sha": "a1b2c3d4e5f6...",
  "status": "in_progress",
  "created_at": "2026-02-19T08:00:00Z",
  "updated_at": "2026-02-19T08:05:00Z",
  "steps": { ... },
  "aggregates": { ... }
}
```

**POST /slips/find-by-commits**

```bash
curl -X POST -H "Authorization: Bearer $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"repository":"MyCarrier-DevOps/my-service","commits":["a1b2c3","d4e5f6"]}' \
  https://slippy-api.example.com/slips/find-by-commits
```

```json
{
  "slip": { "correlation_id": "abc-123-def", "..." : "..." },
  "matched_commit": "a1b2c3"
}
```

**GET /slips/{correlationID}/image-tags**

```bash
curl -H "Authorization: Bearer $API_KEY" \
  https://slippy-api.example.com/slips/abc-123-def/image-tags
```

```json
{
  "build_scope": "modified",
  "tags": {
    "my-service": "26.10.a1b2c3d",
    "my-worker": "26.10.d4e5f6a"
  }
}
```

**GET /logs/{correlationID}**

```bash
curl -H "Authorization: Bearer $API_KEY" \
  'https://slippy-api.example.com/logs/abc-123-def?limit=50&sort=desc&level=ERROR'
```

```json
{
  "logs": [
    {
      "timestamp": "2026-03-10T12:00:00.123456789Z",
      "level": "ERROR",
      "message": "build failed: exit code 1",
      "service": "ci-runner",
      "component": "build",
      "cluster": "prod-us-east",
      "cloud": "aws",
      "environment": "prod",
      "namespace": "ci",
      "ci_job_instance": "runner-01",
      "ci_job_type": "deploy",
      "build_repository": "MyCarrier-DevOps/my-service",
      "build_image": "my-service:26.10.a1b2c3d",
      "build_branch": "main"
    }
  ],
  "next_page": "/logs/abc-123-def?limit=50&sort=desc&level=ERROR&cursor=2026-03-10T12%3A00%3A00.123456789Z%7C12345678901234",
  "count": 1
}
```

Supported query filters: `level`, `service`, `component`, `cluster`, `cloud`, `environment`, `namespace`, `message`, `ci_job_instance`, `ci_job_type`, `build_repository`, `build_image`, `build_branch`. Page size is controlled via `limit` (1–1000, default 100). Sort order via `sort` (`asc` or `desc`, default `desc`). Pagination uses an opaque `cursor` returned in `next_page`.

**GET /v1/automation-test-results/by-correlation/{correlationID}**

Run-summary rows from `autotest_results.RunResults` for a slip. With no `attempt`, results collapse to the latest attempt per `(EnvironmentName, StackName, Stage)` tuple via ClickHouse `LIMIT 1 BY`.

```bash
curl -H "Authorization: Bearer $API_KEY" \
  'https://slippy-api.example.com/v1/automation-test-results/by-correlation/abc-123-def?environment=prod&stage=FeatureCoreApi'
```

```json
{
  "runs": [
    {
      "outcome": "Failed",
      "passed": 42, "failed": 3,
      "start_time": "2026-04-28T20:30:00Z",
      "finish_time": "2026-04-28T20:38:18Z",
      "release_id": "26.04.abc1234",
      "attempt": 2,
      "stage": "FeatureCoreApi",
      "environment_name": "prod",
      "stack_name": "stk1",
      "correlation_id": "abc-123-def",
      "total_test_job_count": 1
    }
  ],
  "count": 1
}
```

Filters: `environment`, `stack`, `stage`, `attempt` — all case-insensitive `ILIKE` (except `attempt`, exact `UInt32`).

**GET /v1/automation-test-results/by-correlation/{correlationID}/tests**

Per-test rows from `autotest_results.TestResultsCor`. Bounded to **the last 14 days** for partition pruning — older runs (still within the 3-month TTL) are not visible. Defaults to `ResultStatus='Failed'`; pass `?status=*` (or `all`) to return every status.

The list response **omits `stack_trace`** to keep payloads small (traces can be very large). Fetch the trace for a specific row via the single-test endpoint below.

```bash
curl -H "Authorization: Bearer $API_KEY" \
  'https://slippy-api.example.com/v1/automation-test-results/by-correlation/abc-123-def/tests?stage=FeatureCoreApi&attempt=2&limit=50'
```

```json
{
  "tests": [
    {
      "feature": "Checkout",
      "test_name": "TestCheckoutTotalsIncludeTax",
      "result_status": "Failed",
      "result_message": "expected 12.50 got 11.00",
      "duration": 1.23,
      "release_id": "26.04.abc1234",
      "stack_name": "stk1",
      "stage": "FeatureCoreApi",
      "environment_name": "prod",
      "attempt": 2,
      "start_time": "2026-04-28T20:33:11Z",
      "test_id": "eb0df2f5-e3bf-4300-a2f8-7bd7cb9cb0ff",
      "correlation_id": "abc-123-def"
    }
  ],
  "next_page": "/v1/automation-test-results/by-correlation/abc-123-def/tests?cursor=2026-04-28T20%3A33%3A11Z%7Ceb0df2f5-…&limit=50&stage=FeatureCoreApi&attempt=2",
  "count": 1
}
```

Filters: `environment`, `stack`, `stage`, `attempt`, `status`, `limit` (1–1000, default 100), `cursor`. Cursor format is `RFC3339Nano|UUID` over `(StartTime, TestId)`.

**GET /v1/automation-test-results/by-correlation/{correlationID}/tests/{testId}**

Single-test stack-trace drill-down. Same 14-day lookback. Returns the full `AutomationTestResult` row, or 404 if the `(correlationID, testId)` pair doesn't match a row.

```bash
curl -H "Authorization: Bearer $API_KEY" \
  https://slippy-api.example.com/v1/automation-test-results/by-correlation/abc-123-def/tests/eb0df2f5-e3bf-4300-a2f8-7bd7cb9cb0ff
```

**POST /v1/slips**

```bash
curl -X POST -H "Authorization: Bearer $WRITE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"correlation_id":"abc-123-def","repository":"MyCarrier-DevOps/my-service","branch":"main","commit_sha":"a1b2c3d4e5f6"}' \
  https://slippy-api.example.com/v1/slips
```

```json
{
  "slip": {
    "correlation_id": "abc-123-def",
    "repository": "MyCarrier-DevOps/my-service",
    "branch": "main",
    "commit_sha": "a1b2c3d4e5f6",
    "status": "in_progress",
    "created_at": "2026-04-13T08:00:00Z"
  },
  "ancestry_resolved": false
}
```

### Error Responses

| Status | Condition |
|---|---|
| `400` | Invalid correlation ID, invalid repository format, or invalid cursor |
| `401` | Missing or malformed `Authorization` header |
| `403` | Invalid API key |
| `404` | Slip not found |
| `422` | Step or slip is in an invalid state for the requested transition |
| `500` | Internal server error |

All errors follow the standard format:

```json
{
  "status": 403,
  "title": "invalid API key"
}
```

## Configuration

All configuration is via environment variables. No config files, no Vault.

### Required

| Variable | Description | Example |
|---|---|---|
| `SLIPPY_API_KEY` | Bearer token for read endpoints; min 60 chars, must differ from the write key | generate with `openssl rand -hex 32` |
| `SLIPPY_WRITE_API_KEY` | Bearer token for write endpoints; min 60 chars, must differ from the read key | generate with `openssl rand -hex 32` |
| `SLIPPY_PIPELINE_CONFIG` | Pipeline configuration (file path or inline JSON) | `/config/pipeline.json` |
| `SLIPPY_GITHUB_APP_ID` | GitHub App ID for ancestry resolution | `2645252` |
| `SLIPPY_GITHUB_APP_PRIVATE_KEY` | PEM-encoded private key or file path | `/config/github.pem` |
| `CLICKHOUSE_HOSTNAME` | ClickHouse server hostname | `clickhouse.example.com` |
| `CLICKHOUSE_USERNAME` | ClickHouse username | `slippy` |
| `CLICKHOUSE_PASSWORD` | ClickHouse password | `***` |
| `CLICKHOUSE_DATABASE` | ClickHouse database name | `ci` |

### Optional

| Variable | Description | Default |
|---|---|---|
| `PORT` | HTTP server listen port | `8080` |
| `SLIPPY_GITHUB_ENTERPRISE_URL` | GitHub Enterprise base URL | _(github.com)_ |
| `SLIPPY_ANCESTRY_DEPTH` | Max commits to walk for ancestry resolution | `25` |
| `CLICKHOUSE_PORT` | ClickHouse port | `9440` |
| `CLICKHOUSE_SKIP_VERIFY` | Skip TLS verification | `false` |
| `SLIPPY_SKIP_MIGRATIONS` | Skip ClickHouse schema migrations at startup | `true` |
| `DRAGONFLY_HOST` | Dragonfly/Redis host (enables caching when set) | _(disabled)_ |
| `DRAGONFLY_PORT` | Dragonfly/Redis port | `6379` |
| `DRAGONFLY_PASSWORD` | Dragonfly/Redis password | _(empty)_ |
| `CACHE_TTL` | Cache entry time-to-live (Go duration) | `10m` |
| `SLIPPY_RATE_LIMIT_ENABLED` | Per-identity Fibonacci backoff on failed authentication | `false` |
| `SLIPPY_XFF_DEPTH` | How far from the **right** of `X-Forwarded-For` the client sits | `2` |
| `SLIPPY_TRUSTED_PROXY_CIDRS` | Edge ranges (comma-separated CIDRs) whose forwarded headers the limiter may trust | _(none)_ |

> `SLIPPY_WRITE_API_KEY` is required at startup. `buildHandler` does support a writer-less handler (write routes are simply not registered), but `run()` always constructs the writer — so read-only operation is a code path that exists and is tested, not a supported deployment mode today.

> Caching is automatically enabled when `DRAGONFLY_HOST` is set. If the Dragonfly ping fails at startup, caching is disabled gracefully and the API falls through to ClickHouse directly.

### OpenTelemetry

The API initialises the OpenTelemetry SDK at startup when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Both traces and metrics are exported.

| Variable | Description | Default |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Collector endpoint (enables SDK when set) | _(disabled)_ |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Export protocol: `grpc` or `http/protobuf` | `grpc` |
| `OTEL_SERVICE_NAME` | Service name in traces/metrics | `slippy-api` |
| `OTEL_SDK_DISABLED` | Disable SDK entirely | `false` |
| `OTEL_RESOURCE_ATTRIBUTES_NODE_NAME` | Kubernetes node name | _(empty)_ |
| `OTEL_RESOURCE_ATTRIBUTES_POD_NAME` | Kubernetes pod name | _(empty)_ |
| `OTEL_RESOURCE_ATTRIBUTES_POD_NAMESPACE` | Kubernetes pod namespace | _(empty)_ |
| `OTEL_RESOURCE_ATTRIBUTES_POD_UID` | Kubernetes pod UID | _(empty)_ |

The `OTEL_RESOURCE_ATTRIBUTES_*` variables are typically injected via the Kubernetes downward API and appear as resource attributes on all exported telemetry. When deploying with the `mycarrier-helm` chart, these are set automatically.

## Project Structure

```
slippy-api/                          # Repository root
├── .github/
│   └── .golangci.yml                # golangci-lint v2 configuration
├── makefile                         # Build, test, lint, fmt targets
├── README.md
└── slippy-api/                      # Go module
    ├── Dockerfile
    ├── go.mod
    ├── main.go                      # Entrypoint, wiring, graceful shutdown
    ├── main_test.go                 # buildHandler + connectCache + run() tests
    └── internal/
        ├── config/
        │   ├── config.go            # Environment variable loading
        │   └── config_test.go
        ├── domain/
        │   ├── ci_job_log.go        # CIJobLogReader interface, log query/result types
        │   ├── image_tag.go         # ImageTagReader interface, ImageTagResult type
        │   └── slip.go              # SlipReader / SlipWriter interfaces, type aliases
        ├── handler/
        │   ├── ci_job_log_handler.go     # GET /logs/{correlationID}
        │   ├── ci_job_log_handler_test.go
        │   ├── health.go                # GET /health
        │   ├── health_test.go
        │   ├── image_tag_handler.go      # GET /slips/{correlationID}/image-tags
        │   ├── image_tag_handler_test.go
        │   ├── slip_handler.go          # Read routes + error mapping
        │   ├── slip_handler_test.go
        │   ├── slip_write_handler.go    # POST+PUT /v1/slips write routes
        │   └── slip_write_handler_test.go
        ├── infrastructure/
        │   ├── buildinfo.go         # BuildInfoReader (image tags from ci.buildinfo)
        │   ├── buildinfo_test.go
        │   ├── cache.go             # CachedSlipReader (Dragonfly decorator)
        │   ├── cache_test.go
        │   ├── cijob.go             # CIJobLogStore (observability.ciJob queries)
        │   ├── cijob_test.go
        │   ├── ancestry.go          # SlipResolverAdapter (ancestry resolution)
        │   ├── ancestry_test.go
        │   ├── slip_writer.go       # SlipWriterAdapter (wraps *slippy.Client for write ops)
        │   ├── slip_writer_test.go
        │   ├── store.go             # SlipStoreAdapter (read-only adapter)
        │   └── store_test.go
        ├── middleware/
        │   ├── auth.go              # Bearer token auth middleware
        │   └── auth_test.go
        ├── telemetry/
        │   ├── telemetry.go         # OTel SDK init (traces + metrics)
        │   ├── telemetry_test.go
        │   └── testutil.go          # Shared test helpers for OTel
        └── e2e/
            └── e2e_test.go          # Full-stack e2e with testcontainers Redis
```

## Development

### Prerequisites

- Go 1.27+
- Container runtime (Podman or Docker) — for e2e tests
- ClickHouse — for integration/production
- Dragonfly/Redis — optional, for caching

### Build

```bash
make build
```

### Test

```bash
make test
```

This runs all unit, integration, and e2e tests with coverage reporting. The e2e tests use [testcontainers-go](https://github.com/testcontainers/testcontainers-go) to spin up a real Redis container.

To skip e2e tests (no container runtime required):

```bash
cd slippy-api && go test -short ./...
```

### Lint

```bash
make lint
```

Uses [golangci-lint v2](https://golangci-lint.run/) with the configuration at `.github/.golangci.yml`.

### Format

```bash
make fmt
```

### Other Targets

| Target | Description |
|---|---|
| `make clean` | Clean build artifacts and test cache |
| `make tidy` | Run `go mod tidy` |
| `make bump` | Update all dependencies to latest |
| `make check-sec` | Run `govulncheck` for security vulnerabilities |

## Docker

```bash
# From the repository root: the image also needs the slippy/ module.
docker build -f slippy-api/Dockerfile -t slippy-api .

# Both keys are required, must be at least 60 characters, and must differ from each
# other — config.Load refuses to start otherwise. `openssl rand -hex 32` gives 64.
export SLIPPY_API_KEY="$(openssl rand -hex 32)"
export SLIPPY_WRITE_API_KEY="$(openssl rand -hex 32)"

# -e NAME with no value passes the variable through from the environment, so the
# credentials stay out of the command line, the shell history and the process list.
docker run -p 8080:8080 \
  -e SLIPPY_API_KEY \
  -e SLIPPY_WRITE_API_KEY \
  -e CLICKHOUSE_HOSTNAME=clickhouse.example.com \
  -e CLICKHOUSE_USERNAME=slippy \
  -e CLICKHOUSE_PASSWORD \
  -e CLICKHOUSE_DATABASE=ci \
  slippy-api
```

## Key Design Decisions

- **Conditional write mode (partial)**: `buildHandler` registers the 8 write routes only when a `SlipWriterAdapter` is supplied, and the `gateWrites` machinery already tolerates their absence — so a read-only deployment is one env switch away. `run()` does not expose that switch today, and `config.Load` requires `SLIPPY_WRITE_API_KEY`, so every running instance currently serves writes. Splitting the public read replica from an internal write replica is tracked as a follow-up. Using `*slippy.Client` rather than `SlipStore` directly means ancestry resolution, atomic step+history writes, and pipeline config lookups are handled by the library — not reimplemented here.
- **Ancestry resolution**: `SlipResolverAdapter` delegates all commit-based lookups to `slippy.Client.ResolveSlip()`. When a direct ClickHouse lookup returns `ErrSlipNotFound`, the adapter walks backwards through commit history via the GitHub GraphQL API to find an ancestor with a routing slip.
- **Cursor pagination with composite cursor**: The `/logs` endpoint uses a `timestamp|cityHash64` composite cursor to guarantee no data loss when multiple rows share the same nanosecond timestamp. Uses `LIMIT n+1` peek to determine next-page existence without a separate COUNT query.
- **huma v2 + humago**: Code-first API framework with auto-generated OpenAPI 3.1 spec. Uses Go's standard library `net/http.ServeMux` via the humago adapter — no Gin, no Echo.
- **Both API keys must be at least 60 characters**, enforced at startup. They are compared against a caller-supplied bearer token and nothing in the service rate-limits, so a short key is brute-forceable online — `SLIPPY_API_KEY=x` previously booted. The floor is set against the deployed values (read 62, write 64) so it clears production with margin.
- **Failed authentication backs off per client, with a Fibonacci ladder.** Two failures are free; after that a caller is refused for `10s x fib(n-2)`, capped at a 7-day lockout — roughly 25 guesses over two weeks before an address is spent. Only *failures* accrue, so legitimate CI traffic never enters the ladder however much of it there is; a per-key quota would have throttled the whole fleet, since the read key is shared by every onboarded repo. Attempts made while already locked out **count and extend**, so hammering a lockout makes it worse rather than passing the time, and a correct key clears the record immediately. Counters live in Dragonfly because the service runs more than one replica, and the limiter fails **open**: a cache outage disables backoff rather than the API, while auth itself still fails closed. Disabled by default — set `SLIPPY_RATE_LIMIT_ENABLED=true` after confirming the resolved client address. Recovery for a legitimately throttled caller is operational, not temporal: delete the record (`redis-cli DEL rl:auth:<hash>`; the hash is on every rate-limit log line).

- **The client address is resolved from a forgeable header only when the request provably transited a trusted edge.** The one unforgeable anchor is the RIGHTMOST `X-Forwarded-For` entry — the gateway appends its own TCP peer there, so a caller can never move it. When that anchor falls inside `SLIPPY_TRUSTED_PROXY_CIDRS` (the Cloudflare edge), the request came through Cloudflare, which sets `CF-Connecting-IP` to the real client and `403`s any attempt to forge it — so that header (or a right-indexed `X-Forwarded-For` entry) is the client. Off that path — an attacker reaching the gateway directly — only the rightmost entry is believed, so a forged `CF-Connecting-IP` cannot bypass the ladder or pin a victim. Every candidate is validated with `net.ParseIP`; an unattributable request is skipped, never collapsed onto a single shared bucket. With no trusted CIDRs configured the limiter still works but attributes edge traffic coarsely by the edge address — set `SLIPPY_TRUSTED_PROXY_CIDRS` to your edge ranges for per-client attribution. `X-Envoy-External-Address` is never used: it carries the edge address, not the client.

- **The two API keys must differ, enforced at startup**: `config.Load` refuses to return a config where `SLIPPY_API_KEY` equals `SLIPPY_WRITE_API_KEY`. Identical values make the tier split inert and the collapse is invisible at runtime — the middleware's tiering evaluates correctly and simply returns the same answer for both keys, so no request is rejected and nothing is logged. The two populations are meant to be disjoint (the read key is fanned out to service repos via the GitHub Actions templates in `admin/`; the write key belongs to in-cluster pipeline components), so collapsing them hands the Actions-runner population write access to the slip state machine. A pod that refuses to start is recoverable; a silently collapsed authorization boundary is not.
- **Write inputs are bounded in the contract**: every write DTO field carries a `maxLength` (and `components` a `maxItems`), published in the OpenAPI document so callers and the generated client learn the limits from the contract. This is not only hygiene — `reason` and `component_name` are appended to the slip's `state_history` jsonb, which is rewritten whole on each append, so an unbounded field is unbounded quadratic growth in the document the platform treats as the authority on step completion. `promoted_to` and `superseded_by` additionally carry the `correlation_id` character set, which they previously lacked despite *being* correlation IDs.
- **Auth decisions are attributable**: every accept and reject records a `key_fingerprint` — a truncated SHA-256 of the presented token — on both the log line and the auth span. With one shared bearer per tier there is otherwise nothing distinguishing a leaked key from the pipeline's own traffic, and a rotation is invisible. The fingerprint separates key populations without ever recording the credential.
- **Security headers on every response**: a `securityHeaders` wrapper sits *outside* the mux, so it also covers the six adapter-registered spec and docs routes that never enter huma's middleware chain — precisely the routes served without a credential. Sets `X-Content-Type-Options: nosniff`, `Cache-Control: no-store`, `Referrer-Policy: no-referrer`, and a `default-src 'none'; frame-ancestors 'none'` CSP. `/docs` overrides the CSP with huma's own, which pins `script-src`/`style-src` to the Stoplight bundle it loads.
- **Fail-closed bearer auth with constant-time comparison**: Constant-time token comparison prevents timing attacks. An operation that requires no credential is **rejected with 401** unless its route is on the compile-time `publicRoutes` allowlist — currently `GET /health` and `GET /v1/health`, two entries for one handler because the `("", "/v1")` fan-out group registers the probe on both prefixes, so adding a group prefix means adding an entry. The allowlist is keyed on `"METHOD /path"`, the same route identity `net/http.ServeMux` registers, rather than on operation ID: an ID is a nickname that can outlive its route (a rename strands it), and a stranded entry would make any later operation adopting that ID public. It is deliberately not configurable at runtime, so the public surface cannot be widened by an environment variable. `TestBuildHandler_EveryOperationIsSecuredOrAllowlisted` walks the generated OpenAPI document in both directions — no route may be unsecured-and-unallowlisted, and no allowlist entry may be stale.
- **Security declarations must be enforceable, not merely present**: OpenAPI treats an empty security requirement (`{}`) as *optional* auth, so the middleware rejects `Security: [{}]` exactly as it rejects `Security: []` — otherwise "security optional" would route around the fail-closed default into the read tier. Tiering also fails closed: an operation is served at the read tier only when every requirement names exactly `apiKey`, so an unrecognised scheme name (`writeAPIKey`, say) escalates to the write key instead of silently accepting a read key on a mutation. The route audit pins the document's scheme set against `middleware.KnownSecuritySchemes()` so adding a third scheme forces a look at the middleware.
- **Every operation declares its access tier in one table**: `operationTiers` in `main.go` names the tier for all 28 operations and is checked in both directions. It lives in production code rather than the test file because `verifyRouteSecurity` consults it at startup, not only the audit. The inverted tiering above only fails closed for *unrecognised* schemes — `apiKey` is recognised, so a mutating route that declares `apiKeySecurity` is served at the read tier by design, and every other audit assertion passes. That is the likelier mistake, since the eight write registrations are hand-written and `apiKeySecurity` is exported from a sibling file in the same package. The table makes the read tier explicit too, which keeps it self-maintaining and catches the opposite error — an extra requirement added to a working read route turns it `403`. Tiers are never inferred from the HTTP method: `find-by-commits` and `find-all-by-commits` are read-tier `POST`s.
- **Cache decorator pattern**: `CachedSlipReader` wraps any `SlipReader` transparently. Caching is opt-in via environment variables and degrades gracefully if Dragonfly is unavailable.
- **OpenTelemetry**: Full SDK initialisation with traces and metrics via OTLP (gRPC or HTTP). Every layer creates properly-parented spans that waterfall correctly in a trace viewer:
  - **HTTP** — `otelhttp.NewHandler` creates the root request span
  - **Auth** — `auth.validateAPIKey` records scheme, operation, and outcome; `auth.rejectUndeclaredOperation` flags a route that declares no security requirement and is not allowlisted
  - **Handler** — `handler.*` spans capture operation parameters and results
  - **Cache** — `cache.*` spans show cache system, operation, and hit/miss status
  - **ClickHouse** — `clickhouse.*` spans record `db.system`, operation, and query parameters

  The SDK is configured entirely through standard `OTEL_*` environment variables.
- **Graceful shutdown**: `SIGINT`/`SIGTERM` triggers a 15-second graceful shutdown window.
- **No Vault**: All secrets are passed via environment variables, suitable for Kubernetes secret injection.

## Dependencies

| Dependency | Purpose |
|---|---|
| [huma/v2](https://github.com/danielgtaylor/huma) | REST API framework with OpenAPI 3.1 |
| [go-redis/v9](https://github.com/redis/go-redis) | Dragonfly/Redis client |
| [otelhttp](https://pkg.go.dev/go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp) | OpenTelemetry HTTP instrumentation |
| [otlptracegrpc / otlptracehttp](https://pkg.go.dev/go.opentelemetry.io/otel/exporters/otlp/otlptrace) | OTLP trace exporters (gRPC and HTTP) |
| [otlpmetricgrpc / otlpmetrichttp](https://pkg.go.dev/go.opentelemetry.io/otel/exporters/otlp/otlpmetric) | OTLP metric exporters (gRPC and HTTP) |
| [slippy](slippy/) | Routing slip state machine and its Postgres store (in this repository) |
| [goLibMyCarrier/clickhouse](https://github.com/MyCarrier-DevOps/goLibMyCarrier) | ClickHouse configuration and connectivity |
| [testcontainers-go](https://github.com/testcontainers/testcontainers-go) | Container-based e2e testing (test only) |