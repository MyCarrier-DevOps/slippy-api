# Project Instructions for AI Agents

This file provides instructions and context for AI coding agents working on the **slippy-api** repository.

This repo's Go workflow — the idiomatic-Go conventions, the RED-test-first delivery loop, the security preflight, and the coverage gate — is owned by the **go-devkit** plugin (an apm dependency declared in [apm.yml](apm.yml); its machinery is installed outside the repo tree under `apm_modules/` via `apm install`). The go-devkit block below is the authoritative description of that workflow and is kept in sync by `/go-repo-init` — do not edit it by hand. The sections after it record the project-specific facts the plugin cannot know: this repo's module layout, coverage policy, and house rules.

<!-- BEGIN go-devkit -->
## Development workflow (go-devkit)

This repository uses the **go-devkit** Claude Code plugin. The idiomatic Go
conventions this project enforces (naming, error handling, package layout,
concurrency, HTTP clients, testing, security) live in the plugin and are loaded
by the `go-tdd` skill — read them before writing Go code.

For features and bugfixes, use the **`go-tdd`** skill — it drives the full loop:

1. **RED test first (code changes only).** Write a failing table-driven test
   before the implementation, then make it pass, then refactor — confirm it
   fails for the intended reason first. This does **not** apply to meta changes
   (renaming the app / `APPLICATION`, config, docs, dependency bumps); make those
   directly and verify with `/go-verify`.
2. **Preflight before coding.** Run `/go-preflight` (`make check-sec`) after
   planning and before implementing. If `govulncheck` flags a Go standard-library
   CVE, upgrade the toolchain (`brew upgrade go`, or `mise use -g go@latest`)
   before continuing; if it flags a dependency, `make bump`.
3. **Verify after.** Run `/go-verify` when the task is done — it runs `make fmt`,
   `make lint`, `make test`, and the plugin's coverage gate (which reads the CI
   `threshold-total` live so local and CI never drift). On non-main branches it
   finishes with mutation testing (`make mutation`, `mutest -diff origin/main`) —
   surviving mutants mean missing assertions; add tests rather than skip.
4. **The commit is gated.** In checkouts armed by `/go-repo-init`, a pre-commit
   hook re-runs fmt, lint, test, and (on non-main branches, when the run would
   judge exactly what the commit stages) mutation before any `git commit`, and
   blocks the commit until they pass. If the hook reports it skipped mutation,
   that is not a pass — deal with the reason it names. Do not try to bypass
   the gate — fix the failure it reports.

**Pin the Go version to a full patch release, and keep it in sync.** The `go`
directive in the module's `go.mod` (e.g. `go 1.26.5`, not `go 1.26`) and the
builder image in the Dockerfile (`golang:1.26.5`) must name the same patch. CI
intentionally floats on the patch level (`go-version: "1.26"`); bump it by hand
for a new minor or major.
<!-- END go-devkit -->

<!-- BEGIN BEADS INTEGRATION v:1 profile:minimal hash:ca08a54f -->
## Beads Issue Tracker

This project uses **bd (beads)** for issue tracking. Run `bd prime` to see full workflow context and commands.

### Quick Reference

```bash
bd ready              # Find available work
bd show <id>          # View issue details
bd update <id> --claim  # Claim work
bd close <id>         # Complete work
```

### Rules

- Use `bd` for ALL task tracking — do NOT use TodoWrite, TaskCreate, or markdown TODO lists
- Run `bd prime` for detailed command reference and session close protocol
- Use `bd remember` for persistent knowledge — do NOT use MEMORY.md files

## Session Completion

**When ending a work session**, you MUST complete ALL steps below. Work is NOT complete until `git push` succeeds.

**MANDATORY WORKFLOW:**

1. **File issues for remaining work** - Create issues for anything that needs follow-up
2. **Run quality gates** (if code changed) - Tests, linters, builds
3. **Update issue status** - Close finished work, update in-progress items
4. **PUSH TO REMOTE** - This is MANDATORY:
   ```bash
   git pull --rebase
   bd dolt push
   git push
   git status  # MUST show "up to date with origin"
   ```
5. **Clean up** - Clear stashes, prune remote branches
6. **Verify** - All changes committed AND pushed
7. **Hand off** - Provide context for next session

**CRITICAL RULES:**
- Work is NOT complete until `git push` succeeds
- NEVER stop before pushing - that leaves work stranded locally
- NEVER say "ready to push when you are" - YOU must push
- If push fails, resolve and retry until it succeeds
<!-- END BEADS INTEGRATION -->

---

## Build & Test

**Always use Makefile targets, NOT raw `go` / `golangci-lint` commands.** The Makefile encodes the canonical lint config, coverage thresholds, and tool versions used by CI. Raw `go test ./...` may pass while `make test` (and CI) fail because of different flags.

```bash
make lint            # golangci-lint w/ repo config (NOT raw `golangci-lint run`)
make test            # full test suite w/ race + coverage (NOT raw `go test ./...`)
make fmt             # formatters w/ install-tools (NOT raw `gofmt -l`)
make tidy            # go mod tidy across modules
make check-sec       # gosec scan
make build           # build all binaries
make clean           # remove build artifacts
make generate-spec   # regenerate OpenAPI spec
make generate-client # regenerate slippy-client from spec
```

Available targets: `grep -E "^[a-z_-]+:" Makefile`.

**Quick verification (acceptable during iteration):**
```bash
go build ./...   # quick compile check
go vet ./...     # quick static analysis
```

But **final gate before commit MUST be `make lint && make test`** — CI compares against Makefile output.

**Coverage gate (per module): `make test` must satisfy the CI total-coverage threshold (currently 80%).** New code needs tests before you commit — CI fails the build below the gate. If a function is genuinely not unit-testable (`main()`, a thin `realDeps()` wiring closure, a `*pgxpool.Pool` call that needs a live DB), don't lower the threshold: keep the module above it by covering the rest, and make the untestable code thin — extract the real logic behind a small interface so it can be exercised with a fake (see `advisoryLock`/`pgExecer` in `slippy-migrator/run.go`).

**For subagents:** brief them to use `make lint` / `make test` explicitly. Don't let them substitute raw commands. If a target is unfamiliar, list them first via `grep -E "^[a-z_-]+:" Makefile`.

## Architecture Overview

**slippy-api** is an HTTP API service that exposes read and write operations on Slippy routing slips. It is the persistence layer between CI/CD pipeline agents (Slippy CLI) and **Postgres** (the operational slip store); ClickHouse is retained only for the non-slip readers and federated reporting.

```
slippy/              — the state machine library (module github.com/MyCarrier-DevOps/slippy-api/slippy)
  postgres/          — Postgres session and config
  postgresmigrator/  — schema migrator
  slippytest/        — test fixtures
slippy-api/          — main HTTP service (port 8080)
  internal/
    domain/          — interfaces (SlipReader, SlipWriter) + type aliases from the slippy library
    handler/         — Huma v2 HTTP handlers (read: slip_handler, write: slip_write_handler)
    infrastructure/  — adapters: Postgres slip store, Redis cache, SlipWriterAdapter, AncestryAdapter
    config/          — env-based config loading
    middleware/      — auth, tracing
    telemetry/       — OTel setup
    e2e/             — integration tests (testcontainers Redis)
slippy-migrator/     — applies the Postgres schema (PreSync Job)
slippy-client/       — generated OpenAPI Go client (oapi-codegen)
```

Key design: the `SlipWriterAdapter` wraps `slippy.Client` from the in-repo `slippy` module, whose `SlipStore` is now the `PostgresStore` (pgx, direct). Step writes are **atomic** — the library writes the `*_status` column in the same transaction as the component-state upsert and history append — so slippy-api performs no post-write read-modify-write. The ClickHouse-era `hydrateAndPersist`/overlay machinery was removed in the Postgres migration (DEVOPS-127).

## Slippy Library

The core logic lives in this repo, in the `slippy/` module (`github.com/MyCarrier-DevOps/slippy-api/slippy`). It moved here from `goLibMyCarrier` at v1.5.21, together with `postgres` and `postgresmigrator` (DEVOPS-791). `slippy/CLAUDE.md` holds the library's own rules.

- **State machine reference:** `.github/STATE_MACHINE_V3.md`
- **Invariant tests:** `TestClient_AggregateBuildFailurePropagatesSlipFailed`, `TestClient_PromoteSlip_Immutable`, `TestClient_AbandonSlip_Immutable` in `slippy/`
- **Wiring:** `slippy-api/go.mod` and `slippy-migrator/go.mod` use `replace ../slippy`, so a library change needs no release and no bump. Both images build with the repository root as context (see the Dockerfiles).
- **Build filters:** the repo's `build_filters` property must list `slippy/`, or a push that changes only the library builds no image.
- **Integration tests:** the Postgres store's testcontainers suites carry the `integration` build tag. CI runs them in the `integration-test-slippy` job; locally, `cd slippy && go test -tags integration ./...` with a container runtime.
- **Other consumers:** the grafana-dashboards schema test requires this module by pseudo-version.
- **Environment steps (DEVOPS-799):** `is_environment` on a step in the pipeline config turns on two rules for it: a write that names no environment is refused with 422, and the step is frozen once a gate that requires it has completed. The flag lives in the live config (Vault), so deploy the image first and set the flag last. Before you set it, every writer must name its environment, and the Slippy CLI that the workflows pin must accept a frozen write in `post-job` (an older one exits 1 when the step does not show the status it reported). Removing the flag and restarting turns both rules off. `GET /v1/pipeline-config` shows whether it is on. Rules: `.github/STATE_MACHINE_V3.md`, "Environment steps and the freeze".
- **Environment classes (DEVOPS-799):** the `environments` table (migration v9) is the one place that says whether an environment is `dev`, `preprod` or `prod`; callers read it through `GET /v1/environments/{name}`. Do not derive a class from a name anywhere else. `ProbeSchema` requires the table, so roll the migrator image together with the API image or before it. A step write with `"role": "secondary"` (an environment released with another one, as `qa` is with `prod`) is recorded as a component and never sets the step. Deploy this API before a client sends `role`: an older one answers 422 to the unknown field.
- **Dispatch field:** a new `slippy.DispatchIntent` value goes into `DispatchIntents()` and into the `enum` tag on `CreateSlipInput.Body.Dispatch` (`slippy-api/internal/handler/slip_write_handler.go`). `TestCreateSlip_DispatchIntent` fails when the two differ. No test covers the comment on that field: when a PR changes the guard or seeding mechanics in `slippy/push.go` (`emptyRunGuardApplies` ordering, the `failed` carve-out, component seeding in `initializeSlipForPush`), update the comment in the same PR.

The notes below were written as bump checklists while the library lived in goLibMyCarrier. The version numbers are goLibMyCarrier releases. The behaviour they describe still holds. The bump steps no longer apply, except step 8, which is now the "Dispatch field" rule above.

### Slippy Bump Checklist (historical)

When bumping `goLibMyCarrier/slippy` to a new version:

1. `cd slippy-api && go get github.com/MyCarrier-DevOps/goLibMyCarrier/slippy@vX.Y.Z`
2. `go mod tidy`
3. Check if `slippy.SlipStore` interface gained new methods — update `mockSlipStore` in `internal/infrastructure/store_test.go` to implement them. Also `asyncInsertSlipStore` in `internal/e2e/dedup_lock_e2e_test.go`; `z_slipstore_interface_test.go` asserts the interface at compile time so `go vet` names every gap. **v1.3.100 added `Repave`** (DEVOPS-231) and changed `CreateSlipForPush`'s same-commit lookup from `LoadLiveByCommit` to `LoadByCommit` so ended rows are visible for repave — a double whose `LoadByCommit` has no nil-safe default panics.
4. Check `go build ./...` — fix any signature mismatches.
5. Run `go test ./... -short` — fix any test assumptions broken by behavioral changes.
6. Run `make lint` — 0 issues expected.
7. Scan for `PromoteSlip`/`AbandonSlip` call sites followed by step mutations — since v1.3.77, slip.status is preserved after those terminal operations (no longer overwritten by late step events).
8. Check `slippy.DispatchIntent` and the comment on `CreateSlipInput.Body.Dispatch`: see the
   "Dispatch field" rule above.
9. Otherwise no source code changes expected beyond `go.mod`, `go.sum`, and test mocks.

**v1.3.102 adds Postgres migration v5 (`one_slip_per_commit`, DEVOPS-231 Phase B).** No
interface change and no source change here — but deploying this bump is what APPLIES that
migration, because `slippy-migrator`'s default `target-version` is latest. v5 adds
`uq_routing_slips_repo_sha` on `(lower(repository), commit_sha)` plus `ON DELETE CASCADE` FKs
from `slip_component_states` / `slip_ancestry` on `correlation_id`. Two things follow:

- **Do not deploy it to an environment whose cleanup has not run.** v5 refuses a database that
  still holds more than one `routing_slips` row per commit, or any orphan child row, and the
  migrator's per-migration transaction rolls it back — the pre-deploy Job then crash-loops with
  the recorded version stuck at 4, and because ensurers only run after all migrations succeed,
  new step columns and indexes do not land either. `target-version` cannot cap the up-path.
  Recovery is to run the cleanup script (attached to DEVOPS-231) or pin back to a pre-v5 goLib.
  Both dev and prod `ci` were cleaned on 2026-09-09, so this bump is safe for them.
- **Do not pre-create the index or the FKs by hand.** v5 is idempotent by name but asserts by
  shape: it RAISEs unless the object it kept has exactly the expected definition. A same-named
  object of another shape — a `NO ACTION` or `NOT VALID` FK, an index without `lower()`, an
  invalid leftover from a hand-run `CREATE INDEX CONCURRENTLY` — fails the migration by design.

Once v5 is applied, `Create` can return `ErrDuplicateSlip` for a real concurrent same-commit
insert, which arms `handleDuplicateSlipBackstop` in the library for the first time. slippy-api
needs no change for that: it surfaces the library's result as it already does.

**v1.4.0 (DEVOPS-367) — this bump applies Postgres migration v6 and changes boot behaviour.**
Every goLibMyCarrier module releases at one shared version, so bump all of them together in
**both** `slippy-api/go.mod` and `slippy-migrator/go.mod`; bumping `slippy` alone leaves
`postgresmigrator` at its old version, and DEVOPS-344's reachable `ErrMigrationFailed` lives there.

- **Migration v6 (`claimed_from`) is applied by this bump**, the same way v1.3.102 applied v5:
  `slippy-migrator`'s default `target-version` is latest. Every read now selects
  `claimed_from`, so the migrator must have applied v6 before any API pod on the new library
  serves — the startup `ProbeSchema` check refuses to boot otherwise, but the ordering is the
  operator's. v6's down refuses while any slip holds a claim.
- **`SlipStore` gained `ResetSlipInPlace`.** `mockSlipStore` injects it like its other methods.
  `asyncInsertSlipStore` returns `ErrResetUnsupported`, because it models ClickHouseStore's
  surface and ClickHouse returns that — on it the push path falls back to a plain `Create`,
  which that store counts, so a phantom slip cannot hide inside a silent "successful" reset.
- **A config naming a step `slip_claimed` or `slip_released` no longer boots.** The library now
  rejects both at parse with `ErrReservedStepName`, so `LoadPipelineConfig` fails where it used
  to succeed with a boot-time warning. That reverses this service's earlier choice of a warning
  over a boot failure; no shipped config uses either name. The warning's detector,
  `ClaimMarkerStepCollision`, could no longer fire and was removed;
  `TestPipelineConfig_RejectsMarkerStepNames` pins the library's guarantee instead.
- **A step write under a reserved name returns 422**, not 500: the library refuses it inside
  the store, `UpdateStepWithStatus` wraps that in a `*slippy.StepError`, and `mapWriteError`
  maps any `StepError` to 422. `TestMapWriteError_ReservedStepNameIsAClientError` pins it.

**v1.5.5 (DEVOPS-320): this bump applies Postgres migration v7 (`slip_rollbacks`, whose rows carry `message` and `outcome`) and widens the startup probe.**
Bump every goLibMyCarrier module together in both `slippy-api/go.mod` and `slippy-migrator/go.mod`, as for v1.4.0.

- **Migration v7 creates `slip_rollbacks`.** It holds one row per gitops-rollback attempt, with `ON DELETE CASCADE` from `routing_slips` and UNIQUE (correlation_id, workflow); an `argo retry` of a failed rollback replaces that row's outcome. `slippy-migrator` applies it, as it applied v5 and v6.
  - Its FK takes `SHARE ROW EXCLUSIVE` on `routing_slips`, bounded by a 5 s `lock_timeout`. On a busy database the Job can fail on that timeout; re-run it.
  - The ClickHouse mirror (`ci.slip_rollbacks_pg`, `ci_test.slip_rollbacks_pg`) is applied by hand afterwards from `goLibMyCarrier/slippy/clickhouse/slip_rollbacks_pg.sql`. A repave deletes a slip's rows from the mirror, so rollback reporting reads `ci.slip_rollbacks_retained` and `ci_test.slip_rollbacks_retained` instead: ClickHouse copies of the mirror that nothing deletes from, defined with their apply steps in the `MyCarrier-DevOps/grafana-dashboards` repository under `sql/` (DEVOPS-522).
- **`ProbeSchema` now requires `slip_rollbacks`,** so an API pod on this library refuses to boot until the migrator has applied v7. The Job runs first as the PreSync hook; the ordering is the operator's.
- **`SlipStore` is unchanged.** The rollback routes take `domain.RollbackStore`, which `*slippy.PostgresStore` satisfies directly. `z_rollbackstore_interface_test.go` pins that at compile time.
- **Two routes, `/v1` only, behind `gateRollbacks`:**
  - `POST /v1/slips/{correlationID}/rollbacks` (`record-rollback`, write key, 16 KiB body, always `200 {"inserted": bool}`);
  - `GET /v1/slips/{correlationID}/rollbacks` (`list-rollbacks`, read key, `200 {"rollbacks": [...]}`, empty for an unknown slip).

**v1.5.10 (DEVOPS-521): no migration, and `SlipStore` is unchanged.** Bump every goLibMyCarrier module together in both modules, as for v1.4.0. The only slippy change since v1.5.5 is goLibMyCarrier#103 (v1.5.8); the rest is argocdclient, which slippy-api does not import.

- **`SkipStep` refuses a failed canary step.** When the target is `prod_canary` and its recorded status is `failed`, the library returns `ErrSkipOverFailedCanary` inside a `*slippy.StepError` and writes nothing. `skipped` counts as success, so without this the next release's step-0 skip writer (`create-github-release`) would turn a failed canary into `skipped` and `prod_deploy` would pass.
- **The skip route answers 409 for it, not 422.** `mapWriteError` has a sentinel arm above the `StepError` default; `TestMapWriteError` and `TestSkipStep_FailedCanaryStepIsAConflict` pin it. The Slippy CLI does not retry a 409 on `skip-step`.
- **The guard lives in the library's `SkipStep`, so the adapter must call it.** A skip through `UpdateStepWithStatus` would bypass it; `TestSlipWriterAdapter_SkipStep_FailedCanaryStep` fails if the adapter does that.
- **The check is a read and then a write, not one atomic operation.** A failed verdict written between the two can still be overwritten.

**v1.5.11 (DEVOPS-554): no migration, and `SlipStore` is unchanged.** Bump every goLibMyCarrier module together in both modules, as for v1.4.0. The slippy changes are goLibMyCarrier#105. That release also moves every goLibMyCarrier module to `go 1.27.0`, so `go get` raises both modules' `go` line: move them to `go 1.27.3` and both Dockerfiles to `golang:1.27.3` in the same PR, or the 1.26 builder images refuse to build (`GOTOOLCHAIN=local`).

- **`SkipStep` also refuses a failed `prod_deploy` or `prod_tests`,** with the same `ErrSkipOverFailedCanary` and no write. A canary abort's skip would otherwise clear that primary failure. The skip route answers 409 for it, as for a canary step, and the detail names the refused step (`skipOverFailedStepDetail`, pinned by `TestMapWriteError_SkipOverFailedCanaryDetail`). `TestSlipWriterAdapter_SkipStep_FailedCanaryStep` covers each guarded step through the adapter.
- **A canary retry resets the D13 canary skips (scenario H).** Once `prod_canary` is `completed` or `skipped`, `checkPipelineCompletion` returns `prod_deploy`, `prod_tests` and `prod_alert_gate` to `pending` when their latest skip carries a canary reason, whatever the slip status and whatever else has failed. A `POST /v1/slips/{correlationID}/steps/prod_canary/complete` after a canary abort runs the same reset, so `prod_steady_state` then waits until a new release runs those steps or supersedes the slip. Nothing in slippy-api changes for it.

**v1.5.15 (DEVOPS-501): this bump applies Postgres migration v8 (`slip_component_states.claimed_by`) and changes `SlipWriter.StartStep`.**
Bump every goLibMyCarrier module together in both `slippy-api/go.mod` and `slippy-migrator/go.mod`, as for v1.4.0.

- **Migration v8 adds a nullable `claimed_by` column** to `slip_component_states` (no default, no backfill). Every slip read selects it, so the migrator must have applied v8 before any API pod on this library serves: `ProbeSchema` refuses to boot otherwise (`ErrSchemaBehind`), and the ordering is the operator's. Roll the migrator image first, then the API.
- **`SlipWriter.StartStep` takes `claimedBy` as its last argument.** `mockWriter` in `internal/handler/slip_write_handler_test.go` and `stubSlipWriter` in `main_test.go` implement it. The handler reads the optional `claimed_by` of the start body (validated like the claim endpoint's `claimed_by`: 1-128 characters of `A-Za-z0-9._:/-`) and passes it through; complete ignores the field. `SlipStore` is unchanged.
- **Read model:** `Step.ClaimedBy` (`claimed_by`) is returned only while a step started without `component_name` is running; an unclaimed running step omits it. A component-scoped start's claimant lives on that component's row, which no read returns (it shows on that start's `state_history` entry). The PR commits the spec only: main's CI regenerates `slippy-client` and tags it, which it skips when the client is already committed (`docs/contract-regeneration.md`).
- **Compatibility:** the field is optional, so a CLI that does not send it still works against this API. An API without the field answers 422 ("unexpected property") to a CLI that sends it; the Slippy CLI retries once without the claimant, so roll the API before the CLI where you can, and nothing breaks if the order is reversed.

**v1.5.21 (DEVOPS-634): no migration, and `SlipStore` is unchanged.** Bump every goLibMyCarrier module together in both modules, as for v1.4.0. The only slippy changes since v1.5.15 are goLibMyCarrier#124 and a dependency bump. The same change moves the `go` line of all three modules and both Dockerfiles to `go 1.27.4` / `golang:1.27.4` (GO-2026-6859, fixed in 1.27.4), or `make check-sec` fails.

- **Deploy this release only after the rehearsal step has left the live pipeline config on both instances (DEVOPS-635).** Before that, the library's example configs and skip guard no longer match the live config.
- **The library tolerates a step that is not in the loaded config.** Reads and prerequisites follow the loaded config, and a write to an unknown step name returns nil: the store records the event in `slip_component_states` and `state_history` and writes no status column. `STATE_MACHINE_V3.md` has the section "Steps that leave the pipeline config".
- **The migrator never drops a step column.** A step that leaves the config keeps its `<step>_status` column as `NOT NULL DEFAULT 'pending'`, so new slips read `pending` in it.
- **The skip guard covers `prod_canary`, `prod_deploy` and `prod_tests`.** `TestSlipWriterAdapter_SkipStep_FailedCanaryStep` and `TestSkipStep_FailedCanaryStepIsAConflict` pin the set through the adapter and the 409 route.

### Behavioral Notes (v1.3.77+)

- `checkPipelineCompletion` short-circuits on `Completed`, `Abandoned`, `Promoted` (was `Completed` only before v1.3.77). Post-`PromoteSlip`/`AbandonSlip` terminal step events no longer overwrite `slip.status`.
- `UpdateStepWithStatus` calls `checkPipelineCompletion` for terminal pipeline-level step events, so `store.Load` is invoked from within the library. Under Postgres that is a normal atomic read; slippy-api no longer wraps writes in a post-write `Load + Update` (the ClickHouse-era adapter path was removed).
- `slippy.SlipStore` gained `UpdateSlipStatus(ctx, correlationID, status)` — an atomic INSERT SELECT that avoids a full `Load + Update` round-trip when updating only `slip.status`.

## Conventions & Patterns

- Domain interfaces (`SlipReader`, `SlipWriter`) are defined in `internal/domain/` and backed by infrastructure adapters.
- Type aliases in `domain/slip.go` keep handlers decoupled from direct `goLibMyCarrier/slippy` imports.
- Step writes are atomic under Postgres — the library persists the status column, component state, and history in one transaction — so slippy-api performs no post-write hydration/overlay (removed with the ClickHouse backend).
- Mock implementations of `slippy.SlipStore` live in `internal/infrastructure/store_test.go`. The compile-time check `var _ slippy.SlipStore = (*mockSlipStore)(nil)` in `z_slipstore_interface_test.go` will catch interface drift on every build.
- ClickHouse test mocks come from upstream `goLibMyCarrier/clickhouse/clickhousetest` (since the v1.3.100 bump, DEVOPS-343). They were vendored in `internal/testsupport/clickhousetest` while upstream's `MockConn` lacked `InsertFormat`/`QueryFormat` against clickhouse-go/v2 v2.48.0+; goLibMyCarrier#82 fixed that upstream and the vendored copy was deleted.

### The claim is a flag; release ends it once nothing is in flight (DEVOPS-285, DEVOPS-367)

`POST /v1/slips/{correlationID}/claim` exists for callers that adopt a correlation ID they did
not create — pushhookparser's rerunner, and the Slippy CLI pre-job (Slippy#28). An unclaimed
ended slip is repave-eligible, so a same-commit push in the window before the adopter's first
write deletes the row and every later write from that run 404s. Claiming closes the window:
a claimed row is refused by `Repave`, so the push dedups onto the adopter's slip instead.

- **The claim never writes status.** goLibMyCarrier ≥ v1.4.0 performs the whole claim as
  one `SlipStore.ClaimSlip` transaction — lock, expected-status precondition, adoption
  marker, `claimed_from=<current status>` — and leaves `status` exactly as it found it. A
  claimed `failed` slip is still `failed`; the claim is a separate flag, not a status. There
  is no owner recorded, so the flag grants no exclusivity. Do not reintroduce a `Load` before
  the claim in the adapter, and do not expect a claim to move a slip to `in_progress`.
- **`if_status` is a compare-and-set on the slip's CURRENT status, whether or not a claim is
  already held.** The body may carry the statuses the caller agrees to claim out of, and the
  store enforces them in the same transaction as the write — against the status the row reads
  NOW, claimed or not. Omit it to claim out of any status EXCEPT one whose run has a step or
  component **in flight** (running or held): adopting a running run silently is how a rerun
  dispatches on top of a pipeline already executing, and a recorded claim is no exemption from
  that refusal. A caller that means to adopt a running run names the status in `if_status` —
  the CLI pre-job names every non-terminal status. A mismatch is 409
  (`ErrClaimPreconditionFailed`) with nothing written: the caller decided on a stale read and
  must re-read, not retry. A slip with an empty status is refused outright.
  That refusal reads the STEP AND AGGREGATE COLUMNS, not the status name (goLibMyCarrier
  ≥ v1.4.0, PR #87 finding j3). It used to read `IsLive() && status != pending`, which was
  wrong both ways: a slip keeps `pending` for its whole run, so a pending slip with steps
  running was admitted; and an `in_progress` slip between one step's post-job and the next
  step's pre-job has nothing running, so refusing it blocked a legitimate adoption.
  The idempotent repeat sits BEHIND that check, not in front of it: once `if_status` agrees to
  the current status, an existing claim is a no-op rather than a conflict. So the rerunner's
  retry after a lost response claims when nothing was dispatched — the status has not moved —
  and is REFUSED once a POST-JOB has reported, because the dispatch it is retrying already
  happened. (An earlier round compared `if_status` against the recorded prior instead, which
  let a second rerun request dispatch onto a live run; PR #87 round 6 reverted that.)
- **`POST /v1/slips/{correlationID}/claim` answers 200 `{claimed, prior, in_flight}`**,
  symmetric with the release. `claimed: true` means THIS call recorded the claim;
  `claimed: false` means one was already held and the call wrote nothing — a success, not a
  conflict, and the normal outcome for every pre-job of a run after the first. `prior` is the
  status the claim was taken out of: the current status on a fresh claim, the recorded
  `claimed_from` on a repeat. The slip is claimed on return either way, so a caller that only
  needs the row protected can ignore the body.
  **A caller that must not duplicate work branches on `in_flight`, NOT on `claimed`.** `if_status`
  is not the double-dispatch guard, whatever an earlier round's comments said: a pre-job's
  `StartStep` writes `running`, which is not terminal, so the pipeline-completion reconcile is
  never reached and a slip dispatched out of `failed` still READS `failed` until its first
  post-job — minutes, for a build. A second rerun message in that window sends the same
  `if_status`, passes the same compare-and-set and gets the same `claimed: false` as a retry
  whose response was lost before anything dispatched. `in_flight` — the step and aggregate
  columns, read under the same row lock as the claim — is what separates them:
  `claimed:false` + `in_flight:true` means another run is executing against this slip and the
  caller must NOT dispatch; `claimed:false` + `in_flight:false` is the window where dispatching
  is the recovery (PR #87 seventh review). Known residual, tracked separately: two adopters
  arriving between a claim and its pre-job's `StartStep` both read `in_flight:false` and both
  dispatch; closing that needs a per-message claim identity end to end, and `claimed_by` is
  audit only.
  The 200 **replaced a 204**, so a client must accept both while the rollout is in flight (the
  Slippy CLI and pushhookparser do). `in_flight` is a plain (non-optional) bool in the
  generated client, so **a missing `in_flight` decodes as `false`** — and that is the rule, not
  a gap to work around. It is what pushhookparser's client does (`pkg/slippy/http_client.go`,
  which also returns `false` on the legacy 204 arm), and the two must agree or a caller reading
  this doc and a caller reading that code would branch differently on the same response.
  The rollout reason is why `false` is the right default rather than "unknown": an absent field
  means the API predates it, and an API that predates it also predates the evidence behind it,
  so a caller that reads `false` behaves exactly as it did before the field existed — it
  dispatches. The new refusal therefore engages only once the API that can actually see the
  in-flight evidence is deployed, and never on a stale client talking to a new API (that
  direction sends the field; the client simply ignores what it does not know). Do not invent a
  three-valued reading.
- **`POST /v1/slips/{correlationID}/release` answers 200 `{released, status}`.** It clears
  `claimed_from` and appends a `slip_released` marker, never touching the status; `status` is
  the slip's status at decision time and is reported on **both** arms, because the store reads
  it under the same lock it decides on. While any step or aggregate component of the run is
  still running or held (the library's own `push_parsed` excepted) the store KEEPS the claim
  and writes nothing, returning `slippy.ReleaseOutcome{Released: false}` — not an error, since
  every post-job releases on exit and all but the last one take that arm. `ErrRunInFlight` is
  gone from the library; there is no sentinel to map. A slip with no claim is 409
  (`ErrNotClaimed`); a terminal status write ends a claim on its own, so 409 after a completed
  run is the normal outcome, not a fault. 404 for a missing slip.
  The **wire contract is unchanged** by that library change (`released` plus `status`, 200
  either way), so no consumer needs a coordinated release; `status` is simply now populated on
  the held arm too.
- **The claim outlives status writes, and terminal writes end it.** A step failure writes
  `failed` over whatever the status was; `claimed_from` stays set and `Repave` refuses the
  row (`ErrSlipWentLive`, deduplicated onto by the push path) until the claim ends — by a
  release, or by the library's `UpdateSlipStatus` on a terminal status, which is the ONE
  write path that ends a claim (neither `Create` nor the full-row `Update` touches the
  column, whatever status the caller's snapshot carries). Nothing about the claim is
  time-based; there is no expiry. When a run dies and never releases, the **stuck step holds
  the claim**: resolve it (`POST /v1/slips/{id}/steps/{step}/complete`, or fail or skip it)
  and then release, which now finds nothing in flight. `POST /v1/slips/{id}/abandon` also
  ends it on a NON-terminal slip; on an already-terminal one it is a deliberate no-op and
  clears nothing.
- **Deploy order: API first, with one exception for this change.** A client that sends
  `if_status`, or reads `released` off `/release`, before this API is deployed gets a 422, a
  404, or a 204 with no body; for a claim that means nothing dispatched. The exception is
  pushhookparser#55, which deploys **ahead** of this API, because the two orders are not
  equivalent for the rerunner. The new rerunner against the old API gets a 422 before the
  handler runs, so nothing is written, and it reports the refusal on the PR. The old rerunner
  against this API takes the claim, then rejects the 200 (it expects 204) and dispatches
  nothing, leaving a claim with no run behind it. Every other consumer, including the Slippy
  CLI (#28), deploys after the API as usual.
- **The API refuses to start against a database behind migration v6.** `claimed_from` is
  selected by every read path in the library, so an API pod ahead of its database would
  answer every slip operation with Postgres 42703. `run()` calls `ProbeSchema` right after
  building the store and returns a fatal error while any selected column is missing, so the
  pod exits and Kubernetes restarts it until the schema is there. The probe is on
  `slippy.SlipStore` (and `slippy.Client`) as of DEVOPS-367, so it is reachable through the
  abstraction rather than only on the concrete Postgres store, and it now checks the WHOLE
  select column list — every configured step's column as well as `claimed_from` — so a
  pipeline-config step deployed ahead of its migration is caught by the same gate. The
  nil-UUID `Load` that follows it in `run()` is a redundant second check kept as defence in
  depth — it exercises the real read path (the generated SELECT and its scan destinations)
  rather than the catalogue — not a gap-filler for a column class `ProbeSchema` misses. The
  **slippy-migrator Job must run first** — it owns the schema via its PreSync hook, and this
  probe is what makes that ordering enforced rather than assumed. A crash-looping API right
  after a goLib bump is this check, not a broken image: apply v6.
- **Marker step names are the library's.** `claimMarkerStep` and `releaseMarkerStep` alias
  `slippy.ClaimMarkerStep` / `slippy.ReleaseMarkerStep`; `ClaimMarkerStepCollision` checks
  both against the live pipeline config at boot. Do not rename them here.

### Removed: Read-Your-Own-Writes Overlay (ClickHouse-era)

The `overlayPipelineStep` / `hydrateAndPersist` read-your-own-writes overlay was **removed** in
the Postgres migration (DEVOPS-127). It existed only to work around ClickHouse `async_insert`
visibility: a row inserted by a library call might not be visible to the immediately following
`SELECT`, so a `Load + Update` could write back a stale status and violate I5 (materialization
consistency).

Under Postgres this cannot happen — a committed write is immediately visible (MVCC) and the
library writes the status column atomically in the same transaction as the component-state
upsert. **Do NOT reintroduce a post-INSERT `Load + Update` (or any equivalent overlay) in
slippy-api.** The sibling aggregate-step fix (`overlayComponentState` in goLibMyCarrier) is
likewise unnecessary for the Postgres store. `STATE_MACHINE_V3.md` §I5 still documents the
invariant itself; only the ClickHouse-specific workaround is gone.
