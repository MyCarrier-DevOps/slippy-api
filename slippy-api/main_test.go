package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/MyCarrier-DevOps/slippy-api/slippy"

	"github.com/alicebob/miniredis/v2"
	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ch "github.com/MyCarrier-DevOps/goLibMyCarrier/clickhouse"

	"github.com/MyCarrier-DevOps/slippy-api/internal/config"
	"github.com/MyCarrier-DevOps/slippy-api/internal/domain"
	"github.com/MyCarrier-DevOps/slippy-api/internal/infrastructure"
	"github.com/MyCarrier-DevOps/slippy-api/internal/middleware"
)

// runTestReadKey / runTestWriteKey are realistic-length credentials for tests that go
// through config.Load, which enforces a 60-character floor. Handler-level fixtures build
// *config.Config directly and are unaffected.
const (
	runTestReadKey  = "run-test-read-key-00000000000000000000000000000000000000000000"
	runTestWriteKey = "run-test-write-key-0000000000000000000000000000000000000000000"
)

// --- Stub SlipReader for tests ---

// stubSlipReader implements domain.SlipReader with hardcoded test data.
type stubSlipReader struct {
	slips map[string]*domain.Slip
}

func newStubSlipReader() *stubSlipReader {
	return &stubSlipReader{slips: map[string]*domain.Slip{
		"test-corr-001": {
			CorrelationID: "test-corr-001",
			Repository:    "org/my-service",
			Branch:        "main",
			CommitSHA:     "abc123",
		},
	}}
}

func (s *stubSlipReader) Load(_ context.Context, correlationID string) (*domain.Slip, error) {
	slip, ok := s.slips[correlationID]
	if !ok {
		return nil, errors.New("not found")
	}
	return slip, nil
}

func (s *stubSlipReader) LoadByCommit(_ context.Context, _, _ string) (*domain.Slip, error) {
	return nil, errors.New("not implemented")
}

func (s *stubSlipReader) LoadByCommitExact(_ context.Context, _, _ string) (*domain.Slip, error) {
	return nil, errors.New("not implemented")
}

func (s *stubSlipReader) FindByCommits(_ context.Context, _ string, _ []string) (*domain.Slip, string, error) {
	return nil, "", errors.New("not implemented")
}

func (s *stubSlipReader) FindAllByCommits(_ context.Context, _ string, _ []string) (domain.FindAllResult, error) {
	return domain.FindAllResult{}, errors.New("not implemented")
}

// --- Stub readers for optional handlers (used in spec generation) ---

type stubImageTagReader struct{}

func (s *stubImageTagReader) ResolveImageTags(_ context.Context, _ string) (*domain.ImageTagResult, error) {
	return &domain.ImageTagResult{}, nil
}

type stubSlipWriter struct{}

func (s *stubSlipWriter) CreateSlipForPush(
	_ context.Context,
	opts domain.PushOptions,
) (*domain.CreateSlipResult, error) {
	return &domain.CreateSlipResult{Slip: &domain.Slip{CorrelationID: opts.CorrelationID}}, nil
}
func (s *stubSlipWriter) StartStep(_ context.Context, _, _, _, _ string, _ domain.StepEnvironment) error {
	return nil
}
func (s *stubSlipWriter) CompleteStep(_ context.Context, _, _, _ string, _ domain.StepEnvironment) error {
	return nil
}
func (s *stubSlipWriter) FailStep(_ context.Context, _, _, _, _ string, _ domain.StepEnvironment) error {
	return nil
}
func (s *stubSlipWriter) SkipStep(_ context.Context, _, _, _, _ string, _ domain.StepEnvironment) error {
	return nil
}
func (s *stubSlipWriter) SetComponentImageTag(_ context.Context, _, _, _ string) error {
	return nil
}
func (s *stubSlipWriter) PromoteSlip(_ context.Context, _, _ string) error { return nil }
func (s *stubSlipWriter) AbandonSlip(_ context.Context, _, _ string) error { return nil }
func (s *stubSlipWriter) ClaimSlip(
	_ context.Context,
	_ string,
	_ []slippy.SlipStatus,
	_, _ string,
) (domain.ClaimOutcome, error) {
	return domain.ClaimOutcome{Claimed: true}, nil
}
func (s *stubSlipWriter) ReleaseClaim(
	_ context.Context,
	_, _, _ string,
) (domain.ReleaseOutcome, error) {
	return domain.ReleaseOutcome{Released: true}, nil
}

type stubEnvironments struct{}

func (stubEnvironments) ResolveEnvironment(_ context.Context, name string) (domain.Environment, error) {
	return domain.Environment{Name: name, Class: "dev", Source: "default"}, nil
}

type stubRollbackStore struct{}

func (s *stubRollbackStore) RecordRollback(_ context.Context, _ domain.RollbackRecord) (bool, error) {
	return true, nil
}

func (s *stubRollbackStore) ListRollbacks(_ context.Context, _ string) ([]domain.RollbackRecord, error) {
	return []domain.RollbackRecord{}, nil
}

type stubCIJobLogReader struct{}

func (s *stubCIJobLogReader) QueryLogs(_ context.Context, _ *domain.CIJobLogQuery) (*domain.CIJobLogResult, error) {
	return &domain.CIJobLogResult{}, nil
}

type stubAutomationTestResultsReader struct{}

func (s *stubAutomationTestResultsReader) QueryAutomationTestResults(
	_ context.Context,
	_ *domain.AutomationTestResultsQuery,
) (*domain.AutomationTestResultsResult, error) {
	return &domain.AutomationTestResultsResult{}, nil
}

type stubAutomationTestsReader struct{}

func (s *stubAutomationTestsReader) QueryTestsByCorrelation(
	_ context.Context,
	_ *domain.AutomationTestsByCorrelationQuery,
) (*domain.AutomationTestsResult, error) {
	return &domain.AutomationTestsResult{}, nil
}

func (s *stubAutomationTestsReader) LoadTestByCorrelation(
	_ context.Context,
	_ *domain.LoadTestByCorrelationQuery,
) (*domain.AutomationTestResult, error) {
	return nil, domain.ErrTestNotFound
}

// --- buildHandler tests ---

func TestBuildHandler_HealthEndpoint(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{cfg: cfg, reader: reader})
	require.NoError(t, err)
	require.NotNil(t, h)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var body map[string]string
	require.NoError(t, json.NewDecoder(w.Body).Decode(&body))
	assert.Equal(t, "ok", body["status"])
}

func TestBuildHandler_AuthRequired(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{cfg: cfg, reader: reader})
	require.NoError(t, err)

	// Request without auth header should be rejected
	req := httptest.NewRequest(http.MethodGet, "/slips/test-corr-001", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func TestBuildHandler_AuthSuccess(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{cfg: cfg, reader: reader})
	require.NoError(t, err)

	// Request with valid auth header should succeed
	req := httptest.NewRequest(http.MethodGet, "/slips/test-corr-001", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var slip domain.Slip
	require.NoError(t, json.NewDecoder(w.Body).Decode(&slip))
	assert.Equal(t, "test-corr-001", slip.CorrelationID)
}

func TestBuildHandler_OpenAPISpec(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{cfg: cfg, reader: reader})
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var spec map[string]any
	require.NoError(t, json.NewDecoder(w.Body).Decode(&spec))

	info, ok := spec["info"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "Slippy API", info["title"])
	assert.Equal(t, "API for CI/CD routing slips", info["description"])
}

// --- v1 versioned endpoint tests ---

func TestBuildHandler_V1HealthEndpoint(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{cfg: cfg, reader: reader})
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/v1/health", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var body map[string]string
	require.NoError(t, json.NewDecoder(w.Body).Decode(&body))
	assert.Equal(t, "ok", body["status"])
}

func TestBuildHandler_V1AuthRequired(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{cfg: cfg, reader: reader})
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/v1/slips/test-corr-001", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func TestBuildHandler_V1AuthSuccess(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{cfg: cfg, reader: reader})
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/v1/slips/test-corr-001", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var slip domain.Slip
	require.NoError(t, json.NewDecoder(w.Body).Decode(&slip))
	assert.Equal(t, "test-corr-001", slip.CorrelationID)
}

func TestBuildHandler_OpenAPISpecContainsV1Routes(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{cfg: cfg, reader: reader})
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var spec map[string]any
	require.NoError(t, json.NewDecoder(w.Body).Decode(&spec))

	paths, ok := spec["paths"].(map[string]any)
	require.True(t, ok)

	// Verify both unversioned (legacy) and v1 paths exist
	assert.Contains(t, paths, "/health")
	assert.Contains(t, paths, "/v1/health")
	assert.Contains(t, paths, "/slips/{correlationID}")
	assert.Contains(t, paths, "/v1/slips/{correlationID}")
}

// --- Startup route-security guard ---

// TestVerifyRouteSecurity covers the boot-time guard directly, with routes
// buildHandler cannot be made to register.
//
// The guard exists because the equivalent CI assertion can be bypassed: the branch
// ruleset requires the unit-test check on main but carries bypass actors with
// bypass_mode "always". The failure it prevents is an in-place path rename that leaves
// publicRoutes pointing at the old path — the renamed health routes are registered,
// declare no Security, and are not allowlisted, so they 401 to kubelet's liveness and
// readiness probes on every replica at once.
func TestVerifyRouteSecurity(t *testing.T) {
	newTestAPI := func(t *testing.T, op huma.Operation) huma.API {
		t.Helper()
		api := humago.New(http.NewServeMux(), huma.DefaultConfig("Test", "1.0.0"))
		huma.Register(api, op, func(_ context.Context, _ *struct{}) (*struct{ Body string }, error) {
			return &struct{ Body string }{Body: "ok"}, nil
		})
		return api
	}

	t.Run("allowlisted route passes", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "health-check", Method: http.MethodGet, Path: "/health",
		})
		assert.NoError(t, verifyRouteSecurity(api, nil))
	})

	t.Run("secured route passes", func(t *testing.T) {
		// Must use a listed operation ID: an unlisted one now trips the unlisted arm.
		api := newTestAPI(t, huma.Operation{
			OperationID: "get-slip", Method: http.MethodGet, Path: "/slips/{correlationID}",
			Security: []map[string][]string{{"apiKey": {}}},
		})
		assert.NoError(t, verifyRouteSecurity(api, nil))
	})

	// A registered operation with no operationTiers row is never tier-checked: the map
	// lookup yields the zero policy, whose tier is "" and never matches tierWrite. So a
	// mutation that was copy-pasted with apiKeySecurity AND never added to the table —
	// one author, one lapse — boots and serves mutations to the read key.
	t.Run("unlisted operation fails", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "delete-slip", Method: http.MethodDelete, Path: "/v1/slips/{correlationID}",
			Security: []map[string][]string{{"apiKey": {}}},
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "DELETE /v1/slips/{correlationID}")
		assert.Contains(t, err.Error(), "absent from operationTiers")
	})

	// A public-tier row whose route was renamed AND given a Security declaration. Each
	// half alone is caught (by the stale arm and the contradicted arm respectively); the
	// combination slips between them, and the result is a 401 to both kubelet probes.
	t.Run("public-tier row demanding a credential fails", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "health-check", Method: http.MethodGet, Path: "/healthz",
			Security: []map[string][]string{{"apiKey": {}}},
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "GET /healthz")
		assert.Contains(t, err.Error(), "public-tier")
	})

	// The mirror of the public-tier check, and the only one of the pair whose failure is
	// an OPEN ROUTE rather than an outage: a row that is not public-tier, at a route that
	// IS allowlisted, declaring no Security. Case 2 skips it (the route is allowlisted),
	// and the tier arms only fire for tierPublic and tierWrite — so a read-tier operation
	// lands on the allowlist and serves to anyone while the inventory says it needs a key.
	t.Run("non-public-tier row served with no credential fails", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "get-slip", Method: http.MethodGet, Path: "/health",
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "GET /health")
		assert.Contains(t, err.Error(), "no credential")
	})

	// Every class is reported, not just the first: under a boot guard each hidden class
	// costs a full build-and-deploy cycle to discover.
	t.Run("multiple classes are all reported", func(t *testing.T) {
		mux := http.NewServeMux()
		api := humago.New(mux, huma.DefaultConfig("Test", "1.0.0"))
		register := func(op huma.Operation) {
			huma.Register(api, op, func(_ context.Context, _ *struct{}) (*struct{ Body string }, error) {
				return &struct{ Body string }{Body: "ok"}, nil
			})
		}
		register(huma.Operation{ // unlisted
			OperationID: "delete-slip", Method: http.MethodDelete, Path: "/v1/slips/{id}",
			Security: []map[string][]string{{"apiKey": {}}},
		})
		register(huma.Operation{ // mistiered
			OperationID: "create-slip", Method: http.MethodPost, Path: "/v1/slips",
			Security: []map[string][]string{{"apiKey": {}}},
		})

		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "absent from operationTiers")
		assert.Contains(t, err.Error(), "does not name them read or public")
	})

	t.Run("renamed health route fails", func(t *testing.T) {
		// The exact shape the guard exists for: allowlist still says /health.
		api := newTestAPI(t, huma.Operation{
			OperationID: "health-check", Method: http.MethodGet, Path: "/healthz",
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "GET /healthz")
		assert.Contains(t, err.Error(), "publicRoutes")
	})

	t.Run("optional security is not a credential requirement", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "get-optional", Method: http.MethodGet, Path: "/optional",
			Security: []map[string][]string{{}},
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "GET /optional")
	})

	t.Run("non-GET verbs are walked", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "post-thing", Method: http.MethodPost, Path: "/thing",
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "POST /thing")
	})

	// The converse of "renamed health route": the route keeps its allowlisted
	// method+path but gains a Security declaration. The middleware consults
	// publicRoutes only for operations that require no credential, so the allowlist
	// entry goes dead and the route 401s every caller — the same total, simultaneous
	// probe outage the guard exists to prevent, arriving from the other direction.
	t.Run("allowlisted route that demands a credential fails", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "health-check", Method: http.MethodGet, Path: "/health",
			Security: []map[string][]string{{"apiKey": {}}},
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "GET /health")
		// Both 401 classes mention publicRoutes and interpolate the route, so assert on
		// the phrase unique to this one — otherwise a swap of the two case bodies would
		// pass here while handing the operator the exactly-inverted remediation.
		assert.Contains(t, err.Error(), "declare a Security requirement",
			"must be diagnosed as allowlisted-but-secured, not as undeclared")
	})

	// A write-tier operation served at the read tier is silent privilege escalation:
	// the route still works, so nothing surfaces, while SLIPPY_API_KEY gains a
	// mutation. Unlike the outage cases this one is caught only by asserting the
	// declared scheme against the tier the route is supposed to be served at.
	t.Run("write-tier operation declaring only apiKey fails", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "create-slip", Method: http.MethodPost, Path: "/v1/slips",
			Security: []map[string][]string{{"apiKey": {}}},
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "POST /v1/slips")
		assert.Contains(t, err.Error(), "writeApiKey")
	})

	t.Run("write-tier operation declaring writeApiKey passes", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "create-slip", Method: http.MethodPost, Path: "/v1/slips",
			Security: []map[string][]string{{"writeApiKey": {}}},
		})
		assert.NoError(t, verifyRouteSecurity(api, nil))
	})

	// policy.tier is a free-form string and check (6) used to fire only on tier ==
	// tierWrite, so a typo matched no arm at all: the row was listed, satisfying (3), and
	// then never tier-checked — silently removing the one automated check against a
	// mutation declaring apiKeySecurity. Escalation needs this defect AND a copy-pasted
	// apiKeySecurity, which is exactly the second defect this check exists to catch.
	t.Run("row naming an unrecognised tier fails", func(t *testing.T) {
		const opID = "zz-typo-tier"
		operationTiers[opID] = operationPolicy{"wrote", gateAlways}
		t.Cleanup(func() { delete(operationTiers, opID) })

		api := newTestAPI(t, huma.Operation{
			OperationID: opID, Method: http.MethodPost, Path: "/v1/zz-typo",
			Security: []map[string][]string{{"apiKey": {}}},
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "POST /v1/zz-typo")
		assert.Contains(t, err.Error(), "does not name them read or public")
	})

	// A read-tier row still short-circuits check (6), so the deliberate decision not to
	// verify read-tier declarations at boot survives stating the check negatively.
	t.Run("read-tier operation declaring writeApiKey passes", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "get-slip", Method: http.MethodGet, Path: "/slips/{id}",
			Security: []map[string][]string{{"writeApiKey": {}}},
		})
		assert.NoError(t, verifyRouteSecurity(api, nil))
	})

	// Checks (5) and (6) are both true for a write-tier row on an allowlisted route
	// declaring no Security. While (6) sat inside the exclusive switch only (5) reported,
	// so the operator added Security, redeployed, and only then learned it named the wrong
	// scheme — the one-class-per-boot cost errors.Join exists to avoid.
	t.Run("allowlisted write-tier route with no Security reports both classes", func(t *testing.T) {
		const opID = "zz-open-write"
		operationTiers[opID] = operationPolicy{tierWrite, gateAlways}
		t.Cleanup(func() { delete(operationTiers, opID) })

		api := newTestAPI(t, huma.Operation{
			OperationID: opID, Method: http.MethodGet, Path: "/health",
		})
		err := verifyRouteSecurity(api, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "require no credential",
			"the open-route class must still report")
		assert.Contains(t, err.Error(), "does not name them read or public",
			"the mistier class must no longer be masked by the open-route class")
	})

	// The reverse direction: a row whose gate is up but which matches no registered
	// operation is stale, and stale rows silently narrow every other check read against
	// the table.
	t.Run("stale row with a live gate fails", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "health-check", Method: http.MethodGet, Path: "/health",
		})
		err := verifyRouteSecurity(api, map[string]bool{gateAlways: true})
		require.Error(t, err)
		// v1-health-check and the ten other gateAlways rows are unregistered here.
		assert.Contains(t, err.Error(), "v1-health-check")
		assert.Contains(t, err.Error(), "stale row")
	})

	// Degraded boot (ClickHouse unavailable) leaves four collaborators nil and their
	// routes unregistered. main.go documents that as supported, so rows behind a gate
	// that is down must not fail the boot — otherwise the guard converts a fallback into
	// a crashloop, inverting the availability benefit it exists to provide.
	t.Run("rows behind a down gate are tolerated", func(t *testing.T) {
		api := newTestAPI(t, huma.Operation{
			OperationID: "health-check", Method: http.MethodGet, Path: "/health",
		})
		// Every gate down, including gateAlways, so no row is expected to be present.
		assert.NoError(t, verifyRouteSecurity(api, map[string]bool{}))
	})

	// The partial wiring buildHandler's own doc comment documents as supported: the
	// run-summary reader present, the per-test drill-down reader absent.
	// RegisterAutomationTestResultsRoutes registers the parent route unconditionally and
	// the two drill-downs behind `h.testsReader != nil`, so those two rows need their own
	// gate. Conflating them made this shape refuse to boot — and nothing caught it,
	// because every other fixture supplies both readers together.
	t.Run("automation drill-down reader absent is accepted", func(t *testing.T) {
		cfg := &config.Config{APIKey: "test-key", WriteAPIKey: "write-key", Port: 8080}
		h, err := buildHandler(handlerDeps{
			cfg:                         cfg,
			reader:                      newStubSlipReader(),
			writer:                      &stubSlipWriter{},
			imageTagReader:              &stubImageTagReader{},
			ciJobLogReader:              &stubCIJobLogReader{},
			automationTestResultsReader: &stubAutomationTestResultsReader{},
			automationTestsReader:       nil, // drill-down routes not registered
		})
		require.NoError(t, err,
			"the parent-reader-only wiring is documented as supported and must still boot")
		require.NotNil(t, h)
	})

	// Every gate an operationTiers row names must be a declared constant, or the
	// stale-row check skips that row forever.
	t.Run("every tier row names a known gate", func(t *testing.T) {
		// gateStatus(handlerDeps{}) rather than a parallel set of names: its keys ARE the
		// declared gates, so this exercises the real object the registration branches use.
		require.NoError(t, verifyGateNames(gateStatus(handlerDeps{})))
	})

	// A gate constant that exists but was never given a gateStatus entry reads as
	// permanently down, so the stale-row check skips its rows forever. Before gateStatus
	// was the single definition, nothing compared the const block to the live map and this
	// was silent.
	t.Run("row naming a gate absent from gateStatus fails", func(t *testing.T) {
		const opID = "zz-unknown-gate"
		operationTiers[opID] = operationPolicy{tierRead, "readerNobodyDeclared"}
		t.Cleanup(func() { delete(operationTiers, opID) })

		err := verifyGateNames(gateStatus(handlerDeps{}))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "readerNobodyDeclared")
	})

	// The degraded shape buildHandler actually produces: ClickHouse-backed readers nil,
	// writes still wired.
	t.Run("degraded ClickHouse boot is accepted", func(t *testing.T) {
		cfg := &config.Config{APIKey: "test-key", WriteAPIKey: "write-key", Port: 8080}
		h, err := buildHandler(handlerDeps{
			cfg:    cfg,
			reader: newStubSlipReader(),
			writer: &stubSlipWriter{},
			// ClickHouse-backed collaborators stay nil.
		})
		require.NoError(t, err, "a ClickHouse outage must not stop the Postgres slip API from booting")
		require.NotNil(t, h)
	})

	// The subtest above leaves the ClickHouse collaborators out entirely, which yields
	// genuinely nil interfaces. run() does something different: it holds a
	// *clickhouse.ClickhouseSession and converts it into the interface the readers take. A nil
	// *pointer* stored in an interface is NOT a nil interface, so without
	// clickHouseSessionOrNil run()'s `chSession != nil` guard would read true during an outage
	// and build all four readers over the nil session, putting their gates up.
	//
	// Both subtests compare with ==, not require.Nil: testify's Nil reflects through the
	// interface and passes for a typed nil, which is exactly the value being guarded against.
	t.Run("a failed ClickHouse connection yields a nil session interface", func(t *testing.T) {
		var failed *ch.ClickhouseSession // exactly what run() holds when the dial fails

		sess := clickHouseSessionOrNil(failed, errors.New("dial tcp: connection refused"))
		assert.True(t, sess == nil, "a failed dial must produce a nil interface, not a typed nil")
	})

	// The same trap without an error: a nil session and nil error still must not read as live.
	t.Run("a nil session with no error yields a nil session interface", func(t *testing.T) {
		var failed *ch.ClickhouseSession

		sess := clickHouseSessionOrNil(failed, nil)
		assert.True(t, sess == nil, "a nil session must produce a nil interface, not a typed nil")
	})
}

// TestBuildHandler_PassesStartupRouteSecurityGuard proves the guard is actually wired
// into buildHandler for the shipped route set, not merely defined.
func TestBuildHandler_PassesStartupRouteSecurityGuard(t *testing.T) {
	require.NotNil(t, buildFullyWiredHandler(t, nil))
}

// --- Route security audit ---

// fetchOpenAPISpec serves GET /openapi.json against h and decodes the document.
func fetchOpenAPISpec(t *testing.T, h http.Handler) map[string]any {
	t.Helper()

	req := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)

	var spec map[string]any
	require.NoError(t, json.NewDecoder(w.Body).Decode(&spec))
	return spec
}

// buildFullyWiredHandler builds the handler with every route-registering dependency
// supplied, so the OpenAPI document covers every operation buildHandler can register.
//
// pipelineCfg is nil, which is not an omission: main.go registers the pipeline-config
// and step-prerequisites routes unconditionally, so their operations appear in the
// document either way. Only the handlers guarded by a nil check need supplying.
//
// mux may be nil, in which case buildHandler creates its own;
// TestBuildHandler_CredentialFreeSurfaceIsClosed passes a recording mux.
func buildFullyWiredHandler(t *testing.T, mux humago.Mux) http.Handler {
	t.Helper()

	cfg := &config.Config{APIKey: "test-key", WriteAPIKey: "write-key", Port: 8080}
	h, err := buildHandler(handlerDeps{
		cfg:                         cfg,
		mux:                         mux,
		reader:                      newStubSlipReader(),
		writer:                      &stubSlipWriter{},
		imageTagReader:              &stubImageTagReader{},
		ciJobLogReader:              &stubCIJobLogReader{},
		automationTestResultsReader: &stubAutomationTestResultsReader{},
		automationTestsReader:       &stubAutomationTestsReader{},
		rollbackStore:               &stubRollbackStore{},
		environments:                stubEnvironments{},
	})
	require.NoError(t, err)
	require.NotNil(t, h)
	return h
}

// operationTiers, tierPublic, tierRead and tierWrite live in main.go: the startup guard
// consults the table too, so it is production data rather than test fixture. The audit
// below is the stricter of the two readers — it checks every tier in both directions
// against the fully-wired fixture, where the guard checks only the escalation direction
// on whatever happens to be registered. See verifyRouteSecurity for why they differ.

// assertOperationTier checks an operation's declared security against the tier
// operationTiers says it must be served at. Called for every audited operation,
// including credential-free ones, so a new route cannot skip the table.
func assertOperationTier(t *testing.T, method, path, opID string, security []any) {
	t.Helper()

	route := strings.ToUpper(method) + " " + path
	policy, listed := operationTiers[opID]
	wantTier := policy.tier
	if !assert.True(t, listed,
		"%s (operationId %q) is not in operationTiers. Every operation must declare its tier "+
			"there, so a new route cannot inherit one by accident.", route, opID) {
		return
	}

	if wantTier == tierPublic {
		assert.Empty(t, security,
			"%s (operationId %q) is public in operationTiers but declares security %v.",
			route, opID, security)
		assert.True(t, middleware.IsPublicRoute(method, path),
			"%s (operationId %q) is public in operationTiers but is not in publicRoutes, so it "+
				"would be rejected with 401.", route, opID)
		return
	}

	if !assert.NotEmpty(t, security,
		"%s (operationId %q) is %s-tier in operationTiers but declares no security requirement.",
		route, opID, wantTier) {
		return
	}

	for _, requirementAny := range security {
		requirement, ok := requirementAny.(map[string]any)
		require.True(t, ok, "%s security requirement", route)

		// Both declared schemes are http/bearer, and OpenAPI 3.0.3 requires an empty
		// scopes array for every scheme type other than oauth2/openIdConnect. This
		// service publishes a downgraded 3.0 document at /openapi-3.0.json — a route
		// pinned as publicly served — and the downgrade copies scopes verbatim, so a
		// non-empty array here ships an invalid document that slippy-client is generated
		// from. Applied to both tiers: the read-tier equality check below would catch it
		// incidentally, which left the write tier unguarded.
		for scheme, scopes := range requirement {
			assert.Empty(t, scopes,
				"%s (operationId %q) declares scheme %q with scopes %v. Scopes are ignored at "+
					"runtime, so this is a spec defect rather than an auth defect: OpenAPI 3.0.3 "+
					"requires an empty array for non-oauth2 schemes and this service publishes a "+
					"3.0 document at /openapi-3.0.json.",
				route, opID, scheme, scopes)
		}

		switch wantTier {
		case tierWrite:
			assert.Contains(t, requirement, "writeApiKey",
				"%s (operationId %q) is write-tier but declares %v — requiresWriteKey serves an "+
					"all-apiKey declaration at the read tier, so SLIPPY_API_KEY would be accepted "+
					"for a write.", route, opID, requirement)
		case tierRead:
			assert.Equal(t, map[string]any{"apiKey": []any{}}, requirement,
				"%s (operationId %q) is read-tier but declares %v. It must be exactly "+
					"{\"apiKey\": []}: any requirement naming a second scheme escalates to the "+
					"write tier (requiresWriteKey), so read callers would get 403 — scopes "+
					"themselves are ignored there, and a non-empty array is the spec defect "+
					"described above.",
				route, opID, requirement)
		default:
			// Without this arm the audit fails open on exactly the input the boot guard
			// cannot see. verifyRouteSecurity's check (6) short-circuits on
			// !RequiresWriteKey, so a row whose tier is misspelled AND whose operation
			// declares writeApiKey passes every boot check — the declaration governs at
			// runtime, so it fails safe, but operationTiers is documented as "the single
			// inventory of the service's route policy" and in that quadrant the inventory
			// disagrees with what is enforced. Nothing else validates tier values against
			// the three constants.
			t.Errorf("%s (operationId %q): operationTiers names tier %q, which is not "+
				"tierPublic, tierRead or tierWrite. The declaration governs at runtime, so "+
				"this is an inventory defect rather than an auth defect — but the table is "+
				"what every tier check is read against.", route, opID, wantTier)
		}
	}
}

// TestBuildHandler_EveryOperationIsSecuredOrAllowlisted is the registration-time
// half of fail-closed auth (DEVOPS-217). The middleware rejects any operation that
// requires no credential and is not allowlisted; this walks the OpenAPI document and
// fails the build for such a route rather than letting it ship — open under the old
// opt-in model, uniformly 401 under the new one.
//
// It also checks that declarations are *enforceable*, not merely present. The
// middleware tiers on literal scheme names, so an unrecognized name is enforced at
// the write tier and an empty requirement object means "no credential required" —
// both are declaration mistakes the middleware handles safely but silently, and this
// names them at build time instead.
//
// Scope, precisely: this walks the operations that huma.Register puts in the document
// built by buildFullyWiredHandler. Three kinds of route are outside it by
// construction — operations marked Hidden (huma omits them from the document),
// routes huma registers on the adapter rather than through huma.Register (pinned
// separately by TestBuildHandler_CredentialFreeAdapterRoutes), and any route behind a
// config branch this fixture does not enable. Hidden and config-gated routes are
// still subject to the middleware at runtime, so omission from this audit is
// fail-closed for them, not fail-open; only the adapter routes genuinely bypass auth.
func TestBuildHandler_EveryOperationIsSecuredOrAllowlisted(t *testing.T) {
	spec := fetchOpenAPISpec(t, buildFullyWiredHandler(t, nil))

	paths, ok := spec["paths"].(map[string]any)
	require.True(t, ok)
	require.NotEmpty(t, paths)

	// Pin the document's scheme set against what the middleware actually tiers.
	// Adding a third scheme must force a look at internal/middleware/auth.go, because
	// requiresWriteKey enforces every name it does not know at the write tier.
	components, ok := spec["components"].(map[string]any)
	require.True(t, ok)
	declaredSchemes, ok := components["securitySchemes"].(map[string]any)
	require.True(t, ok)
	for name := range declaredSchemes {
		assert.Contains(t, middleware.KnownSecuritySchemes(), name,
			"components.securitySchemes declares %q, which middleware.requiresWriteKey does not "+
				"tier explicitly — it would be enforced at the write tier, so read callers get 403. "+
				"Add it to the read condition in internal/middleware/auth.go or drop it.", name)
	}

	seenOps := map[string]struct{}{}
	seenRoutes := map[string]struct{}{}
	for path, methodsAny := range paths {
		methods, ok := methodsAny.(map[string]any)
		require.True(t, ok, "path %s", path)

		for method, opAny := range methods {
			op, ok := opAny.(map[string]any)
			require.True(t, ok, "%s %s", method, path)

			opID, _ := op["operationId"].(string)
			seenOps[opID] = struct{}{}
			seenRoutes[strings.ToUpper(method)+" "+path] = struct{}{}

			security, _ := op["security"].([]any)
			assertOperationTier(t, method, path, opID, security)

			// Currently shadowed, deliberately kept. verifyRouteSecurity applies the same
			// predicate at startup and buildFullyWiredHandler turns its error into a
			// require.NoError, so nothing reaching here can fail this assertion today —
			// and assertOperationTier's tierPublic branch covers it a second time. It
			// stays because it is the assertion that carries the remediation text, and
			// because the shadow is one refactor deep: making the guard non-fatal, or
			// moving it, makes this live again with no other change.
			if len(security) == 0 {
				assert.True(t, middleware.IsPublicRoute(method, path),
					"%s %s (operationId %q) declares no security requirement and is not on the public "+
						"allowlist in internal/middleware/auth.go, so it would be rejected with 401. "+
						"Declare Security on the operation, or add %q to publicRoutes if it is "+
						"deliberately public.",
					strings.ToUpper(method), path, opID, strings.ToUpper(method)+" "+path)
				continue
			}

			for _, requirementAny := range security {
				requirement, ok := requirementAny.(map[string]any)
				require.True(t, ok, "%s %s security requirement", method, path)

				assert.NotEmpty(t, requirement,
					"%s %s (operationId %q) declares an empty security requirement ({}), which OpenAPI "+
						"reads as optional auth. The middleware treats that as requiring no credential "+
						"and rejects it with 401. Name a scheme, or leave Security unset and allowlist "+
						"the route.",
					strings.ToUpper(method), path, opID)

				for name := range requirement {
					assert.Contains(t, declaredSchemes, name,
						"%s %s (operationId %q) declares security scheme %q, which is absent from "+
							"components.securitySchemes — most likely a typo. The middleware would "+
							"enforce it at the write tier, so read callers get 403.",
						strings.ToUpper(method), path, opID, name)
				}
			}
		}
	}

	// operationTiers must not outlive its routes either.
	for opID := range operationTiers {
		assert.Contains(t, seenOps, opID,
			"operationTiers names %q, but no registered operation has that ID. Remove the stale row "+
				"or restore the route.", opID)
	}

	// The reverse direction, which a forward-only walk cannot check: every allowlist
	// entry must still match a registered route. An entry whose route was renamed or
	// regrouped is dead config that grants nothing under a method+path key — but it is
	// also the exact residue the old operation-ID key turned into a free credential,
	// so it fails the build rather than lingering.
	for _, route := range middleware.PublicRoutes() {
		assert.Contains(t, seenRoutes, route,
			"publicRoutes in internal/middleware/auth.go allowlists %q, but no registered operation "+
				"serves it. Remove the stale entry or restore the route.", route)
	}

	// Guard against a vacuous pass: the audit must have covered a public route, a
	// read-key route on both prefixes, and a write-key route.
	for _, opID := range []string{
		"health-check",
		"v1-health-check",
		"get-slip",
		"v1-get-slip",
		"create-slip",
	} {
		assert.Contains(t, seenOps, opID, "expected the audit to cover operation %q", opID)
	}
}

// TestBuildHandler_CredentialFreeAdapterRoutes pins the routes that genuinely bypass
// the auth middleware.
//
// huma.Register is the only path that wraps a handler in api.Middlewares(); the spec
// and docs handlers are registered straight onto the adapter by huma.NewAPI, so they
// are served with no credential and never appear in spec["paths"] — which puts them
// permanently outside the route audit above. DefaultConfig enables all six, and
// main.go uses it unmodified.
//
// This test is the gate that turns that prose into an assertion: a huma upgrade adding
// a seventh, or a config change moving one, shows up here instead of silently widening
// the credential-free surface.
func TestBuildHandler_CredentialFreeAdapterRoutes(t *testing.T) {
	h := buildFullyWiredHandler(t, nil)

	adapterRoutes := []string{
		"/openapi.json",
		"/openapi-3.0.json",
		"/openapi.yaml",
		"/openapi-3.0.yaml",
		"/docs",
		// A real component schema. huma's schema handler answers 200 with a JSON
		// "null" for an unknown name, so an invented one would pass vacuously.
		"/schemas/ErrorModel.json",
	}
	for _, path := range adapterRoutes {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			assert.Equal(t, http.StatusOK, w.Code,
				"%s is expected to be served without a credential", path)
			assert.NotEmpty(t, w.Body.Bytes())
			assert.NotEqual(t, "null", strings.TrimSpace(w.Body.String()),
				"%s answered 200 with a null body — the probe is not hitting real content", path)
		})
	}

	// None of them is an operation in the document, so the route audit cannot see
	// them. That is why they need this test rather than an allowlist entry.
	spec := fetchOpenAPISpec(t, h)
	paths, ok := spec["paths"].(map[string]any)
	require.True(t, ok)
	for _, path := range adapterRoutes {
		assert.NotContains(t, paths, path)
	}
}

// recordingMux captures the patterns registered on the router so a test can compare
// what was actually registered against what the OpenAPI document describes.
type recordingMux struct {
	*http.ServeMux
	patterns []string
}

func (m *recordingMux) HandleFunc(pattern string, h func(http.ResponseWriter, *http.Request)) {
	m.patterns = append(m.patterns, pattern)
	m.ServeMux.HandleFunc(pattern, h)
}

// TestBuildHandler_CredentialFreeSurfaceIsClosed asserts the credential-free surface
// is exactly six routes — not that six named routes exist.
//
// The distinction matters because the count is a property of the huma version, not of
// this repository: NewAPI registers its middleware-free routes gated on OpenAPIPath,
// DocsPath and SchemasPath, and a dependency bump could add a seventh.
// TestBuildHandler_CredentialFreeAdapterRoutes iterates a fixed list, so a route
// outside that list is invisible to it, and README and docs/architecture.md both lean
// on this being a closed set.
//
// Taking the set difference between registered mux patterns and documented operations
// is order-independent, so it catches a new route wherever huma registers it. It also
// covers the audit's acknowledged Hidden blind spot: a Hidden operation registers on
// the router but never enters the document, so it lands in this difference.
func TestBuildHandler_CredentialFreeSurfaceIsClosed(t *testing.T) {
	rec := &recordingMux{ServeMux: http.NewServeMux()}
	h := buildFullyWiredHandler(t, rec)

	documented := map[string]struct{}{}
	paths, ok := fetchOpenAPISpec(t, h)["paths"].(map[string]any)
	require.True(t, ok)
	for path, methodsAny := range paths {
		methods, ok := methodsAny.(map[string]any)
		require.True(t, ok)
		for method := range methods {
			documented[strings.ToUpper(method)+" "+path] = struct{}{}
		}
	}

	var credentialFree []string
	for _, pattern := range rec.patterns {
		if _, isOperation := documented[pattern]; !isOperation {
			credentialFree = append(credentialFree, pattern)
		}
	}
	slices.Sort(credentialFree)

	assert.Equal(t, []string{
		"GET /docs",
		"GET /openapi-3.0.json",
		"GET /openapi-3.0.yaml",
		"GET /openapi.json",
		"GET /openapi.yaml",
		"GET /schemas/{schema}",
	}, credentialFree,
		"the set of routes registered outside the OpenAPI document changed. Anything new here is "+
			"served with no credential (huma registers it on the adapter, bypassing the middleware) "+
			"or is a Hidden operation the route audit cannot see. Update README.md and "+
			"docs/architecture.md if this is intended.")
}

// TestGenerateOpenAPISpec_PublishedSurfaceMatchesAudited pins the published contract
// to the audited route surface.
//
// buildFullyWiredHandler feeds the route audit; buildSpecGenerationHandler feeds
// api/v1/*.json and the generated slippy-client. Two "wire everything" constructions in
// one file will drift, and CI auto-commits the regenerated spec, so this asserts they
// register exactly the same operations, in both directions: an operation audited but not
// published is missing from the contract, and one published but not audited ships a
// route the audit never checked.
func TestGenerateOpenAPISpec_PublishedSurfaceMatchesAudited(t *testing.T) {
	audited := operationIDs(t, fetchOpenAPISpec(t, buildFullyWiredHandler(t, nil)))
	published := operationIDs(t, fetchOpenAPISpec(t, buildSpecGenerationHandler(t)))

	assert.Equal(t, audited, published,
		"the audited and published surfaces register different operations. Wire the same "+
			"route-registering collaborators into buildFullyWiredHandler and "+
			"buildSpecGenerationHandler.")
}

// operationIDs collects every operationId in an OpenAPI document.
func operationIDs(t *testing.T, spec map[string]any) map[string]struct{} {
	t.Helper()

	paths, ok := spec["paths"].(map[string]any)
	require.True(t, ok)

	ids := map[string]struct{}{}
	for _, methodsAny := range paths {
		methods, ok := methodsAny.(map[string]any)
		require.True(t, ok)
		for _, opAny := range methods {
			op, ok := opAny.(map[string]any)
			require.True(t, ok)
			if id, ok := op["operationId"].(string); ok {
				ids[id] = struct{}{}
			}
		}
	}
	return ids
}

// TestBuildHandler_RetiredSchemaVersionRoutesAreNotServed pins that no schema-version
// probe is served. The diagnostics route reported the legacy ClickHouse slip schema
// through a library function that goLibMyCarrier v1.5.0 deletes with the rest of the
// ClickHouse slip store, so the route is removed (DEVOPS-343). The admin paths are the
// unauthenticated probe it replaced (DEVOPS-217).
//
// Every request carries the read key, so the 404 is the mux answering an unregistered
// route, not the middleware refusing a missing credential.
func TestBuildHandler_RetiredSchemaVersionRoutesAreNotServed(t *testing.T) {
	h := buildFullyWiredHandler(t, nil)
	paths, ok := fetchOpenAPISpec(t, h)["paths"].(map[string]any)
	require.True(t, ok)

	for _, path := range []string{
		"/v1/diagnostics/clickhouse-schema-version",
		"/v1/admin/schema-version",
		"/admin/schema-version",
	} {
		t.Run(path, func(t *testing.T) {
			_, documented := paths[path]
			assert.False(t, documented, "%s must not be in the OpenAPI document", path)

			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer test-key")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			assert.Equal(t, http.StatusNotFound, w.Code, "%s must not be served", path)
		})
	}
}

// --- Optional handler registration tests ---

// TestBuildHandler_WithAllOptionalHandlers exercises the conditional branches
// in buildHandler that register image-tag, ci-job-log, and write routes when
// their respective readers/writer are non-nil.
func TestBuildHandler_WithAllOptionalHandlers(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", WriteAPIKey: "write-key", Port: 8080}
	reader := newStubSlipReader()

	h, err := buildHandler(handlerDeps{
		cfg:                         cfg,
		reader:                      reader,
		writer:                      &stubSlipWriter{},
		imageTagReader:              &stubImageTagReader{},
		ciJobLogReader:              &stubCIJobLogReader{},
		automationTestResultsReader: &stubAutomationTestResultsReader{},
		automationTestsReader:       &stubAutomationTestsReader{},
	})
	require.NoError(t, err)
	require.NotNil(t, h)

	// The OpenAPI spec should now contain paths registered via each optional handler.
	req := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var spec map[string]any
	require.NoError(t, json.NewDecoder(w.Body).Decode(&spec))
	paths, ok := spec["paths"].(map[string]any)
	require.True(t, ok)

	// Image tag routes registered (expect a /v1/image-tags or similar path).
	// Write routes registered on /v1 only.
	var hasWriteRoute, hasImageTagRoute, hasCIJobLogRoute bool
	for path := range paths {
		if strings.Contains(path, "image-tag") || strings.Contains(path, "imagetag") {
			hasImageTagRoute = true
		}
		if strings.Contains(path, "ci-job-log") || strings.Contains(path, "cijoblog") ||
			strings.Contains(path, "logs") {
			hasCIJobLogRoute = true
		}
		if strings.HasPrefix(path, "/v1/") && (strings.Contains(path, "slip") || strings.Contains(path, "step")) {
			// Write routes register under /v1 for slip/step mutation endpoints.
			// Any /v1/slips* POST/PUT/etc. indicates the writer path was exercised.
			if ops, ok := paths[path].(map[string]any); ok {
				for method := range ops {
					if method == "post" || method == "put" || method == "patch" {
						hasWriteRoute = true
					}
				}
			}
		}
	}
	assert.True(t, hasImageTagRoute, "expected image tag route to be registered")
	assert.True(t, hasCIJobLogRoute, "expected ci job log route to be registered")
	assert.True(t, hasWriteRoute, "expected write route to be registered")
}

// --- Spec generation (gated behind GENERATE_SPEC=1) ---

// buildSpecGenerationHandler builds the handler whose OpenAPI document is published
// to api/v1/*.json and, via make generate-client, to slippy-client.
//
// It wires the same route-registering collaborators as buildFullyWiredHandler, so the
// published contract is the audited surface;
// TestGenerateOpenAPISpec_PublishedSurfaceMatchesAudited asserts the two stay equal.
func buildSpecGenerationHandler(t *testing.T) http.Handler {
	t.Helper()

	cfg := &config.Config{APIKey: "dummy", Port: 8080}
	h, err := buildHandler(handlerDeps{
		cfg:                         cfg,
		reader:                      newStubSlipReader(),
		writer:                      &stubSlipWriter{},
		imageTagReader:              &stubImageTagReader{},
		ciJobLogReader:              &stubCIJobLogReader{},
		automationTestResultsReader: &stubAutomationTestResultsReader{},
		automationTestsReader:       &stubAutomationTestsReader{},
		rollbackStore:               &stubRollbackStore{},
		environments:                stubEnvironments{},
	})
	require.NoError(t, err)
	return h
}

func TestGenerateOpenAPISpec(t *testing.T) {
	if os.Getenv("GENERATE_SPEC") == "" {
		t.Skip("set GENERATE_SPEC=1 to regenerate OpenAPI spec files")
	}

	h := buildSpecGenerationHandler(t)

	req := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)

	// Pretty-print the JSON
	var spec map[string]any
	require.NoError(t, json.NewDecoder(w.Body).Decode(&spec))
	formatted, err := json.MarshalIndent(spec, "", "  ")
	require.NoError(t, err)

	require.NoError(t, os.MkdirAll("api/v1", 0o755))
	require.NoError(t, os.WriteFile("api/v1/openapi.json", formatted, 0o644))
	t.Logf("wrote api/v1/openapi.json (%d bytes)", len(formatted))

	// Also produce a v1-only, OpenAPI 3.0.3 compatible spec for client generation.
	v1Spec := buildV1OnlySpec(t, spec)
	v1Formatted, err := json.MarshalIndent(v1Spec, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile("api/v1/openapi-v1.json", v1Formatted, 0o644))
	t.Logf("wrote api/v1/openapi-v1.json (%d bytes)", len(v1Formatted))
}

// buildV1OnlySpec filters the full spec to v1 paths only, strips the /v1 prefix,
// cleans up v1- operation ID prefixes, and downconverts OpenAPI 3.1 nullable
// syntax to 3.0.3. The "v1" tag is preserved for Swagger UI grouping.
func buildV1OnlySpec(t *testing.T, full map[string]any) map[string]any {
	t.Helper()

	// Deep-copy via JSON round-trip.
	raw, err := json.Marshal(full)
	require.NoError(t, err)
	var spec map[string]any
	require.NoError(t, json.Unmarshal(raw, &spec))

	// Downgrade version.
	spec["openapi"] = "3.0.3"

	// Filter paths: keep only /v1/ prefixed, strip prefix, clean operation IDs.
	oldPaths, _ := spec["paths"].(map[string]any)
	newPaths := make(map[string]any)
	for path, methods := range oldPaths {
		if !strings.HasPrefix(path, "/v1") {
			continue
		}
		stripped := strings.TrimPrefix(path, "/v1")
		if stripped == "" {
			stripped = "/"
		}

		// Clean operation IDs on each method.
		methodMap, ok := methods.(map[string]any)
		if !ok {
			continue
		}
		for _, opAny := range methodMap {
			op, ok := opAny.(map[string]any)
			if !ok {
				continue
			}
			if id, ok := op["operationId"].(string); ok {
				op["operationId"] = strings.TrimPrefix(id, "v1-")
			}
		}
		newPaths[stripped] = methods
	}
	spec["paths"] = newPaths

	// Downconvert 3.1 nullable types to 3.0 format throughout the spec.
	downconvertNullable(spec)

	return spec
}

// downconvertNullable recursively converts {"type": ["array", "null"]} to
// {"type": "array", "nullable": true} for OpenAPI 3.0 compatibility.
func downconvertNullable(v any) {
	switch val := v.(type) {
	case map[string]any:
		if typeVal, ok := val["type"]; ok {
			if arr, ok := typeVal.([]any); ok {
				var nonNull string
				hasNull := false
				for _, item := range arr {
					s, _ := item.(string)
					if s == "null" {
						hasNull = true
					} else {
						nonNull = s
					}
				}
				if hasNull && nonNull != "" {
					val["type"] = nonNull
					val["nullable"] = true
				}
			}
		}
		for _, child := range val {
			downconvertNullable(child)
		}
	case []any:
		for _, item := range val {
			downconvertNullable(item)
		}
	}
}

// --- connectCache tests ---

func TestConnectCache_Disabled(t *testing.T) {
	// When DragonflyHost is empty, CacheEnabled() returns false.
	cfg := &config.Config{DragonflyHost: ""}
	reader := newStubSlipReader()

	// dial should never be called when cache is disabled
	dial := func(_ *redis.Options) redis.Cmdable {
		t.Fatal("dial should not be called when cache is disabled")
		return nil
	}

	result, rdb := connectCache(cfg, reader, dial)
	// Should return the original reader unchanged and a nil client.
	assert.Equal(t, reader, result)
	assert.Nil(t, rdb)
}

func TestConnectCache_PingFailure(t *testing.T) {
	cfg := &config.Config{
		DragonflyHost:     "localhost",
		DragonflyPort:     16379,
		DragonflyPassword: "",
		CacheTTL:          5 * time.Minute,
	}
	reader := newStubSlipReader()

	// Create a real redis client pointing at a bad address — ping will fail.
	dial := func(opts *redis.Options) redis.Cmdable {
		opts.DialTimeout = 100 * time.Millisecond
		opts.ReadTimeout = 100 * time.Millisecond
		return redis.NewClient(opts)
	}

	result, rdb := connectCache(cfg, reader, dial)
	// On ping failure, the original reader is returned (caching disabled gracefully)
	// and no client is surfaced (dedup lock disabled / fail-open).
	assert.Equal(t, reader, result)
	assert.Nil(t, rdb)
}

func TestConnectCache_PingSuccess(t *testing.T) {
	// Use miniredis (in-memory pure-Go Redis) instead of testcontainers to
	// eliminate Docker daemon dependency and AzDO .UnitTestV2 flake.
	mr := miniredis.RunT(t)

	port, err := strconv.Atoi(mr.Port())
	require.NoError(t, err)

	cfg := &config.Config{
		DragonflyHost: mr.Host(),
		DragonflyPort: port,
		CacheTTL:      5 * time.Minute,
	}
	reader := newStubSlipReader()

	dial := func(o *redis.Options) redis.Cmdable {
		return redis.NewClient(o)
	}

	result, rdb := connectCache(cfg, reader, dial)
	// Should return a CachedSlipReader, not the original reader
	assert.NotEqual(t, reader, result)
	_, isCached := result.(*infrastructure.CachedSlipReader)
	assert.True(t, isCached, "expected CachedSlipReader when ping succeeds")
	// On success the live client is surfaced so the dedup Locker can reuse it.
	assert.NotNil(t, rdb)
}

func TestConnectCache_PassesCorrectOptions(t *testing.T) {
	cfg := &config.Config{
		DragonflyHost:     "my-dragonfly.host",
		DragonflyPort:     6380,
		DragonflyPassword: "secret-pass",
		CacheTTL:          3 * time.Minute,
	}
	reader := newStubSlipReader()

	var capturedOpts *redis.Options
	// Capture the options passed to dial, but return a client that will fail ping
	dial := func(opts *redis.Options) redis.Cmdable {
		capturedOpts = opts
		opts.DialTimeout = 100 * time.Millisecond
		opts.ReadTimeout = 100 * time.Millisecond
		return redis.NewClient(opts)
	}

	_, _ = connectCache(cfg, reader, dial)

	// Verify the correct address and password were passed
	require.NotNil(t, capturedOpts)
	assert.Equal(t, "my-dragonfly.host:6380", capturedOpts.Addr)
	assert.Equal(t, "secret-pass", capturedOpts.Password)
}

// --- run() error path tests ---

// clearRunEnv unsets all environment variables that run() depends on.
func clearRunEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"SLIPPY_API_KEY", "SLIPPY_WRITE_API_KEY", "PORT",
		"DRAGONFLY_HOST", "DRAGONFLY_PORT", "DRAGONFLY_PASSWORD",
		"CACHE_TTL",
		"SLIPPY_GITHUB_APP_ID", "SLIPPY_GITHUB_APP_PRIVATE_KEY",
		"SLIPPY_GITHUB_ENTERPRISE_URL", "SLIPPY_ANCESTRY_DEPTH",
		"CLICKHOUSE_HOSTNAME", "CLICKHOUSE_PORT", "CLICKHOUSE_USERNAME",
		"CLICKHOUSE_PASSWORD", "CLICKHOUSE_DATABASE", "CLICKHOUSE_SKIP_VERIFY",
		"POSTGRES_HOSTNAME", "POSTGRES_USERNAME", "POSTGRES_PASSWORD",
		"POSTGRES_DATABASE", "POSTGRES_PORT", "POSTGRES_SSLMODE",
		"POSTGRES_MAX_CONNS", "POSTGRES_MIN_CONNS", "POSTGRES_CONN_MAX_LIFETIME",
		"SLIPPY_PIPELINE_CONFIG",
	} {
		t.Setenv(key, "")
		os.Unsetenv(key)
	}
}

func TestRun_MissingAPIKey(t *testing.T) {
	clearRunEnv(t)

	err := run()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "config:")
}

func TestRun_MissingPipelineConfig(t *testing.T) {
	clearRunEnv(t)
	t.Setenv("SLIPPY_API_KEY", runTestReadKey)
	t.Setenv("SLIPPY_WRITE_API_KEY", runTestWriteKey)
	t.Setenv("SLIPPY_GITHUB_APP_ID", "99")
	t.Setenv("SLIPPY_GITHUB_APP_PRIVATE_KEY", "pem")

	// config.Load() succeeds, but LoadPipelineConfig() will fail
	// because SLIPPY_PIPELINE_CONFIG is not set
	err := run()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pipeline config:")
}

func TestRun_MissingPostgresConfig(t *testing.T) {
	clearRunEnv(t)
	t.Setenv("SLIPPY_API_KEY", runTestReadKey)
	t.Setenv("SLIPPY_WRITE_API_KEY", runTestWriteKey)
	t.Setenv("SLIPPY_GITHUB_APP_ID", "99")
	t.Setenv("SLIPPY_GITHUB_APP_PRIVATE_KEY", "pem")
	// Provide a valid inline pipeline config so we get past the pipeline step.
	t.Setenv(
		"SLIPPY_PIPELINE_CONFIG",
		`{"version":"1.0","name":"test","steps":[{"name":"build","description":"build"}]}`,
	)

	// config.Load() and pipeline config succeed, but PostgresLoadConfig() fails because
	// POSTGRES_HOSTNAME is required. Postgres (the slip store) is now validated before the
	// ClickHouse session used by the non-slip readers.
	err := run()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "postgres config")
}

func TestIsEncryptingSSLMode(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want bool
	}{
		{"verify-full", true},
		{"verify-ca", true},
		{"require", true},
		{"prefer", false},
		{"allow", false},
		{"disable", false},
		{"", false},
	} {
		if got := isEncryptingSSLMode(tc.mode); got != tc.want {
			t.Errorf("isEncryptingSSLMode(%q) = %v, want %v", tc.mode, got, tc.want)
		}
	}
}

// TestBuildHandler_SecurityHeaders pins the response headers on the whole surface, not
// just the two errors writeError produces.
//
// The wrapper sits outside the mux so it also covers the six adapter-registered routes,
// which never enter huma's middleware chain. huma's own /docs handler runs inside it and
// calls Header().Set for its Content-Security-Policy, which replaces the value set here —
// that is intended, since the Stoplight renderer needs script-src and style-src that a
// default-src 'none' policy would block.
func TestBuildHandler_SecurityHeaders(t *testing.T) {
	h := buildFullyWiredHandler(t, nil)

	tests := []struct {
		name       string
		path       string
		token      string
		wantStatus int
	}{
		{"slip read (200)", "/v1/slips/test-corr-001", "test-key", http.StatusOK},
		{"auth failure (401)", "/v1/slips/test-corr-001", "", http.StatusUnauthorized},
		{"health (200, no credential)", "/health", "", http.StatusOK},
		{"openapi (adapter route)", "/openapi.json", "", http.StatusOK},
		{"schemas (adapter route)", "/schemas/ErrorModel.json", "", http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tt.path, nil)
			if tt.token != "" {
				req.Header.Set("Authorization", "Bearer "+tt.token)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			// The headers are set outside the mux, so a 404 would carry them too. Pin the
			// status so each case proves it exercised the response path it names.
			require.Equal(t, tt.wantStatus, w.Code)
			assert.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"))
			assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
			assert.Equal(t, "no-referrer", w.Header().Get("Referrer-Policy"))
			assert.Contains(t, w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'")
			assert.Equal(t, "max-age=31536000; includeSubDomains", w.Header().Get("Strict-Transport-Security"))
		})
	}

	// huma's docs handler sets its own CSP, which must win: a default-src 'none' policy
	// would block the Stoplight bundle the page loads.
	t.Run("docs keeps huma's renderer CSP", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/docs", nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)

		require.Equal(t, http.StatusOK, w.Code)
		csp := w.Header().Get("Content-Security-Policy")
		assert.Contains(t, csp, "script-src", "huma's docs CSP must not be overwritten by the wrapper")
		assert.Contains(t, csp, "frame-ancestors 'none'")
	})
}

// TestBuildHandler_WriteDTOsAreBounded pins length limits on the write surface.
//
// Every write field except correlation_id was previously unbounded, and huma's 1 MiB body
// cap was the only ceiling. That matters beyond hygiene: step names and reasons are
// appended to the slip's state_history jsonb, which the platform treats as the
// authoritative answer to "is this step actually done?" — so an unbounded reason is
// unbounded growth in a document rewritten on every append.
//
// Limits are published in the OpenAPI document rather than enforced only in code, so a
// caller and the generated client both learn them from the contract.
func TestBuildHandler_WriteDTOsAreBounded(t *testing.T) {
	h := buildFullyWiredHandler(t, nil)
	big := strings.Repeat("A", 100_000)

	tests := []struct {
		name   string
		method string
		path   string
		body   map[string]any
	}{
		{"create-slip commit_message", http.MethodPost, "/v1/slips", map[string]any{
			"correlation_id": "c1", "repository": "o/r", "branch": "main",
			"commit_sha": "abc123", "commit_message": big,
		}},
		{"create-slip repository", http.MethodPost, "/v1/slips", map[string]any{
			"correlation_id": "c1", "repository": big, "branch": "main", "commit_sha": "abc123",
		}},
		{"fail-step reason", http.MethodPost, "/v1/slips/c1/steps/builds/fail", map[string]any{
			"reason": big,
		}},
		{"fail-step component_name", http.MethodPost, "/v1/slips/c1/steps/builds/fail", map[string]any{
			"component_name": big, "reason": "x",
		}},
		{"set-image-tag image_tag", http.MethodPut, "/v1/slips/c1/components/svc/image-tag", map[string]any{
			"image_tag": big,
		}},
		{"promote-slip promoted_to", http.MethodPost, "/v1/slips/c1/promote", map[string]any{
			"promoted_to": big,
		}},
		{"abandon-slip superseded_by", http.MethodPost, "/v1/slips/c1/abandon", map[string]any{
			"superseded_by": big,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body, err := json.Marshal(tt.body)
			require.NoError(t, err)
			req := httptest.NewRequest(tt.method, tt.path, bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer write-key")
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			assert.Equal(t, http.StatusUnprocessableEntity, w.Code,
				"an oversized %s must be rejected by schema validation, not persisted", tt.name)
		})
	}
}

// TestBuildHandler_CorrelationIDRefsAreValidated pins that promoted_to and superseded_by
// are held to the same shape as correlation_id itself. They ARE correlation IDs — they
// name the slip that supersedes or replaces this one — but received none of the
// validation applied to the field they mirror.
func TestBuildHandler_CorrelationIDRefsAreValidated(t *testing.T) {
	h := buildFullyWiredHandler(t, nil)

	for _, tt := range []struct{ name, path, field string }{
		{"promote-slip", "/v1/slips/c1/promote", "promoted_to"},
		{"abandon-slip", "/v1/slips/c1/abandon", "superseded_by"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{tt.field: "not a correlation id!"})
			require.NoError(t, err)
			req := httptest.NewRequest(http.MethodPost, tt.path, bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer write-key")
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			assert.Equal(t, http.StatusUnprocessableEntity, w.Code,
				"%s must be held to the correlation_id character set", tt.field)
		})
	}
}

// TestBuildHandler_RollbackRoutes pins the rollback record routes (DEVOPS-320): the write key
// records, either key lists, a missing credential is 401, and there is no legacy unversioned
// path.
func TestBuildHandler_RollbackRoutes(t *testing.T) {
	h := buildFullyWiredHandler(t, nil)
	const body = `{"workflow":"wf-1","environment":"prod","reason":"","source":"","rollout_phase":"",` +
		`"pod_hash":"","gitops_repo":"","gitops_commit":"","revert_commit":"","status":"success",` +
		`"forced":false,"message":"","outcome":""}`

	do := func(method, path, key, payload string) int {
		req := httptest.NewRequest(method, path, strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}

	assert.Equal(t, http.StatusOK, do(http.MethodPost, "/v1/slips/c1/rollbacks", "write-key", body))
	assert.Equal(t, http.StatusForbidden, do(http.MethodPost, "/v1/slips/c1/rollbacks", "test-key", body),
		"the read key must not record")
	assert.Equal(t, http.StatusUnauthorized, do(http.MethodPost, "/v1/slips/c1/rollbacks", "", body))
	assert.Equal(t, http.StatusOK, do(http.MethodGet, "/v1/slips/c1/rollbacks", "test-key", ""))
	assert.Equal(t, http.StatusOK, do(http.MethodGet, "/v1/slips/c1/rollbacks", "write-key", ""),
		"the write key may read, as on every read route")
	assert.Equal(t, http.StatusNotFound, do(http.MethodGet, "/slips/c1/rollbacks", "test-key", ""),
		"v1-only: no legacy unversioned path")
}

// The environment class route (DEVOPS-799) takes either key, needs one, and is v1-only.
func TestBuildHandler_EnvironmentRoute(t *testing.T) {
	h := buildFullyWiredHandler(t, nil)
	for _, tt := range []struct {
		path, key string
		want      int
	}{
		{"/v1/environments/uat", "test-key", http.StatusOK},
		{"/v1/environments/uat", "write-key", http.StatusOK},
		{"/v1/environments/uat", "", http.StatusUnauthorized},
		{"/environments/uat", "test-key", http.StatusNotFound},
	} {
		req := httptest.NewRequest(http.MethodGet, tt.path, nil)
		if tt.key != "" {
			req.Header.Set("Authorization", "Bearer "+tt.key)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		assert.Equal(t, tt.want, w.Code, "%s with key %q", tt.path, tt.key)
	}
}

// Without a rollback store the routes are simply absent, and the API still boots.
func TestBuildHandler_RollbackRoutesAbsentWithoutStore(t *testing.T) {
	cfg := &config.Config{APIKey: "test-key", WriteAPIKey: "write-key", Port: 8080}
	h, err := buildHandler(handlerDeps{cfg: cfg, reader: newStubSlipReader(), writer: &stubSlipWriter{}})
	require.NoError(t, err, "a nil rollback store must not stop the API from booting")

	req := httptest.NewRequest(http.MethodGet, "/v1/slips/c1/rollbacks", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusNotFound, w.Code)
}
