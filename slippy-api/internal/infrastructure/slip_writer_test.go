package infrastructure

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/MyCarrier-DevOps/slippy-api/slippy"

	"github.com/MyCarrier-DevOps/slippy-api/internal/domain"
)

// mockGitHubAPI implements slippy.GitHubAPI for testing.
type mockGitHubAPI struct {
	getCommitAncestryFn func(ctx context.Context, owner, repo, ref string, depth int) ([]string, error)
}

func (m *mockGitHubAPI) GetCommitAncestry(ctx context.Context, owner, repo, ref string, depth int) ([]string, error) {
	if m.getCommitAncestryFn != nil {
		return m.getCommitAncestryFn(ctx, owner, repo, ref, depth)
	}
	return nil, nil
}

func (m *mockGitHubAPI) GetPRHeadCommit(_ context.Context, _, _ string, _ int) (string, error) {
	return "", nil
}

func (m *mockGitHubAPI) ClearCache() {}

// newTestWriterAdapter builds a SlipWriterAdapter backed by a mockSlipStore.
// The slippy.Client is constructed with NewClientWithDependencies so we can
// inject the mock store. A minimal PipelineConfig with a "builds_completed"
// step (aggregating "build") is included so SetComponentImageTag works.
// testPipelineConfigJSON is a minimal pipeline config that ParsePipelineConfig
// can initialize with proper internal indexes (aggregateMap, stepsByName).
const testPipelineConfigJSON = `{
	"name": "test",
	"steps": [
		{"name": "push_parsed"},
		{"name": "builds_completed", "aggregates": "build"}
	]
}`

func newTestWriterAdapter(store slippy.SlipStore) *SlipWriterAdapter {
	pipelineCfg, err := slippy.ParsePipelineConfig([]byte(testPipelineConfigJSON))
	if err != nil {
		panic("failed to parse test pipeline config: " + err.Error())
	}
	cfg := slippy.Config{
		AncestryDepth:  5,
		PipelineConfig: pipelineCfg,
	}
	client := slippy.NewClientWithDependencies(store, &mockGitHubAPI{}, cfg)
	// nil locker + nil reader → preserves the original lock-free behavior, exercising
	// the regression path that must keep passing when the cache is disabled.
	return NewSlipWriterAdapter(client, nil, nil)
}

// --- Compile-time check ---

func TestSlipWriterAdapter_ImplementsInterface(t *testing.T) {
	var _ domain.SlipWriter = (*SlipWriterAdapter)(nil)
}

// --- CreateSlipForPush ---

func TestSlipWriterAdapter_CreateSlipForPush_Success(t *testing.T) {
	store := &mockSlipStore{
		// CreateSlipForPush's same-commit lookup is LoadByCommit as of goLibMyCarrier
		// v1.3.100 (DEVOPS-231 repave): it must see ENDED rows too, so it can repave
		// them rather than ignore them. Earlier versions used the terminal-filtered
		// LoadLiveByCommit. The mock defaults both to ErrSlipNotFound, which takes the
		// fresh-create path below. No explicit load hook needed.
		createFn: func(_ context.Context, _ *slippy.Slip) error {
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	result, err := adapter.CreateSlipForPush(context.Background(), domain.PushOptions{
		CorrelationID: "abc-123",
		Repository:    "org/repo",
		Branch:        "main",
		CommitSHA:     "deadbeef1234567890",
	})
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, "abc-123", result.Slip.CorrelationID)
	assert.Equal(t, "org/repo", result.Slip.Repository)
}

func TestSlipWriterAdapter_CreateSlipForPush_ValidationError(t *testing.T) {
	store := &mockSlipStore{}
	adapter := newTestWriterAdapter(store)

	// Empty CorrelationID should fail validation.
	result, err := adapter.CreateSlipForPush(context.Background(), domain.PushOptions{
		Repository: "org/repo",
		CommitSHA:  "deadbeef",
	})
	assert.Nil(t, result)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "correlation_id")
}

func TestSlipWriterAdapter_CreateSlipForPush_StoreError(t *testing.T) {
	storeErr := errors.New("clickhouse connection refused")
	store := &mockSlipStore{
		loadByCommitFn: func(_ context.Context, _, _ string) (*slippy.Slip, error) {
			return nil, slippy.ErrSlipNotFound
		},
		createFn: func(_ context.Context, _ *slippy.Slip) error {
			return storeErr
		},
	}
	adapter := newTestWriterAdapter(store)

	result, err := adapter.CreateSlipForPush(context.Background(), domain.PushOptions{
		CorrelationID: "abc-123",
		Repository:    "org/repo",
		CommitSHA:     "deadbeef",
	})
	assert.Nil(t, result)
	assert.Error(t, err)
}

func TestSlipWriterAdapter_CreateSlipForPush_RetryDetection(t *testing.T) {
	// When a slip already exists for the commit, CreateSlipForPush handles retry.
	existingSlip := &slippy.Slip{
		CorrelationID: "existing-123",
		Repository:    "org/repo",
		CommitSHA:     "deadbeef1234567890",
		// Explicitly LIVE. Before v1.3.100 this field was left zero and the test still
		// passed, because an unknown status falls through IsTerminal's default and reads
		// as live — the same mixed-version hazard DEVOPS-282 documents. The dedup this
		// test asserts is a property of a live row, so say so rather than lean on that.
		Status: slippy.SlipStatusInProgress,
	}
	store := &mockSlipStore{
		// CreateSlipForPush's same-commit lookup is LoadByCommit as of goLibMyCarrier
		// v1.3.100 (DEVOPS-231 repave): it has to see ENDED rows too, so it can repave
		// them instead of ignoring them, and it then branches on the row's status — a
		// live row is reused (this test), an ended one is repaved. Earlier versions used
		// the terminal-filtered LoadLiveByCommit, which is why this hook was the only one
		// set here; both are set now so the seed is found whichever lookup a path uses.
		loadByCommitFn: func(_ context.Context, _, _ string) (*slippy.Slip, error) {
			return existingSlip, nil
		},
		loadLiveByCommitFn: func(_ context.Context, _, _ string) (*slippy.Slip, error) {
			return existingSlip, nil
		},
		updateStepFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus) error {
			return nil
		},
		appendHistoryFn: func(_ context.Context, _ string, _ slippy.StateHistoryEntry) error {
			return nil
		},
		loadFn: func(_ context.Context, id string) (*slippy.Slip, error) {
			return existingSlip, nil
		},
	}
	adapter := newTestWriterAdapter(store)

	result, err := adapter.CreateSlipForPush(context.Background(), domain.PushOptions{
		CorrelationID: "abc-123",
		Repository:    "org/repo",
		CommitSHA:     "deadbeef1234567890",
	})
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, "existing-123", result.Slip.CorrelationID)
}

// --- StartStep ---

func TestSlipWriterAdapter_StartStep_Success(t *testing.T) {
	var called bool
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, id, step, comp string, status slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			called = true
			assert.Equal(t, "abc-123", id)
			assert.Equal(t, "builds_completed", step)
			assert.Equal(t, "api", comp)
			assert.Equal(t, slippy.StepStatusRunning, status)
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.StartStep(context.Background(), "abc-123", "builds_completed", "api", "", slippy.StepEnvironment{})
	require.NoError(t, err)
	assert.True(t, called)
}

// The claimant reaches the store on the running history entry, which is how the library
// records it.
func TestSlipWriterAdapter_StartStep_PassesTheClaimant(t *testing.T) {
	var got slippy.StateHistoryEntry
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, entry slippy.StateHistoryEntry) error {
			got = entry
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	require.NoError(
		t,
		adapter.StartStep(context.Background(), "abc-123", "dev_deploy", "", "wf-a", slippy.StepEnvironment{}),
	)
	assert.Equal(t, "wf-a", got.ClaimedBy)
}

// The environment reaches the store on the history entry, for a step write and for a component
// write, which takes another route through the library.
func TestSlipWriterAdapter_StepVerbs_PassTheEnvironment(t *testing.T) {
	ctx := context.Background()
	qa := slippy.StepEnvironment{Name: "qa"}
	verbs := map[string]func(a *SlipWriterAdapter, component string) error{
		"start": func(a *SlipWriterAdapter, component string) error {
			return a.StartStep(ctx, "abc-123", "preprod_tests", component, "", qa)
		},
		"complete": func(a *SlipWriterAdapter, component string) error {
			return a.CompleteStep(ctx, "abc-123", "preprod_tests", component, qa)
		},
		"fail": func(a *SlipWriterAdapter, component string) error {
			return a.FailStep(ctx, "abc-123", "preprod_tests", component, "boom", qa)
		},
		"skip": func(a *SlipWriterAdapter, component string) error {
			return a.SkipStep(ctx, "abc-123", "preprod_tests", component, "not needed", qa)
		},
	}
	for verb, write := range verbs {
		for _, component := range []string{"", "api"} {
			t.Run(verb+" component="+component, func(t *testing.T) {
				var got slippy.StateHistoryEntry
				store := &mockSlipStore{
					updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, entry slippy.StateHistoryEntry) error {
						got = entry
						return nil
					},
					loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
						return &slippy.Slip{CorrelationID: "abc-123", Status: slippy.SlipStatusInProgress}, nil
					},
				}

				require.NoError(t, write(newTestWriterAdapter(store), component))
				assert.Equal(t, "qa", got.Environment)
				assert.Equal(t, component, got.Component)
			})
		}
	}
}

func TestSlipWriterAdapter_StartStep_Error(t *testing.T) {
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			return slippy.ErrSlipNotFound
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.StartStep(context.Background(), "abc-123", "builds_completed", "api", "", slippy.StepEnvironment{})
	assert.Error(t, err)
}

// --- CompleteStep ---

func TestSlipWriterAdapter_CompleteStep_Success(t *testing.T) {
	var called bool
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, status slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			called = true
			assert.Equal(t, slippy.StepStatusCompleted, status)
			return nil
		},
		// RunPostExecution calls checkPipelineCompletion which calls Load.
		loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
			return &slippy.Slip{CorrelationID: "abc-123", Status: slippy.SlipStatusInProgress}, nil
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.CompleteStep(context.Background(), "abc-123", "builds_completed", "api", slippy.StepEnvironment{})
	require.NoError(t, err)
	assert.True(t, called)
}

func TestSlipWriterAdapter_CompleteStep_Error(t *testing.T) {
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			return errors.New("database error")
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.CompleteStep(context.Background(), "abc-123", "builds_completed", "api", slippy.StepEnvironment{})
	assert.Error(t, err)
}

// TestSlipWriterAdapter_CompleteStep_SurvivesRequestCancellation verifies that
// a request-context cancellation does NOT abort the ClickHouse write. The
// writer derives a context.WithoutCancel-based write ctx so the durable
// `slip_component_states` row lands even if the HTTP client disconnects or an
// LB resets the upstream connection mid-flight.
func TestSlipWriterAdapter_CompleteStep_SurvivesRequestCancellation(t *testing.T) {
	var seenCtxErr error
	var called bool
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(ctx context.Context, _, _, _ string, status slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			called = true
			seenCtxErr = ctx.Err()
			assert.Equal(t, slippy.StepStatusCompleted, status)
			return nil
		},
		loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
			return &slippy.Slip{CorrelationID: "abc-123", Status: slippy.SlipStatusInProgress}, nil
		},
	}
	adapter := newTestWriterAdapter(store)

	reqCtx, cancel := context.WithCancel(context.Background())
	cancel() // simulate client/LB cancellation BEFORE the write starts

	err := adapter.CompleteStep(reqCtx, "abc-123", "builds_completed", "api", slippy.StepEnvironment{})
	require.NoError(t, err)
	assert.True(t, called, "write must be attempted despite cancelled request ctx")
	assert.NoError(t, seenCtxErr, "store must receive a live, non-cancelled ctx")
}

// TestSlipWriterAdapter_StartStep_SurvivesRequestCancellation mirrors the above
// for StartStep — the most common rerun-after-failure path.
func TestSlipWriterAdapter_StartStep_SurvivesRequestCancellation(t *testing.T) {
	var seenCtxErr error
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(ctx context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			seenCtxErr = ctx.Err()
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	reqCtx, cancel := context.WithCancel(context.Background())
	cancel()

	err := adapter.StartStep(reqCtx, "abc-123", "builds_completed", "api", "", slippy.StepEnvironment{})
	require.NoError(t, err)
	assert.NoError(t, seenCtxErr, "store must receive a live, non-cancelled ctx")
}

// TestSlipWriterAdapter_FailStep_SurvivesRequestCancellation mirrors the above
// for FailStep.
func TestSlipWriterAdapter_FailStep_SurvivesRequestCancellation(t *testing.T) {
	var seenCtxErr error
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(ctx context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			seenCtxErr = ctx.Err()
			return nil
		},
		loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
			return &slippy.Slip{CorrelationID: "abc-123", Status: slippy.SlipStatusInProgress}, nil
		},
	}
	adapter := newTestWriterAdapter(store)

	reqCtx, cancel := context.WithCancel(context.Background())
	cancel()

	err := adapter.FailStep(reqCtx, "abc-123", "builds_completed", "api", "reason", slippy.StepEnvironment{})
	require.NoError(t, err)
	assert.NoError(t, seenCtxErr, "store must receive a live, non-cancelled ctx")
}

// withTestWriteOpTimeout temporarily shortens writeOpTimeout so tests don't
// have to wait the full 15s to assert it bounds a slow op.
func withTestWriteOpTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	orig := writeOpTimeout
	writeOpTimeout = d
	t.Cleanup(func() { writeOpTimeout = orig })
}

// TestSlipWriterAdapter_CompleteStep_WriteOpTimeoutBoundsSlowOp asserts the
// 15s (here shortened) timeout in writeContext actually cuts a slow op off.
// Without this guard a hung ClickHouse driver could block a request handler
// indefinitely; this is the safety net behind the WithoutCancel decoupling.
func TestSlipWriterAdapter_CompleteStep_WriteOpTimeoutBoundsSlowOp(t *testing.T) {
	withTestWriteOpTimeout(t, 50*time.Millisecond)

	var seenCtxErr error
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(ctx context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			// Block longer than the timeout, then record what the ctx saw.
			select {
			case <-ctx.Done():
				seenCtxErr = ctx.Err()
				return ctx.Err()
			case <-time.After(2 * time.Second):
				seenCtxErr = nil
				return nil
			}
		},
	}
	adapter := newTestWriterAdapter(store)

	start := time.Now()
	err := adapter.CompleteStep(context.Background(), "abc-123", "builds_completed", "api", slippy.StepEnvironment{})
	elapsed := time.Since(start)

	require.Error(t, err, "the upstream call must surface the deadline")
	assert.ErrorIs(t, seenCtxErr, context.DeadlineExceeded,
		"writeContext must enforce writeOpTimeout regardless of the request ctx")
	assert.Less(t, elapsed, 1*time.Second,
		"the bound must fire well before the store's natural completion")
}

// TestWriteContext_PreservesSpanContext asserts the contract documented on
// writeContext: span context survives context.WithoutCancel, so writes still
// attribute to the request's trace. Without this, traces would fragment at
// every adapter method boundary.
func TestWriteContext_PreservesSpanContext(t *testing.T) {
	// Install an SDK tracer provider so the span is real (default global is a noop).
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	otel.SetTracerProvider(tp)

	ctx, span := tp.Tracer("test").Start(context.Background(), "parent")
	defer span.End()

	wctx, cancel := writeContext(ctx)
	defer cancel()

	parentSC := span.SpanContext()
	wctxSC := trace.SpanFromContext(wctx).SpanContext()

	assert.True(t, wctxSC.IsValid(), "wctx must carry a valid span context")
	assert.Equal(t, parentSC.TraceID(), wctxSC.TraceID(),
		"trace must be preserved through context.WithoutCancel")
	assert.Equal(t, parentSC.SpanID(), wctxSC.SpanID(),
		"current span must be preserved through context.WithoutCancel")
}

// --- FailStep ---

func TestSlipWriterAdapter_FailStep_Success(t *testing.T) {
	var called bool
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, status slippy.StepStatus, entry slippy.StateHistoryEntry) error {
			called = true
			assert.Equal(t, slippy.StepStatusFailed, status)
			assert.Equal(t, "build timeout", entry.Message)
			return nil
		},
		// RunPostExecution calls checkPipelineCompletion which calls Load.
		loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
			return &slippy.Slip{CorrelationID: "abc-123", Status: slippy.SlipStatusInProgress}, nil
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.FailStep(
		context.Background(),
		"abc-123",
		"builds_completed",
		"api",
		"build timeout",
		slippy.StepEnvironment{},
	)
	require.NoError(t, err)
	assert.True(t, called)
}

func TestSlipWriterAdapter_FailStep_NotFound(t *testing.T) {
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			return slippy.ErrSlipNotFound
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.FailStep(
		context.Background(),
		"abc-123",
		"builds_completed",
		"api",
		"reason",
		slippy.StepEnvironment{},
	)
	assert.Error(t, err)
}

// --- SkipStep ---

func TestSlipWriterAdapter_SkipStep_Success(t *testing.T) {
	var called bool
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, status slippy.StepStatus, entry slippy.StateHistoryEntry) error {
			called = true
			assert.Equal(t, slippy.StepStatusSkipped, status)
			assert.Equal(t, "alert-gate passed", entry.Message)
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.SkipStep(
		context.Background(),
		"abc-123",
		"builds_completed",
		"api",
		"alert-gate passed",
		slippy.StepEnvironment{},
	)
	require.NoError(t, err)
	assert.True(t, called)
}

func TestSlipWriterAdapter_SkipStep_NotFound(t *testing.T) {
	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			return slippy.ErrSlipNotFound
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.SkipStep(
		context.Background(),
		"abc-123",
		"builds_completed",
		"api",
		"reason",
		slippy.StepEnvironment{},
	)
	assert.Error(t, err)
}

// The adapter must reach the library's SkipStep, which refuses to overwrite a failed canary
// verdict with skipped (goLibMyCarrier v1.5.8+), and a failed prod_deploy or prod_tests
// (v1.5.11+). A write through UpdateStepWithStatus would bypass that guard, and the next
// release's step-0 skip would unblock prod_gate (DEVOPS-521 R5).
func TestSlipWriterAdapter_SkipStep_FailedCanaryStep(t *testing.T) {
	tests := []struct {
		step      string
		recorded  slippy.StepStatus
		wantWrite bool
	}{
		{"prod_canary", slippy.StepStatusFailed, false},
		{"prod_canary", slippy.StepStatusAborted, true},
		// The retired rehearsal step is not guarded: it is not in the pipeline config, so a skip
		// of it hides nothing.
		{"preprod_rollback_test", slippy.StepStatusFailed, true},
		// goLibMyCarrier v1.5.11 (DEVOPS-554) widens the guard to a failed prod_deploy or
		// prod_tests: a canary abort's skip would otherwise clear that primary failure.
		{"prod_deploy", slippy.StepStatusFailed, false},
		{"prod_tests", slippy.StepStatusFailed, false},
		{"prod_deploy", slippy.StepStatusCompleted, true},
		{"builds_completed", slippy.StepStatusFailed, true},
	}
	for _, tt := range tests {
		t.Run(tt.step+"/"+string(tt.recorded), func(t *testing.T) {
			var wrote bool
			store := &mockSlipStore{
				loadFn: func(_ context.Context, id string) (*slippy.Slip, error) {
					return &slippy.Slip{
						CorrelationID: id,
						Steps:         map[string]slippy.Step{tt.step: {Status: tt.recorded}},
					}, nil
				},
				updateStepWithHistoryFn: func(
					_ context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry,
				) error {
					wrote = true
					return nil
				},
			}
			adapter := newTestWriterAdapter(store)

			err := adapter.SkipStep(
				context.Background(),
				"abc-123",
				tt.step,
				"",
				"not canary",
				slippy.StepEnvironment{},
			)

			assert.Equal(t, tt.wantWrite, wrote)
			if tt.wantWrite {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, slippy.ErrSkipOverFailedCanary)
		})
	}
}

func TestSlipWriterAdapter_SetComponentImageTag_Success(t *testing.T) {
	var called bool
	store := &mockSlipStore{
		setComponentImageTagFn: func(_ context.Context, id, step, comp, tag string) error {
			called = true
			assert.Equal(t, "abc-123", id)
			assert.Equal(t, "build", step)
			assert.Equal(t, "api", comp)
			assert.Equal(t, "26.09.abc1234", tag)
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.SetComponentImageTag(context.Background(), "abc-123", "api", "26.09.abc1234")
	require.NoError(t, err)
	assert.True(t, called)
}

func TestSlipWriterAdapter_SetComponentImageTag_Error(t *testing.T) {
	store := &mockSlipStore{
		setComponentImageTagFn: func(_ context.Context, _, _, _, _ string) error {
			return errors.New("database error")
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.SetComponentImageTag(context.Background(), "abc-123", "api", "26.09.abc1234")
	assert.Error(t, err)
}

func TestSlipWriterAdapter_SetComponentImageTag_NoPipelineConfig(t *testing.T) {
	store := &mockSlipStore{}
	// Create client without pipeline config.
	client := slippy.NewClientWithDependencies(store, nil, slippy.Config{})
	adapter := NewSlipWriterAdapter(client, nil, nil)

	err := adapter.SetComponentImageTag(context.Background(), "abc-123", "api", "26.09.abc1234")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no pipeline config")
}

// TestWriteOpTimeout_Default verifies the package-level default write timeout.
// Postgres writes commit in milliseconds, so the bound is small; this guards
// against an accidental revert to a large ClickHouse-era value.
func TestWriteOpTimeout_Default(t *testing.T) {
	// Skip if SLIPPY_WRITE_OP_TIMEOUT is set in the environment: the package-init
	// var will reflect the overridden value, not the compile-time default, making
	// the live-var assertion spuriously fail. The constant assertion still holds.
	if os.Getenv("SLIPPY_WRITE_OP_TIMEOUT") != "" {
		t.Skip("SLIPPY_WRITE_OP_TIMEOUT is set; skipping live-var assertion to avoid false failure")
	}
	// writeOpTimeout is set at package init from initWriteOpTimeout(). In the
	// test environment SLIPPY_WRITE_OP_TIMEOUT is unset, so it must equal the
	// compile-time default.
	assert.Equal(t, defaultWriteOpTimeout, 30*time.Second,
		"defaultWriteOpTimeout constant must be 30s")
	// The live var should also match the default when the env is absent.
	// (Tests that shorten it via withTestWriteOpTimeout restore it in t.Cleanup.)
	assert.GreaterOrEqual(t, writeOpTimeout, 30*time.Second,
		"writeOpTimeout must be at least 30s in a clean test environment")
}

// TestInitWriteOpTimeout_ZeroFallsBackToDefault verifies that
// SLIPPY_WRITE_OP_TIMEOUT=0 is rejected by the floor check and falls back to
// defaultWriteOpTimeout. A zero timeout would make context.WithTimeout expire
// instantly, causing every write to fail before the query is even sent.
func TestInitWriteOpTimeout_ZeroFallsBackToDefault(t *testing.T) {
	t.Setenv("SLIPPY_WRITE_OP_TIMEOUT", "0")
	got := initWriteOpTimeout()
	assert.Equal(t, defaultWriteOpTimeout, got,
		"SLIPPY_WRITE_OP_TIMEOUT=0 must fall back to default (floor is 1s)")
}

// TestInitWriteOpTimeout_NegativeFallsBackToDefault verifies that a negative
// value (e.g. -5) is rejected and falls back to defaultWriteOpTimeout.
func TestInitWriteOpTimeout_NegativeFallsBackToDefault(t *testing.T) {
	t.Setenv("SLIPPY_WRITE_OP_TIMEOUT", "-5")
	got := initWriteOpTimeout()
	assert.Equal(t, defaultWriteOpTimeout, got,
		"SLIPPY_WRITE_OP_TIMEOUT=-5 must fall back to default (floor is 1s)")
}

// TestInitWriteOpTimeout_ValidValueIsAccepted verifies that a valid value
// within [minWriteOpTimeout, maxWriteOpTimeout] is accepted as-is.
func TestInitWriteOpTimeout_ValidValueIsAccepted(t *testing.T) {
	t.Setenv("SLIPPY_WRITE_OP_TIMEOUT", "30s")
	got := initWriteOpTimeout()
	assert.Equal(t, 30*time.Second, got,
		"SLIPPY_WRITE_OP_TIMEOUT=30s must be accepted")
}

// TestInitWriteOpTimeout_AbsurdUpperBoundFallsBackToDefault verifies that an
// absurdly large value (e.g. 700s, above the 600s ceiling) falls back to the
// default rather than tying up a handler indefinitely.
func TestInitWriteOpTimeout_AbsurdUpperBoundFallsBackToDefault(t *testing.T) {
	t.Setenv("SLIPPY_WRITE_OP_TIMEOUT", "700s")
	got := initWriteOpTimeout()
	assert.Equal(t, defaultWriteOpTimeout, got,
		"SLIPPY_WRITE_OP_TIMEOUT=700s must fall back to default (ceiling is 600s)")
}

// TestInitWriteOpTimeout_UnsetReturnsDefault verifies that when the env var is
// absent, initWriteOpTimeout returns defaultWriteOpTimeout.
func TestInitWriteOpTimeout_UnsetReturnsDefault(t *testing.T) {
	t.Setenv("SLIPPY_WRITE_OP_TIMEOUT", "")
	got := initWriteOpTimeout()
	assert.Equal(t, defaultWriteOpTimeout, got,
		"unset SLIPPY_WRITE_OP_TIMEOUT must return defaultWriteOpTimeout")
}

// TestSlipWriterAdapter_FailStep_ComponentStep_UpdatesSlipStatus verifies that
// completing a component step with a failure captures the slip status transition
// via updateSlipStatusFn (atomic INSERT SELECT), not via a full store.Update round-trip.
func TestSlipWriterAdapter_FailStep_ComponentStep_UpdatesSlipStatus(t *testing.T) {
	const id = "abc-123"

	var capturedID string
	var capturedStatus slippy.SlipStatus
	var updateCalled bool

	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			return nil
		},
		// One failed component step → checkPipelineCompletion reaches primary-failure branch.
		loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
			return &slippy.Slip{
				CorrelationID: id,
				Status:        slippy.SlipStatusInProgress,
				Steps: map[string]slippy.Step{
					"build": {Status: slippy.StepStatusFailed},
				},
			}, nil
		},
		updateSlipStatusFn: func(_ context.Context, rid string, status slippy.SlipStatus) error {
			capturedID = rid
			capturedStatus = status
			return nil
		},
		updateFn: func(_ context.Context, _ *slippy.Slip) error {
			updateCalled = true
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.FailStep(
		context.Background(),
		id,
		"builds_completed",
		"api",
		"build timeout",
		slippy.StepEnvironment{},
	)
	require.NoError(t, err)

	assert.Equal(t, id, capturedID, "updateSlipStatus must be called with the correlationID")
	assert.Equal(t, slippy.SlipStatusFailed, capturedStatus, "slip status must be Failed when a component step fails")
	assert.False(t, updateCalled, "store.Update must not be called for component-step writes")
}

// TestSlipWriterAdapter_CompleteStep_ComponentStep_CallsCheckPipelineCompletion verifies
// that completing a component step calls Load (via checkPipelineCompletion) but does NOT
// call store.Update — only updateSlipStatusFn if a transition is needed.
// For an in-progress slip with no terminal aggregate step, no status transition occurs.
func TestSlipWriterAdapter_CompleteStep_ComponentStep_CallsCheckPipelineCompletion(t *testing.T) {
	const id = "abc-123"
	var loadCalled bool
	var updateCalled bool
	var updateSlipStatusCalled bool

	store := &mockSlipStore{
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			return nil
		},
		// In-progress slip with no terminal aggregate — completion check short-circuits.
		loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
			loadCalled = true
			return &slippy.Slip{
				CorrelationID: id,
				Status:        slippy.SlipStatusInProgress,
				Steps:         map[string]slippy.Step{},
			}, nil
		},
		updateSlipStatusFn: func(_ context.Context, _ string, _ slippy.SlipStatus) error {
			updateSlipStatusCalled = true
			return nil
		},
		updateFn: func(_ context.Context, _ *slippy.Slip) error {
			updateCalled = true
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.CompleteStep(context.Background(), id, "builds_completed", "api", slippy.StepEnvironment{})
	require.NoError(t, err)

	assert.True(t, loadCalled, "Load must be called by checkPipelineCompletion")
	assert.False(t, updateSlipStatusCalled, "updateSlipStatusFn must NOT be called when slip stays InProgress")
	assert.False(t, updateCalled, "store.Update must not be called for component-step writes")
}

// TestSlipWriterAdapter_ComponentStep_DoesNotCallStoreUpdate is a guard test asserting
// that any component-step path (CompleteStep or FailStep with componentName != "") never
// invokes store.Update. All status writes must go through updateSlipStatusFn.
func TestSlipWriterAdapter_ComponentStep_DoesNotCallStoreUpdate(t *testing.T) {
	const id = "abc-123"

	makeStore := func() (*mockSlipStore, *bool) {
		updateCalled := false
		return &mockSlipStore{
			updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, _ slippy.StepStatus, _ slippy.StateHistoryEntry) error {
				return nil
			},
			loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
				return &slippy.Slip{CorrelationID: id, Status: slippy.SlipStatusInProgress}, nil
			},
			updateFn: func(_ context.Context, _ *slippy.Slip) error {
				updateCalled = true
				return nil
			},
		}, &updateCalled
	}

	t.Run("CompleteStep", func(t *testing.T) {
		store, updateCalled := makeStore()
		adapter := newTestWriterAdapter(store)
		err := adapter.CompleteStep(context.Background(), id, "builds_completed", "api", slippy.StepEnvironment{})
		require.NoError(t, err)
		assert.False(t, *updateCalled, "store.Update must not be called for component CompleteStep")
	})

	t.Run("FailStep", func(t *testing.T) {
		store, updateCalled := makeStore()
		adapter := newTestWriterAdapter(store)
		err := adapter.FailStep(context.Background(), id, "builds_completed", "api", "reason", slippy.StepEnvironment{})
		require.NoError(t, err)
		assert.False(t, *updateCalled, "store.Update must not be called for component FailStep")
	})
}

// TestSlipWriterAdapter_CompleteStep_FromFailed_Recovery verifies that a step
// can transition from a terminal failure status back to completed when re-run
// succeeds. This is the documented `failed → running → completed` recovery flow
// (STATE_MACHINE_V3.md §Recovery Rules) — no step-level state is immutable.
func TestSlipWriterAdapter_CompleteStep_FromFailed_Recovery(t *testing.T) {
	const id = "abc-123"
	var writeCalled bool
	var writtenStatus slippy.StepStatus

	store := &mockSlipStore{
		loadFn: func(_ context.Context, _ string) (*slippy.Slip, error) {
			return &slippy.Slip{
				CorrelationID: id,
				Status:        slippy.SlipStatusFailed,
				Steps:         map[string]slippy.Step{"prod_deploy": {Status: slippy.StepStatusFailed}},
			}, nil
		},
		updateStepWithHistoryFn: func(_ context.Context, _, _, _ string, status slippy.StepStatus, _ slippy.StateHistoryEntry) error {
			writeCalled = true
			writtenStatus = status
			return nil
		},
		updateFn: func(_ context.Context, _ *slippy.Slip) error {
			return nil
		},
	}
	adapter := newTestWriterAdapter(store)

	err := adapter.CompleteStep(context.Background(), id, "prod_deploy", "", slippy.StepEnvironment{})
	require.NoError(t, err, "failed → completed recovery must be permitted")
	assert.True(t, writeCalled, "underlying write must run for recovery transition")
	assert.Equal(t, slippy.StepStatusCompleted, writtenStatus)
}

// --- ClaimSlip (DEVOPS-285) ---

// claimRecorder captures the order of store calls a claim makes, which is the
// property under test: the marker must be durable before the status flips.
type claimRecorder struct {
	calls    []string
	entries  []slippy.StateHistoryEntry
	statuses []slippy.SlipStatus
}

// The claim is one store call since DEVOPS-367; the adapter's job is to forward ifStatus and
// surface the store's outcome, not to sequence writes.
func TestSlipWriterAdapter_ClaimSlip_ForwardsToTheAtomicStoreCall(t *testing.T) {
	var got struct {
		id, by, reason string
		expected       []slippy.SlipStatus
		calls          int
	}
	store := &mockSlipStore{
		claimSlipFn: func(_ context.Context, id string, expected []slippy.SlipStatus, by, reason string) (slippy.ClaimOutcome, error) {
			got.id, got.expected, got.by, got.reason, got.calls = id, expected, by, reason, got.calls+1
			return slippy.ClaimOutcome{Claimed: true, Prior: slippy.SlipStatusFailed, InFlight: true}, nil
		},
	}
	adapter := newTestWriterAdapter(store)
	out, err := adapter.ClaimSlip(
		context.Background(),
		"corr-1",
		[]slippy.SlipStatus{slippy.SlipStatusFailed},
		"rerunner",
		"retrigger builds",
	)
	require.NoError(t, err)
	assert.Equal(t, 1, got.calls, "exactly one store call; no Load, no separate history/status writes")
	assert.Equal(t, "corr-1", got.id)
	assert.Equal(t, []slippy.SlipStatus{slippy.SlipStatusFailed}, got.expected)
	assert.Equal(t, "rerunner", got.by)
	assert.Equal(t, "retrigger builds", got.reason)
	assert.Equal(t, domain.ClaimOutcome{Claimed: true, Prior: slippy.SlipStatusFailed, InFlight: true}, out,
		"the store's whole outcome reaches the handler unchanged, in-flight evidence included")
}

// The idempotent repeat is a SUCCESS the adapter must report as one: Claimed=false with the
// RECORDED prior, not an error and not an invented true (PR #87 sixth review). Both in-flight
// variants are pinned, because it is that field — not Claimed — that tells a rerun caller
// whether the held claim has a run executing behind it (PR #87 seventh review).
func TestSlipWriterAdapter_ClaimSlip_SurfacesTheAlreadyClaimedArm(t *testing.T) {
	for _, inFlight := range []bool{false, true} {
		store := &mockSlipStore{
			claimSlipFn: func(_ context.Context, _ string, _ []slippy.SlipStatus, _, _ string) (slippy.ClaimOutcome, error) {
				return slippy.ClaimOutcome{Claimed: false, Prior: slippy.SlipStatusFailed, InFlight: inFlight}, nil
			},
		}
		out, err := newTestWriterAdapter(store).ClaimSlip(
			context.Background(), "corr-1", []slippy.SlipStatus{slippy.SlipStatusFailed}, "slippy-cli/prejob", "")
		require.NoError(t, err)
		assert.False(t, out.Claimed, "a claim was already held and nothing was written")
		assert.Equal(t, slippy.SlipStatusFailed, out.Prior)
		assert.Equal(t, inFlight, out.InFlight, "the store's evidence reaches the handler unchanged")
	}
}

func TestSlipWriterAdapter_ClaimSlip_PropagatesPreconditionFailure(t *testing.T) {
	store := &mockSlipStore{
		claimSlipFn: func(_ context.Context, id string, _ []slippy.SlipStatus, _, _ string) (slippy.ClaimOutcome, error) {
			return slippy.ClaimOutcome{}, fmt.Errorf("claim %s: %w", id, slippy.ErrClaimPreconditionFailed)
		},
	}
	_, err := newTestWriterAdapter(store).ClaimSlip(context.Background(), "corr-1", nil, "rerunner", "")
	require.ErrorIs(
		t,
		err,
		slippy.ErrClaimPreconditionFailed,
		"the handler maps this to 409; it must survive the adapter unwrapped",
	)
}

func TestSlipWriterAdapter_ReleaseClaim_ForwardsAndPropagatesNotClaimed(t *testing.T) {
	var calls int
	store := &mockSlipStore{releaseClaimFn: func(
		_ context.Context, id, by, reason string,
	) (slippy.ReleaseOutcome, error) {
		calls++
		assert.Equal(t, "corr-1", id)
		assert.Equal(t, "post-job", by)
		assert.Equal(t, "terminal write failed", reason)
		return slippy.ReleaseOutcome{}, fmt.Errorf("release %s: %w", id, slippy.ErrNotClaimed)
	}}
	out, err := newTestWriterAdapter(store).
		ReleaseClaim(context.Background(), "corr-1", "post-job", "terminal write failed")
	require.ErrorIs(t, err, slippy.ErrNotClaimed)
	assert.False(t, out.Released)
	assert.Equal(t, 1, calls)
}

// Work in flight is an outcome the library reports, never an error: every post-job releases
// on exit, so "a sibling is still running" is the expected answer for all but the last one
// and must not read as a failure to the caller. The status comes back on that arm too, since
// the store reads it under the same lock it decides on and a release never changes it.
func TestSlipWriterAdapter_ReleaseClaim_InFlightIsAnOutcomeNotAnError(t *testing.T) {
	store := &mockSlipStore{releaseClaimFn: func(
		_ context.Context, _, _, _ string,
	) (slippy.ReleaseOutcome, error) {
		return slippy.ReleaseOutcome{Released: false, Status: slippy.SlipStatusInProgress}, nil
	}}
	out, err := newTestWriterAdapter(store).ReleaseClaim(context.Background(), "corr-1", "post-job", "")
	require.NoError(t, err, "an in-flight run is an outcome, not an error")
	assert.False(t, out.Released)
	assert.Equal(t, slippy.SlipStatusInProgress, out.Status, "the status is known on the held arm too")
}

// A release that cleared the claim carries the status it found; the release never writes it.
func TestSlipWriterAdapter_ReleaseClaim_ReleasedCarriesStatus(t *testing.T) {
	store := &mockSlipStore{releaseClaimFn: func(
		_ context.Context, _, _, _ string,
	) (slippy.ReleaseOutcome, error) {
		return slippy.ReleaseOutcome{Released: true, Status: slippy.SlipStatusFailed}, nil
	}}
	out, err := newTestWriterAdapter(store).ReleaseClaim(context.Background(), "corr-1", "post-job", "")
	require.NoError(t, err)
	assert.True(t, out.Released)
	assert.Equal(t, slippy.SlipStatusFailed, out.Status)
}

// The claim and release markers must never be configurable as pipeline steps: the library's
// reconstructStepTimingFromHistory backfills a configured step's StartedAt from the first
// `running` history entry naming it, so a collision would serve the claim timestamp as that
// step's start, and pushhookparser derives who holds a claim by scanning for these names.
//
// This service used to guard it with a boot-time warning, because the live config is a Vault
// document this repository cannot see. Since goLibMyCarrier v1.4.0 the LIBRARY rejects both names
// at parse time, which is strictly stronger — and which made that detector unreachable, so it
// was removed. This test pins the library's guarantee here, so a future loosening fails this
// service's suite instead of silently removing the protection it used to provide itself.
func TestPipelineConfig_RejectsMarkerStepNames(t *testing.T) {
	for _, marker := range []string{slippy.ClaimMarkerStep, slippy.ReleaseMarkerStep} {
		t.Run(marker, func(t *testing.T) {
			_, err := slippy.ParsePipelineConfig([]byte(`{
	"name": "colliding",
	"steps": [
		{"name": "push_parsed"},
		{"name": "` + marker + `"}
	]
}`))
			require.Error(t, err, "a config naming a step %q must be refused at parse", marker)
			assert.ErrorIs(t, err, slippy.ErrReservedStepName)
		})
	}

	// And the synthetic config this package's tests run against is not one of them.
	cfg, err := slippy.ParsePipelineConfig([]byte(testPipelineConfigJSON))
	require.NoError(t, err)
	assert.Nil(t, cfg.GetStep(slippy.ClaimMarkerStep))
	assert.Nil(t, cfg.GetStep(slippy.ReleaseMarkerStep))
}

func TestIsLockTimeout(t *testing.T) {
	assert.True(t, isLockTimeout(&pgconn.PgError{Code: "55P03"}))
	assert.True(t, isLockTimeout(fmt.Errorf("failed to lock slip: %w", &pgconn.PgError{Code: "55P03"})))
	assert.False(t, isLockTimeout(&pgconn.PgError{Code: "57014"}), "statement timeout is not a lock timeout")
	assert.False(t, isLockTimeout(errors.New("boom")))
	assert.False(t, isLockTimeout(nil))
}

func TestWriteWithLockRetry(t *testing.T) {
	a := &SlipWriterAdapter{}
	lockErr := &pgconn.PgError{Code: "55P03"}
	newSpan := func() trace.Span {
		_, span := otel.Tracer("test").Start(context.Background(), "t")
		return span
	}

	t.Run("retries lock timeout then succeeds", func(t *testing.T) {
		calls := 0
		err := a.writeWithLockRetry(context.Background(), newSpan(), func(context.Context, trace.Span) error {
			calls++
			if calls < 2 {
				return lockErr
			}
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, 2, calls)
	})

	t.Run("non-lock error is not retried", func(t *testing.T) {
		boom := errors.New("boom")
		calls := 0
		err := a.writeWithLockRetry(context.Background(), newSpan(), func(context.Context, trace.Span) error {
			calls++
			return boom
		})
		require.ErrorIs(t, err, boom)
		assert.Equal(t, 1, calls)
	})

	t.Run("gives up after maxLockRetries", func(t *testing.T) {
		calls := 0
		err := a.writeWithLockRetry(context.Background(), newSpan(), func(context.Context, trace.Span) error {
			calls++
			return lockErr
		})
		require.Error(t, err)
		assert.True(t, isLockTimeout(err))
		assert.Equal(t, maxLockRetries+1, calls)
	})
}

func TestTranslateStoreError(t *testing.T) {
	assert.ErrorIs(t, translateStoreError(&pgconn.PgError{Code: "55P03"}), domain.ErrWriteContended)
	assert.ErrorIs(t,
		translateStoreError(fmt.Errorf("failed to lock slip: %w", &pgconn.PgError{Code: "55P03"})),
		domain.ErrWriteContended)
	assert.ErrorIs(t, translateStoreError(&pgconn.PgError{Code: "57014"}), domain.ErrStatementTimeout)

	boom := errors.New("boom") // unrecognized errors pass through unchanged
	assert.Equal(t, boom, translateStoreError(boom))
	assert.NoError(t, translateStoreError(nil))
}

// assumedLockTimeout documents the goLibMyCarrier/postgres server-side lock_timeout that a
// single lock wait can consume; used only to guard the retry budget below.
const assumedLockTimeout = 10 * time.Second

func TestLockRetryBudgetFitsWriteTimeout(t *testing.T) {
	// (maxLockRetries+1) attempts, each able to wait up to a lock_timeout, must finish inside
	// the write-op budget — else the outer context expires first and the write surfaces as a
	// generic 504 instead of the retryable 503 (domain.ErrWriteContended).
	worst := time.Duration(maxLockRetries+1) * assumedLockTimeout
	assert.Less(t, worst, defaultWriteOpTimeout,
		"lock-retry worst case %s must stay under writeOpTimeout %s", worst, defaultWriteOpTimeout)
}
