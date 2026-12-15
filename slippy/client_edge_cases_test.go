package slippy

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// warnings returns the fields of every warning whose message contains text.
func (l *capturingLogger) warnings(text string) []map[string]interface{} {
	var found []map[string]interface{}
	for _, call := range l.calls {
		if call.level == "warn" && strings.Contains(call.message, text) {
			found = append(found, call.fields)
		}
	}
	return found
}

func TestClampRunes_Boundaries(t *testing.T) {
	const threeBytes = "€"
	atCeiling := strings.Repeat("a", maxMarkerFieldBytes)
	// 341 three-byte runes are 1023 bytes: over the ceiling once one more byte is added, and
	// 340 of them are 1020 bytes, so one ASCII byte brings the kept part to exactly the budget.
	exactBudget := "a" + strings.Repeat(threeBytes, 340)
	require.Len(t, exactBudget, maxMarkerFieldBytes-len("…"))

	tests := []struct {
		name  string
		in    string
		limit int
		want  string
	}{
		{name: "short", in: "abc", limit: 5, want: "abc"},
		{name: "exactly the rune limit", in: "abcde", limit: 5, want: "abcde"},
		{name: "over the rune limit", in: "abcdef", limit: 5, want: "abcd…"},
		{name: "exactly the byte ceiling", in: atCeiling, limit: 2000, want: atCeiling},
		{name: "the kept part fills the byte budget", in: exactBudget + "bbbb", limit: 342, want: exactBudget + "…"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, clampRunes(tt.in, tt.limit))
		})
	}
}

const minimalPipelineJSON = `{"version":"1","name":"env","steps":[{"name":"push_parsed","description":"d"}]}`

func TestConfigFromEnv_PipelineConfigAndDepths(t *testing.T) {
	defaults := DefaultConfig()

	t.Run("a valid pipeline config is loaded", func(t *testing.T) {
		t.Setenv(PipelineConfigEnvVar, minimalPipelineJSON)
		cfg := ConfigFromEnv()
		require.NotNil(t, cfg.PipelineConfig)
		assert.Equal(t, "env", cfg.PipelineConfig.Name)
	})

	t.Run("no pipeline config", func(t *testing.T) {
		t.Setenv(PipelineConfigEnvVar, "")
		assert.Nil(t, ConfigFromEnv().PipelineConfig)
		_, err := LoadPipelineConfig()
		require.ErrorContains(t, err, "is not set")
	})

	t.Run("a zero depth keeps the default", func(t *testing.T) {
		t.Setenv("SLIPPY_ANCESTRY_DEPTH", "0")
		t.Setenv("SLIPPY_ANCESTRY_MAX_DEPTH", "0")
		cfg := ConfigFromEnv()
		assert.Equal(t, defaults.AncestryDepth, cfg.AncestryDepth)
		assert.Equal(t, defaults.AncestryMaxDepth, cfg.AncestryMaxDepth)
	})

	t.Run("a positive depth is used", func(t *testing.T) {
		t.Setenv("SLIPPY_ANCESTRY_DEPTH", "1")
		t.Setenv("SLIPPY_ANCESTRY_MAX_DEPTH", "2")
		cfg := ConfigFromEnv()
		assert.Equal(t, 1, cfg.AncestryDepth)
		assert.Equal(t, 2, cfg.AncestryMaxDepth)
	})
}

func TestPipelineConfig_ImplicitGatePrerequisite(t *testing.T) {
	cfg, err := ParsePipelineConfig([]byte(`{"version":"1","name":"gate","steps":[
		{"name":"first","description":"d"},
		{"name":"gate","description":"d","is_gate":true},
		{"name":"after","description":"d"}]}`))
	require.NoError(t, err)

	assert.Equal(t, []string{"gate"}, cfg.GetEffectivePrerequisites("after"), "a later step waits for the gate")
	assert.Empty(t, cfg.GetEffectivePrerequisites("first"), "an earlier step does not")
}

func TestPipelineConfig_CycleErrorNamesTheWholeCycle(t *testing.T) {
	cfg := &PipelineConfig{Steps: []StepConfig{
		{Name: "a", Prerequisites: []string{"b"}},
		{Name: "b", Prerequisites: []string{"a"}},
	}}
	require.EqualError(t, cfg.detectCircularDependencies(), "circular dependency detected: a -> b -> a")
}

func TestExtractCommitFromImageTag_IgnoresTheImageName(t *testing.T) {
	assert.Equal(t, "1234567", extractCommitFromImageTag("mycarrier/svc-abcdef12-x:v1.2.3-1234567"))
}

func TestAncestryError_ShortensTheCommit(t *testing.T) {
	for sha, want := range map[string]string{"abc": "abc", "1234567890": "1234567"} {
		msg := (&AncestryError{Repository: "o/r", CommitSHA: sha, Err: errors.New("boom")}).Error()
		assert.Contains(t, msg, want)
		assert.NotContains(t, msg, "12345678")
	}
}

func TestClient_HistoryReadsAndDefaults(t *testing.T) {
	ctx := context.Background()
	store := NewMockStore()
	store.AddSlip(&Slip{CorrelationID: "c1", StateHistory: []StateHistoryEntry{
		{Step: "builds"}, {Step: "unit_tests"}, {Step: "builds", Message: "last"},
	}})
	client := NewClientWithDependencies(store, NewMockGitHubAPI(), Config{})

	step, err := client.GetStepHistory(ctx, "c1", "unit_tests")
	require.NoError(t, err)
	assert.Equal(t, []StateHistoryEntry{{Step: "unit_tests"}}, step)

	for limit, want := range map[int]int{0: 3, 1: 1, 3: 3, 10: 3} {
		recent, err := client.GetRecentHistory(ctx, "c1", limit)
		require.NoError(t, err)
		require.Len(t, recent, want, "limit %d", limit)
		assert.Equal(t, "last", recent[want-1].Message, "the newest entries are kept")
	}

	require.NoError(t, client.AppendHistoryEntry(ctx, "c1", StateHistoryEntry{Step: "x"}))
	require.NoError(t, client.AppendHistoryEntry(ctx, "c1", StateHistoryEntry{Step: "x", Actor: "someone"}))
	require.Len(t, store.AppendHistoryCalls, 2)
	assert.Equal(t, LibraryActor, store.AppendHistoryCalls[0].Entry.Actor, "the default actor")
	assert.Equal(t, "someone", store.AppendHistoryCalls[1].Entry.Actor, "the caller's actor is kept")
}

// abortFailsStore fails only the write that marks a step aborted.
type abortFailsStore struct {
	*MockStore
	err error
}

func (s abortFailsStore) UpdateStepWithHistory(
	ctx context.Context, correlationID, stepName, componentName string, status StepStatus, entry StateHistoryEntry,
) error {
	if status == StepStatusAborted && s.err != nil {
		return s.err
	}
	return s.MockStore.UpdateStepWithHistory(ctx, correlationID, stepName, componentName, status, entry)
}

func TestClient_WaitForPrerequisites_AbortFailureIsLogged(t *testing.T) {
	tests := []struct {
		name          string
		component     string
		abortErr      error
		wantWarnings  int
		wantComponent bool
	}{
		{name: "the abort is recorded"},
		{name: "the abort fails", abortErr: errors.New("boom"), wantWarnings: 1},
		{
			name:          "the abort of a component fails",
			component:     "api",
			abortErr:      errors.New("boom"),
			wantWarnings:  1,
			wantComponent: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := NewMockStore()
			store.AddSlip(&Slip{
				CorrelationID: "c1",
				Status:        SlipStatusInProgress,
				Steps:         map[string]Step{"unit_tests": {Status: StepStatusFailed}},
			})
			log := &capturingLogger{}
			client := NewClientWithDependencies(abortFailsStore{store, tt.abortErr}, NewMockGitHubAPI(), Config{
				HoldTimeout: time.Second, PollInterval: time.Millisecond, Logger: log,
			})

			err := client.WaitForPrerequisites(context.Background(), HoldOptions{
				CorrelationID: "c1", Prerequisites: []string{"unit_tests"}, StepName: "dev_deploy",
				ComponentName: tt.component,
			})

			require.ErrorIs(t, err, ErrPrerequisiteFailed)
			warnings := log.warnings("failed to set aborted status")
			require.Len(t, warnings, tt.wantWarnings)
			if tt.wantWarnings > 0 {
				_, hasComponent := warnings[0]["component_name"]
				assert.Equal(t, tt.wantComponent, hasComponent)
			}
		})
	}
}

func TestClient_CompleteStep_LogsAFailedCompletionCheck(t *testing.T) {
	for name, loadErr := range map[string]error{"check passes": nil, "check fails": errors.New("boom")} {
		t.Run(name, func(t *testing.T) {
			store := NewMockStore()
			store.AddSlip(&Slip{
				CorrelationID: "c1",
				Status:        SlipStatusInProgress,
				Steps:         map[string]Step{"dev_deploy": {Status: StepStatusRunning}},
			})
			store.LoadError = loadErr
			log := &capturingLogger{}
			client := NewClientWithDependencies(store, NewMockGitHubAPI(),
				Config{PipelineConfig: testPipelineConfig(), Logger: log})

			require.NoError(t, client.CompleteStep(context.Background(), "c1", "dev_deploy", "", StepEnvironment{}),
				"the step write itself succeeded")

			assert.Equal(t, loadErr != nil, len(log.warnings("pipeline completion check failed")) == 1)
		})
	}
}

func TestClient_RunPostExecution_FailureReason(t *testing.T) {
	for given, want := range map[string]string{"": "workflow failed", "exit 1": "exit 1"} {
		t.Run(want, func(t *testing.T) {
			store := NewMockStore()
			store.AddSlip(&Slip{CorrelationID: "c1", Status: SlipStatusInProgress, Steps: map[string]Step{}})
			client := NewClientWithDependencies(store, NewMockGitHubAPI(), Config{PipelineConfig: testPipelineConfig()})

			_, err := client.RunPostExecution(context.Background(), PostExecutionOptions{
				CorrelationID: "c1", StepName: "dev_deploy", FailureMessage: given,
			})

			require.NoError(t, err)
			require.NotEmpty(t, store.AppendHistoryCalls)
			assert.Equal(t, want, store.AppendHistoryCalls[0].Entry.Message)
		})
	}
}

func TestClient_CreateSlipForPush_BackstopReturnsTheResetError(t *testing.T) {
	boom := errors.New("reset broke")
	store := NewMockStore()
	store.CreateErrorOnce["c1"] = ErrDuplicateSlip
	store.SeedOnCreate["c1"] = &Slip{
		CorrelationID: "c1", Repository: "owner/repo", Branch: "main", CommitSHA: "sha1", Status: SlipStatusCompleted,
	}
	store.ResetInPlaceError = boom
	client := NewClientWithDependencies(store, NewMockGitHubAPI(), Config{PipelineConfig: testPipelineConfig()})

	_, err := client.CreateSlipForPush(context.Background(), PushOptions{
		CorrelationID: "c1", Repository: "owner/repo", Branch: "main", CommitSHA: "sha1",
	})

	require.ErrorIs(t, err, boom)
}

func TestClient_ResolveAncestors_WarnsAboutACherryPick(t *testing.T) {
	log := &capturingLogger{}
	client := NewClientWithDependencies(NewMockStore(), NewMockGitHubAPI(), Config{Logger: log})

	client.resolveAndAbandonAncestors(context.Background(), PushOptions{
		Repository: "owner/repo", CommitSHA: "sha1",
		CommitMessage: "Fix\n\n(cherry picked from commit 0123456789abcdef0123456789abcdef01234567)",
	})

	assert.Len(t, log.warnings("Cherry-pick detected"), 1)
}

func TestClient_ResolveAncestors_FailedPromotionIsAWarning(t *testing.T) {
	for name, promoteErr := range map[string]error{"promoted": nil, "promotion fails": errors.New("boom")} {
		t.Run(name, func(t *testing.T) {
			store := NewMockStore()
			store.AddSlip(&Slip{
				CorrelationID: "feature", Repository: "owner/repo", CommitSHA: "head-sha",
				Branch: "feature/x", Status: SlipStatusInProgress,
			})
			store.UpdateSlipStatusError = promoteErr
			github := NewMockGitHubAPI()
			github.SetPRHeadCommit("owner", "repo", 77, "head-sha")
			github.SetAncestry("owner", "repo", "head-sha", []string{"head-sha"})
			client := NewClientWithDependencies(store, github, Config{})

			ancestry, warnings := client.resolveAndAbandonAncestors(context.Background(), PushOptions{
				CorrelationID: "merge", Repository: "owner/repo", Branch: "main", CommitSHA: "merge-sha",
				CommitMessage: "Add thing (#77)",
			})

			require.Len(t, ancestry, 1, "the ancestry is kept either way")
			if promoteErr == nil {
				assert.Empty(t, warnings)
				return
			}
			require.Len(t, warnings, 1)
			assert.ErrorIs(t, warnings[0], ErrAncestorUpdateFailed)
			assert.ErrorContains(t, warnings[0], "boom")
		})
	}
}

func TestClient_FindSlipsInPRBranchHistory_SearchDepths(t *testing.T) {
	for name, tt := range map[string]struct {
		maxDepth int
		want     []int
	}{
		"max equal to the first depth searches once": {maxDepth: 5, want: []int{5}},
		"a larger max is searched second":            {maxDepth: 9, want: []int{5, 9}},
	} {
		t.Run(name, func(t *testing.T) {
			github := NewMockGitHubAPI()
			github.SetAncestry("owner", "repo", "head", []string{"head"})
			client := NewClientWithDependencies(NewMockStore(), github,
				Config{AncestryDepth: 5, AncestryMaxDepth: tt.maxDepth})

			slips, err := client.findSlipsInPRBranchHistory(
				context.Background(), "owner", "repo", "owner/repo", "head")

			require.NoError(t, err)
			assert.Empty(t, slips)
			var depths []int
			for _, call := range github.GetCommitAncestryCalls {
				depths = append(depths, call.Depth)
			}
			assert.Equal(t, tt.want, depths)
		})
	}
}
