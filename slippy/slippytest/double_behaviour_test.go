package slippytest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MyCarrier-DevOps/slippy-api/slippy"
)

// fixedReleaseStore answers every release the same way, whatever is in flight.
type fixedReleaseStore struct {
	*MockStore
	released bool
}

func (s fixedReleaseStore) ReleaseClaim(
	context.Context, string, string, string,
) (slippy.ReleaseOutcome, error) {
	return slippy.ReleaseOutcome{Released: s.released}, nil
}

// The contract must reject a store that gets the release decision wrong, not only accept one
// that gets it right.
func TestClaimContract_RejectsAWrongReleaseDecision(t *testing.T) {
	tests := []struct {
		caseName string
		released bool
		wantErr  string
	}{
		{
			caseName: "a claim is not released while a componentless aggregate start is in flight",
			released: true,
			wantErr:  "release cleared a claim with a step in flight",
		},
		{
			caseName: "a componentless completion lands on the aggregate step and the claim releases",
			released: false,
			wantErr:  "release refused with nothing in flight",
		},
	}
	for _, tt := range tests {
		t.Run(tt.caseName, func(t *testing.T) {
			store := NewMockStore()
			store.AddSlip(&slippy.Slip{CorrelationID: "c1", Status: slippy.SlipStatusFailed})
			tc := caseByName(claimContractSequence("c1"), tt.caseName)
			require.Equal(t, tt.caseName, tc.Name)

			err := tc.Run(context.Background(), fixedReleaseStore{MockStore: store, released: tt.released})
			require.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestCaseByName_UnknownCasePanics(t *testing.T) {
	assert.Panics(t, func() { caseByName(claimContractSequence("c1"), "no such case") })
}

func TestMockGitHubAPI_GetCommitAncestry_DepthLimit(t *testing.T) {
	api := NewMockGitHubAPI()
	api.SetAncestry("o", "r", "main", []string{"a", "b", "c"})
	for depth, want := range map[int][]string{
		0: {"a", "b", "c"}, // no limit
		2: {"a", "b"},
		3: {"a", "b", "c"},
		9: {"a", "b", "c"},
	} {
		got, err := api.GetCommitAncestry(context.Background(), "o", "r", "main", depth)
		require.NoError(t, err)
		assert.Equal(t, want, got, "depth %d", depth)
	}
}

func TestTieBreak(t *testing.T) {
	now := time.Now()
	older := &slippy.Slip{CorrelationID: "a", UpdatedAt: now}
	newer := &slippy.Slip{CorrelationID: "z", UpdatedAt: now.Add(time.Second)}
	sameTime := &slippy.Slip{CorrelationID: "b", UpdatedAt: now}

	assert.True(t, tieBreak(newer, older), "the newest row comes first")
	assert.True(t, tieBreak(older, sameTime), "then the lowest id")
	assert.False(t, tieBreak(sameTime, older))
	assert.False(t, tieBreak(older, older), "a row does not sort before itself")
}

func TestMockStore_StepWrites_Claimant(t *testing.T) {
	const step = "unit_tests"
	tests := []struct {
		name      string
		component string
		status    slippy.StepStatus
		want      string
		wantEntry string // after UpdateStepWithHistory with ClaimedBy "new"
	}{
		{name: "step start", status: slippy.StepStatusRunning, want: "", wantEntry: "new"},
		{name: "step end", status: slippy.StepStatusCompleted, want: "", wantEntry: ""},
		{
			name: "component start keeps the step's claimant", component: "api",
			status: slippy.StepStatusRunning, want: "old", wantEntry: "old",
		},
		{name: "component end", component: "api", status: slippy.StepStatusCompleted, want: "", wantEntry: ""},
	}
	newStore := func() *MockStore {
		store := NewMockStore()
		store.AddSlip(&slippy.Slip{CorrelationID: "c1", Steps: map[string]slippy.Step{step: {ClaimedBy: "old"}}})
		return store
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			store := newStore()
			require.NoError(t, store.UpdateStep(ctx, "c1", step, tt.component, tt.status))
			assert.Equal(t, tt.want, store.Slips["c1"].Steps[step].ClaimedBy)

			store = newStore()
			require.NoError(t, store.UpdateStepWithHistory(ctx, "c1", step, tt.component, tt.status,
				slippy.StateHistoryEntry{Step: step, ClaimedBy: "new"}))
			assert.Equal(t, tt.wantEntry, store.Slips["c1"].Steps[step].ClaimedBy)
		})
	}
}

func TestMockStore_UpdateStepWithHistory_KeepsOtherSteps(t *testing.T) {
	ctx := context.Background()
	store := NewMockStore()
	store.AddSlip(&slippy.Slip{
		CorrelationID: "c1",
		Steps:         map[string]slippy.Step{"builds": {Status: slippy.StepStatusCompleted}},
	})
	store.AddSlip(&slippy.Slip{CorrelationID: "no-steps"})
	store.Slips["no-steps"].Steps = nil

	for _, id := range []string{"c1", "no-steps"} {
		require.NoError(t, store.UpdateStepWithHistory(ctx, id, "unit_tests", "", slippy.StepStatusRunning,
			slippy.StateHistoryEntry{Step: "unit_tests"}))
		assert.Equal(t, slippy.StepStatusRunning, store.Slips[id].Steps["unit_tests"].Status)
	}
	assert.Equal(t, slippy.StepStatusCompleted, store.Slips["c1"].Steps["builds"].Status)
}

func TestMockStore_SetComponentImageTag(t *testing.T) {
	ctx := context.Background()
	newStore := func() *MockStore {
		store := NewMockStore()
		store.AddSlip(&slippy.Slip{CorrelationID: "c1", Aggregates: map[string][]slippy.ComponentStepData{
			"builds":     {{Component: "api"}, {Component: "worker"}},
			"unit_tests": {{Component: "api"}, {Component: "web"}},
		}})
		return store
	}
	tagsOf := func(store *MockStore, column string) map[string]string {
		tags := map[string]string{}
		for _, c := range store.Slips["c1"].Aggregates[column] {
			tags[c.Component] = c.ImageTag
		}
		return tags
	}

	t.Run("every entry of the component is tagged and no other", func(t *testing.T) {
		store := newStore()
		require.NoError(t, store.SetComponentImageTag(ctx, "c1", "build", "api", "v1"))
		assert.Equal(t, map[string]string{"api": "v1", "worker": ""}, tagsOf(store, "builds"))
		assert.Equal(t, map[string]string{"api": "v1", "web": ""}, tagsOf(store, "unit_tests"))
	})

	t.Run("a component of another column is found", func(t *testing.T) {
		store := newStore()
		require.NoError(t, store.SetComponentImageTag(ctx, "c1", "build", "web", "v1"))
		assert.Equal(t, map[string]string{"api": "", "web": "v1"}, tagsOf(store, "unit_tests"))
		assert.Equal(t, map[string]string{"api": "", "worker": ""}, tagsOf(store, "builds"))
	})

	t.Run("errors", func(t *testing.T) {
		store := newStore()
		require.ErrorContains(t, store.SetComponentImageTag(ctx, "c1", "build", "ghost", "v1"), "not found")
		require.ErrorIs(t, store.SetComponentImageTag(ctx, "nope", "build", "api", "v1"), slippy.ErrSlipNotFound)
		store.SetImageTagError = errors.New("boom")
		require.ErrorIs(t, store.SetComponentImageTag(ctx, "c1", "build", "api", "v1"), store.SetImageTagError)
	})
}
