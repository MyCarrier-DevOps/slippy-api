//go:build integration

package slippy

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func environmentStepStore(t *testing.T) (*pgxpool.Pool, *PostgresStore, *Client) {
	t.Helper()
	ctx := context.Background()
	cfg := exampleConfig(t)
	pool := newPGMigrationTestPool(t)
	_, err := RunPostgresMigrations(ctx, pool, PostgresMigrateOptions{PipelineConfig: cfg})
	require.NoError(t, err)
	store, err := NewPostgresStore(pool, cfg, nil)
	require.NoError(t, err)
	return pool, store, retiredStepClient(t, store, cfg)
}

func componentStatus(t *testing.T, pool *pgxpool.Pool, id, step, component string) string {
	t.Helper()
	var status string
	require.NoError(t, pool.QueryRow(context.Background(),
		"SELECT status::text FROM slip_component_states WHERE correlation_id = $1 AND step = $2 AND component = $3",
		id, step, component).Scan(&status))
	return status
}

// DEVOPS-799: qa is released with production, so its tests report to preprod_tests after the gate
// has used that step. Every such write is recorded as a component named after the environment, and
// changes neither the step nor the slip.
func TestEnvironmentStep_FrozenAfterTheGate_Integration(t *testing.T) {
	ctx := context.Background()
	pool, store, client := environmentStepStore(t)
	uat, qa := StepEnvironment{Name: "uat"}, StepEnvironment{Name: "qa"}

	for verb, want := range map[string]StepStatus{
		"start": StepStatusRunning, "hold": StepStatusHeld, "complete": StepStatusCompleted, "fail": StepStatusFailed,
		"skip": StepStatusSkipped, "abort": StepStatusAborted, "timeout": StepStatusTimeout,
	} {
		t.Run(verb, func(t *testing.T) {
			id := "frozen-" + verb
			mustCreate(t, store, id)
			require.NoError(t, client.CompleteStep(ctx, id, "preprod_deploy", "", uat))
			require.NoError(t, client.CompleteStep(ctx, id, "preprod_tests", "", uat))
			require.NoError(t, client.CompleteStep(ctx, id, "prod_gate", "", StepEnvironment{}))
			before, err := store.Load(ctx, id)
			require.NoError(t, err)

			require.NoError(t, environmentWrites(client, id, "preprod_tests", "", qa)[verb](ctx))

			after, err := store.Load(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, before.Steps, after.Steps)
			assert.Equal(t, before.Status, after.Status)
			require.Len(t, after.StateHistory, len(before.StateHistory)+1)
			entry := after.StateHistory[len(after.StateHistory)-1]
			assert.Equal(t, "preprod_tests", entry.Step)
			assert.Equal(t, "qa", entry.Component)
			assert.Equal(t, "qa", entry.Environment)
			assert.Equal(t, want, entry.Status)
			assert.Equal(t, string(want), componentStatus(t, pool, id, "preprod_tests", "qa"))
			assert.Equal(t, "completed", componentStatus(t, pool, id, "preprod_tests", ""))
		})
	}
}

// A secondary write never sets the step, also while no gate has used it: a failure leaves the step and
// the slip as they were.
func TestEnvironmentStep_SecondaryBeforeTheGate_Integration(t *testing.T) {
	ctx := context.Background()
	pool, store, client := environmentStepStore(t)
	mustCreate(t, store, "secondary")
	require.NoError(t, client.CompleteStep(ctx, "secondary", "preprod_tests", "", StepEnvironment{Name: "uat"}))
	before, err := store.Load(ctx, "secondary")
	require.NoError(t, err)

	qa := StepEnvironment{Name: "qa", Secondary: true}
	require.NoError(t, client.FailStep(ctx, "secondary", "preprod_tests", "", "tests failed", qa))

	after, err := store.Load(ctx, "secondary")
	require.NoError(t, err)
	assert.Equal(t, before.Steps, after.Steps)
	assert.Equal(t, before.Status, after.Status)
	assert.Equal(t, "failed", componentStatus(t, pool, "secondary", "preprod_tests", "qa"))
	assert.Equal(t, "completed", componentStatus(t, pool, "secondary", "preprod_tests", ""))
}

// A run that had set the step to running before the gate completed still ends it. Recorded only, its
// end would leave the step running for good, and with it the slip's claim. No other run may end it.
func TestEnvironmentStep_AStartedRunEndsAfterTheGate_Integration(t *testing.T) {
	ctx := context.Background()
	pool, store, client := environmentStepStore(t)
	uat, qa := StepEnvironment{Name: "uat"}, StepEnvironment{Name: "qa"}

	for verb, want := range map[string]StepStatus{
		"complete": StepStatusCompleted, "fail": StepStatusFailed, "skip": StepStatusSkipped,
		"abort": StepStatusAborted, "timeout": StepStatusTimeout,
	} {
		for opened, open := range map[string]func(context.Context) error{
			"start": environmentWrites(client, "ends-"+verb+"-start", "preprod_tests", "", uat)["start"],
			"hold":  environmentWrites(client, "ends-"+verb+"-hold", "preprod_tests", "", uat)["hold"],
		} {
			t.Run(opened+" then "+verb, func(t *testing.T) {
				id := "ends-" + verb + "-" + opened
				mustCreate(t, store, id)
				require.NoError(t, open(ctx))
				require.NoError(t, client.CompleteStep(ctx, id, "prod_gate", "", StepEnvironment{}))
				running, err := store.Load(ctx, id)
				require.NoError(t, err)

				require.NoError(t, client.FailStep(ctx, id, "preprod_tests", "", "tests failed", qa))
				other, err := store.Load(ctx, id)
				require.NoError(t, err)
				assert.Equal(t, running.Steps, other.Steps, "qa did not start this run")
				assert.Equal(t, "failed", componentStatus(t, pool, id, "preprod_tests", "qa"))

				require.NoError(t, environmentWrites(client, id, "preprod_tests", "", uat)[verb](ctx))
				ended, err := store.Load(ctx, id)
				require.NoError(t, err)
				assert.Equal(t, want, ended.Steps["preprod_tests"].Status)
				entry := ended.StateHistory[len(ended.StateHistory)-1]
				assert.Empty(t, entry.Component, "a write that set the step has no component")
				assert.Equal(t, "uat", entry.Environment)

				require.NoError(t, client.StartStep(ctx, id, "preprod_tests", "", "", uat))
				again, err := store.Load(ctx, id)
				require.NoError(t, err)
				assert.Equal(t, ended.Steps, again.Steps, "the step is frozen once the run has ended")
			})
		}
	}
}

// A second start after the gate is frozen, also while the first run is still going.
func TestEnvironmentStep_AStartAfterTheGateIsFrozen_Integration(t *testing.T) {
	ctx := context.Background()
	pool, store, client := environmentStepStore(t)
	uat := StepEnvironment{Name: "uat"}
	mustCreate(t, store, "restart")
	require.NoError(t, client.StartStep(ctx, "restart", "preprod_tests", "", "", uat))
	require.NoError(t, client.CompleteStep(ctx, "restart", "prod_gate", "", StepEnvironment{}))

	require.NoError(t, client.StartStep(ctx, "restart", "preprod_tests", "", "", uat))

	assert.Equal(t, "running", componentStatus(t, pool, "restart", "preprod_tests", "uat"))
}

// The gate freezes the steps it requires only once it has completed, and only those steps.
func TestEnvironmentStep_NotFrozen_Integration(t *testing.T) {
	ctx := context.Background()
	_, store, client := environmentStepStore(t)
	env := StepEnvironment{Name: "uat"}

	tests := map[string]struct {
		gate func(id string) error
		step string
	}{
		"gate pending": {gate: func(string) error { return nil }, step: "preprod_tests"},
		"gate running": {gate: func(id string) error {
			return client.StartStep(ctx, id, "prod_gate", "", "", StepEnvironment{})
		}, step: "preprod_tests"},
		"gate failed": {gate: func(id string) error {
			return client.FailStep(ctx, id, "prod_gate", "", "no", StepEnvironment{})
		}, step: "preprod_tests"},
		"a step the gate does not require": {gate: func(id string) error {
			return client.CompleteStep(ctx, id, "prod_gate", "", StepEnvironment{})
		}, step: "prod_tests"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			id := "open-" + name
			mustCreate(t, store, id)
			require.NoError(t, tt.gate(id))

			require.NoError(t, client.FailStep(ctx, id, tt.step, "", "tests failed", env))

			got, err := store.Load(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, StepStatusFailed, got.Steps[tt.step].Status)
			assert.Equal(t, SlipStatusFailed, got.Status)
			entry := got.StateHistory[len(got.StateHistory)-1]
			assert.Empty(t, entry.Component, "a write that set the step has no component")
			assert.Equal(t, "uat", entry.Environment)
		})
	}
}
