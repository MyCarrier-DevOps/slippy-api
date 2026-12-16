package slippy

import (
	"context"
	"errors"
	"testing"

	"github.com/pashagolub/pgxmock/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// environmentSteps are the steps of the example configs that several environments write.
var environmentSteps = []string{
	"dev_deploy", "dev_tests", "preprod_deploy", "preprod_tests", "prod_deploy", "prod_tests",
}

func exampleConfig(t *testing.T) *PipelineConfig {
	t.Helper()
	cfg, err := LoadPipelineConfigFromFile("production.json")
	require.NoError(t, err)
	return cfg
}

// environmentWrites is every verb that reports a run, as a write of step from env.
func environmentWrites(
	c *Client,
	id, step, component string,
	env StepEnvironment,
) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"start":    func(ctx context.Context) error { return c.StartStep(ctx, id, step, component, "run-1", env) },
		"hold":     func(ctx context.Context) error { return c.HoldStep(ctx, id, step, component, "builds", env) },
		"complete": func(ctx context.Context) error { return c.CompleteStep(ctx, id, step, component, env) },
		"fail":     func(ctx context.Context) error { return c.FailStep(ctx, id, step, component, "boom", env) },
		"skip":     func(ctx context.Context) error { return c.SkipStep(ctx, id, step, component, "n/a", env) },
		"abort":    func(ctx context.Context) error { return c.AbortStep(ctx, id, step, component, "upstream", env) },
		"timeout":  func(ctx context.Context) error { return c.TimeoutStep(ctx, id, step, component, "slow", env) },
	}
}

func TestPipelineConfig_ExampleFiles_MarkTheEnvironmentSteps(t *testing.T) {
	for _, file := range []string{"default.json", "production.json"} {
		cfg, err := LoadPipelineConfigFromFile(file)
		require.NoError(t, err)
		var marked []string
		for _, step := range cfg.Steps {
			if cfg.IsEnvironmentStep(step.Name) {
				marked = append(marked, step.Name)
			}
		}
		assert.Equal(t, environmentSteps, marked, file)
		assert.False(t, cfg.IsEnvironmentStep("not_a_step"), file)
	}
	var none *PipelineConfig
	assert.False(t, none.IsEnvironmentStep("dev_deploy"), "a client without a config has no environment steps")
}

func TestPipelineConfig_GatesOver(t *testing.T) {
	cfg := exampleConfig(t)
	assert.Equal(t, []string{"prod_gate"}, cfg.GatesOver("preprod_deploy"))
	assert.Equal(t, []string{"prod_gate"}, cfg.GatesOver("preprod_tests"))
	assert.Empty(t, cfg.GatesOver("prod_deploy"), "a step after the gate feeds no gate")
	assert.Empty(t, cfg.GatesOver("dev_tests"))
	assert.Empty(t, cfg.GatesOver("prod_canary"), "prod_release_created requires the gate, and is no gate itself")
}

// A write to an environment step that names no environment, or a name that is no lowercase DNS
// label, changes nothing.
func TestClient_EnvironmentStep_RefusesAWriteWithoutAValidEnvironment(t *testing.T) {
	for _, env := range []string{"", "UAT", "uat_1", "-uat", "uat-", "uat ", "a.b", string(make([]byte, 64))} {
		for _, component := range []string{"", "api"} {
			store := NewMockStore()
			store.AddSlip(createTestSlip("c1"))
			client := NewClientWithDependencies(store, NewMockGitHubAPI(), Config{PipelineConfig: exampleConfig(t)})

			for verb, write := range environmentWrites(client, "c1", "dev_tests", component, StepEnvironment{Name: env}) {
				err := write(context.Background())
				require.ErrorIs(t, err, ErrInvalidEnvironment, "%s env=%q component=%q", verb, env, component)
				var stepErr *StepError
				require.ErrorAs(t, err, &stepErr)
				assert.Equal(t, "dev_tests", stepErr.StepName)
			}
			assert.Empty(t, store.UpdateStepCalls, "env=%q component=%q", env, component)
		}
	}
}

func TestClient_EnvironmentStep_AcceptsANamedWrite(t *testing.T) {
	for _, env := range []string{"uat", "feature14", "saia-feature1235", "q"} {
		store := NewMockStore()
		store.AddSlip(createTestSlip("c1"))
		client := NewClientWithDependencies(store, NewMockGitHubAPI(), Config{PipelineConfig: exampleConfig(t)})
		writes := environmentWrites(client, "c1", "dev_tests", "", StepEnvironment{Name: env})
		for verb, write := range writes {
			require.NoError(t, write(context.Background()), "%s env=%q", verb, env)
		}
		assert.Len(t, store.UpdateStepCalls, len(writes))
	}
}

// Other steps name no environment, but a name that one sends is held to the same rule.
func TestClient_OtherSteps_NeedNoEnvironment(t *testing.T) {
	store := NewMockStore()
	store.AddSlip(createTestSlip("c1"))
	client := NewClientWithDependencies(store, NewMockGitHubAPI(), Config{PipelineConfig: exampleConfig(t)})

	require.NoError(t, client.StartStep(context.Background(), "c1", "secret_scan", "", "run-1", StepEnvironment{}))
	require.ErrorIs(t,
		client.StartStep(context.Background(), "c1", "secret_scan", "", "run-1", StepEnvironment{Name: "Not Valid"}),
		ErrInvalidEnvironment)
	assert.Len(t, store.UpdateStepCalls, 1)
}

// The library's own resets name no environment. Refusing them would keep the slip failed for good.
func TestClient_EnvironmentStep_CascadeResetNeedsNoEnvironment(t *testing.T) {
	store := NewMockStore()
	slip := createTestSlip("c1")
	slip.Status = SlipStatusFailed
	slip.Steps = map[string]Step{
		"preprod_deploy": {Status: StepStatusFailed},
		"preprod_tests":  {Status: StepStatusAborted},
	}
	store.AddSlip(slip)
	client := NewClientWithDependencies(store, NewMockGitHubAPI(), Config{PipelineConfig: exampleConfig(t)})

	require.NoError(
		t,
		client.CompleteStep(context.Background(), "c1", "preprod_deploy", "", StepEnvironment{Name: "uat"}),
	)

	got, err := store.Load(context.Background(), "c1")
	require.NoError(t, err)
	assert.Equal(t, StepStatusPending, got.Steps["preprod_tests"].Status)
	assert.Equal(t, SlipStatusInProgress, got.Status)
}

// The store reads the gate only for a write that the freeze could redirect, and redirects it in the
// component-state row and the history entry. The integration test covers every verb on real Postgres.
func TestPostgresStore_UpdateStepWithHistory_Freeze(t *testing.T) {
	boom := errors.New("boom")
	tests := map[string]struct {
		step, component, env string
		gate                 string // status the gate read returns; empty means no gate read
		gateErr              error
		holds                bool  // the environment's own run still has the step
		holdsErr             error // the read behind holds fails
		wantComponent        string
		wantColumn           bool
	}{
		"gate completed": {step: "preprod_tests", env: "qa", gate: "completed", wantComponent: "qa"},
		"its run started before": {
			step:       "preprod_tests",
			env:        "uat",
			gate:       "completed",
			holds:      true,
			wantColumn: true,
		},
		"open run read fails":         {step: "preprod_tests", env: "uat", gate: "completed", holdsErr: boom},
		"gate running":                {step: "preprod_tests", env: "uat", gate: "running", wantColumn: true},
		"gate skipped":                {step: "preprod_tests", env: "uat", gate: "skipped", wantColumn: true},
		"no gate requires the step":   {step: "prod_tests", env: "prod", wantColumn: true},
		"not an environment step":     {step: "unit_tests", env: "dev", wantColumn: true},
		"the library's own write":     {step: "preprod_tests", wantColumn: true},
		"the write names a component": {step: "preprod_tests", component: "api", env: "qa", wantComponent: "api"},
		"gate read fails":             {step: "preprod_tests", env: "qa", gateErr: boom},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			mock, err := pgxmock.NewPool()
			require.NoError(t, err)
			t.Cleanup(mock.Close)
			store, err := newPostgresStoreWithPool(mock, exampleConfig(t), nil)
			require.NoError(t, err)

			mock.ExpectBegin()
			expectLock(mock, "c1")
			if tt.gate != "" {
				mock.ExpectQuery("SELECT prod_gate_status FROM routing_slips").WithArgs("c1").
					WillReturnRows(pgxmock.NewRows([]string{"prod_gate_status"}).AddRow(tt.gate))
			}
			if tt.gate == "completed" {
				read := mock.ExpectQuery("jsonb_array_elements").WithArgs("c1", tt.step, tt.env)
				if tt.holdsErr != nil {
					read.WillReturnError(tt.holdsErr)
				} else {
					read.WillReturnRows(pgxmock.NewRows([]string{"holds"}).AddRow(tt.holds))
				}
			}
			if tt.gateErr != nil {
				mock.ExpectQuery("SELECT prod_gate_status FROM routing_slips").
					WithArgs("c1").
					WillReturnError(tt.gateErr)
			}
			wantErr := errors.Join(tt.gateErr, tt.holdsErr)
			if wantErr != nil {
				mock.ExpectRollback()
			} else {
				mock.ExpectExec("INSERT INTO slip_component_states").
					WithArgs("c1", tt.step, tt.wantComponent, "failed", "", "", pgxmock.AnyArg(), pgxmock.AnyArg(), "").
					WillReturnResult(pgxmock.NewResult("INSERT", 1))
				if tt.wantColumn {
					mock.ExpectExec("UPDATE routing_slips SET "+tt.step+"_status").WithArgs("failed", "c1").
						WillReturnResult(pgxmock.NewResult("UPDATE", 1))
				}
				mock.ExpectExec("UPDATE routing_slips SET state_history").WithArgs(pgxmock.AnyArg(), "c1").
					WillReturnResult(pgxmock.NewResult("UPDATE", 1))
				mock.ExpectCommit()
			}

			err = store.UpdateStepWithHistory(
				context.Background(),
				"c1",
				tt.step,
				tt.component,
				StepStatusFailed,
				StateHistoryEntry{
					Step:        tt.step,
					Component:   tt.component,
					Status:      StepStatusFailed,
					Environment: tt.env,
				},
			)

			if wantErr != nil {
				require.ErrorIs(t, err, boom)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
