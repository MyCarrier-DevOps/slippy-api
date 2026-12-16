package slippy

import (
	"context"
	"errors"
	"testing"

	"github.com/pashagolub/pgxmock/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPostgresStore_ResolveEnvironment(t *testing.T) {
	tests := map[string]struct {
		name     string
		declared string // class of the table row; empty means no row
		want     Environment
	}{
		"declared":                        {"uat", "preprod", Environment{"uat", "preprod", "declared"}},
		"a declaration beats the name":    {"saia-qa", "dev", Environment{"saia-qa", "dev", "declared"}},
		"another environment can be prod": {"prod-eu", "prod", Environment{"prod-eu", "prod", "declared"}},

		"prod, only by its exact name": {"prod", "", Environment{"prod", "prod", "inferred"}},
		"preprod in the name":          {"preprod-saia", "", Environment{"preprod-saia", "preprod", "inferred"}},
		"qa in the name":               {"qa-2", "", Environment{"qa-2", "preprod", "inferred"}},
		"uat in the name":              {"saia-uat", "", Environment{"saia-uat", "preprod", "inferred"}},
		"feature in the name":          {"saia-feature1235", "", Environment{"saia-feature1235", "dev", "inferred"}},
		"dev in the name":              {"lab-dev", "", Environment{"lab-dev", "dev", "inferred"}},
		"a number after the part":      {"uat2-saia", "", Environment{"uat2-saia", "preprod", "inferred"}},

		"feature wins over qa":            {"feature-qa-fix", "", Environment{"feature-qa-fix", "dev", "inferred"}},
		"dev wins over uat":               {"dev-uat2", "", Environment{"dev-uat2", "dev", "inferred"}},
		"qa inside a word says nothing":   {"aqatest", "", Environment{"aqatest", "dev", "default"}},
		"uat inside a word says nothing":  {"evaluation", "", Environment{"evaluation", "dev", "default"}},
		"preprod is a whole part as well": {"preprodlike", "", Environment{"preprodlike", "dev", "default"}},

		"a guess never gives prod": {"prod-eu", "", Environment{"prod-eu", "dev", "default"}},
		"an unknown name is dev":   {"sandbox", "", Environment{"sandbox", "dev", "default"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			store, mock := newMockStore(t)
			rows := pgxmock.NewRows([]string{"class"})
			if tt.declared != "" {
				rows.AddRow(tt.declared)
			}
			mock.ExpectQuery("SELECT class FROM environments WHERE name = \\$1").WithArgs(tt.name).WillReturnRows(rows)

			got, err := store.ResolveEnvironment(context.Background(), tt.name)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPostgresStore_ResolveEnvironment_Errors(t *testing.T) {
	store, mock := newMockStore(t)
	for _, name := range []string{"", "Feature14", "qa uat", "-qa"} {
		_, err := store.ResolveEnvironment(context.Background(), name)
		require.ErrorIs(t, err, ErrInvalidEnvironment, "%q is no environment name, so nothing is read", name)
	}

	boom := errors.New("boom")
	mock.ExpectQuery("FROM environments").WithArgs("uat").WillReturnError(boom)
	_, err := store.ResolveEnvironment(context.Background(), "uat")
	require.ErrorIs(t, err, boom, "a failed read is an error, never a guess")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestEnvironmentsMigration_V9(t *testing.T) {
	mgr := NewPostgresDynamicMigrationManager(pgTestPipelineConfig(t), nil)
	migs := mgr.GenerateMigrations()
	require.Len(t, migs, 9)
	assert.Equal(t, 9, migs[8].Version)
	assert.Equal(t, "create_environments", migs[8].Name)
	assert.Equal(t, 9, mgr.LatestVersion())
}

// A secondary environment is released with another one (qa with prod). Its write goes to a
// component named after it, so it never sets the step (DEVOPS-799).
func TestClient_SecondaryEnvironment(t *testing.T) {
	uat := StepEnvironment{Name: "uat"}
	qa := StepEnvironment{Name: "qa", Secondary: true}
	ctx := context.Background()

	newClient := func(t *testing.T) (*Client, *MockStore) {
		t.Helper()
		cfg := exampleConfig(t)
		store := NewMockStore()
		store.AddSlip(&Slip{CorrelationID: "s1", Status: SlipStatusInProgress, Steps: map[string]Step{
			"preprod_tests": {Status: StepStatusCompleted}, "unit_tests": {Status: StepStatusPending},
		}})
		return NewClientWithDependencies(store, NewMockGitHubAPI(), Config{PipelineConfig: cfg}), store
	}
	last := func(store *MockStore) StateHistoryEntry {
		history := store.Slips["s1"].StateHistory
		require.NotEmpty(t, history)
		return history[len(history)-1]
	}

	for verb := range environmentWrites(nil, "", "", "", qa) {
		t.Run(verb+" is recorded as its component", func(t *testing.T) {
			client, store := newClient(t)
			require.NoError(t, environmentWrites(client, "s1", "preprod_tests", "", qa)[verb](ctx))
			assert.Equal(t, "qa", last(store).Component)
			assert.Equal(t, "qa", last(store).Environment)
		})
	}

	t.Run("a primary write sets the step", func(t *testing.T) {
		client, store := newClient(t)
		require.NoError(t, client.CompleteStep(ctx, "s1", "preprod_tests", "", uat))
		assert.Empty(t, last(store).Component)
	})
	t.Run("a component that the caller names is kept", func(t *testing.T) {
		client, store := newClient(t)
		require.NoError(t, client.CompleteStep(ctx, "s1", "preprod_tests", "api", qa))
		assert.Equal(t, "api", last(store).Component)
	})
	t.Run("the role means nothing on another step", func(t *testing.T) {
		client, store := newClient(t)
		require.NoError(t, client.CompleteStep(ctx, "s1", "unit_tests", "", qa))
		assert.Empty(t, last(store).Component)
	})
	// prod_canary is no environment step, so the role does not open its guard.
	for step, refused := range map[string]bool{"prod_tests": false, "prod_deploy": false, "prod_canary": true} {
		t.Run("a skip over a failed "+step, func(t *testing.T) {
			client, store := newClient(t)
			store.Slips["s1"].Steps[step] = Step{Status: StepStatusFailed}
			err := client.SkipStep(ctx, "s1", step, "", "not needed", qa)
			if refused {
				require.ErrorIs(t, err, ErrSkipOverFailedCanary)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "qa", last(store).Component)
		})
	}
	t.Run("a secondary write must name its environment", func(t *testing.T) {
		client, store := newClient(t)
		err := client.CompleteStep(ctx, "s1", "unit_tests", "", StepEnvironment{Secondary: true})
		require.ErrorIs(t, err, ErrInvalidEnvironment)
		assert.Empty(t, store.Slips["s1"].StateHistory)
	})
}
