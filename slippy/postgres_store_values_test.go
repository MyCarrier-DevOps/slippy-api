package slippy

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/pashagolub/pgxmock/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPostgresStore_slipValues(t *testing.T) {
	store, _ := newMockStore(t)
	valuesByColumn := func(t *testing.T, slip *Slip) map[string]any {
		t.Helper()
		vals, err := store.slipValues(slip, true)
		require.NoError(t, err)
		cols := store.slipColumns()
		require.Len(t, vals, len(cols))
		byColumn := make(map[string]any, len(cols))
		for i, col := range cols {
			byColumn[col] = vals[i]
		}
		return byColumn
	}

	t.Run("an empty slip gets defaults", func(t *testing.T) {
		got := valuesByColumn(t, &Slip{CorrelationID: "c1"})
		assert.Equal(t, "pending", got["status"])
		assert.Equal(t, "pending", got["unit_tests_status"])
		assert.JSONEq(t, `{"entries":[]}`, got["state_history"].(string), "a JSON array, never null")
		assert.JSONEq(t, `{"items":[]}`, got["builds"].(string), "a JSON array, never null")
	})

	t.Run("the slip's own values are kept", func(t *testing.T) {
		got := valuesByColumn(t, &Slip{
			CorrelationID: "c1",
			Status:        SlipStatusFailed,
			Steps:         map[string]Step{"unit_tests": {Status: StepStatusCompleted}, "dev_deploy": {}},
			StateHistory:  []StateHistoryEntry{{Step: "unit_tests", Status: StepStatusCompleted}},
			Aggregates:    map[string][]ComponentStepData{"builds": {{Component: "api"}}},
		})
		assert.Equal(t, "failed", got["status"])
		assert.Equal(t, "completed", got["unit_tests_status"])
		assert.Equal(t, "pending", got["dev_deploy_status"], "a step without a status is pending")
		assert.Contains(t, got["state_history"], `"unit_tests"`)
		assert.Contains(t, got["builds"], `"api"`)
	})
}

func TestMergeStepDetailsJSON_StartedAt(t *testing.T) {
	slip := &Slip{Steps: map[string]Step{"builds": {}, "unit_tests": {}}}

	mergeStepDetailsJSON(slip, []byte(
		`{"builds":{"started_at":"2026-01-02T03:04:05Z"},"unit_tests":{"started_at":"not a time"}}`))

	require.NotNil(t, slip.Steps["builds"].StartedAt)
	assert.Equal(t, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), slip.Steps["builds"].StartedAt.UTC())
	assert.Nil(t, slip.Steps["unit_tests"].StartedAt, "an unreadable time is ignored")
}

func TestPostgresStore_probeRoutingSlipColumns(t *testing.T) {
	const probe = "SELECT attname FROM pg_attribute"
	boom := errors.New("boom")
	allColumns := func(store *PostgresStore) *pgxmock.Rows {
		rows := pgxmock.NewRows([]string{"attname"})
		for _, col := range store.slipSelectColumns() {
			rows.AddRow(col)
		}
		return rows
	}

	t.Run("every column present", func(t *testing.T) {
		store, mock := newMockStore(t)
		mock.ExpectQuery(probe).WillReturnRows(allColumns(store))
		require.NoError(t, store.probeRoutingSlipColumns(context.Background()))
	})

	t.Run("a missing column is named", func(t *testing.T) {
		store, mock := newMockStore(t)
		mock.ExpectQuery(probe).WillReturnRows(pgxmock.NewRows([]string{"attname"}).AddRow("correlation_id"))
		err := store.probeRoutingSlipColumns(context.Background())
		require.ErrorIs(t, err, ErrSchemaBehind)
		assert.ErrorContains(t, err, "claimed_from")
	})

	t.Run("an unreadable row is an error", func(t *testing.T) {
		store, mock := newMockStore(t)
		mock.ExpectQuery(probe).WillReturnRows(allColumns(store).AddRow(42))
		err := store.probeRoutingSlipColumns(context.Background())
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrSchemaBehind)
	})

	t.Run("a failed iteration is an error", func(t *testing.T) {
		store, mock := newMockStore(t)
		mock.ExpectQuery(probe).WillReturnRows(allColumns(store).CloseError(boom))
		require.ErrorIs(t, store.probeRoutingSlipColumns(context.Background()), boom)
	})
}

// Only a running write stores the claimant.
func TestPostgresStore_UpdateStepWithHistory_Claimant(t *testing.T) {
	for status, want := range map[StepStatus]string{StepStatusRunning: "run-1", StepStatusCompleted: ""} {
		t.Run(string(status), func(t *testing.T) {
			store, mock := newMockStore(t)
			mock.ExpectBegin()
			expectLock(mock, "c1")
			mock.ExpectExec("INSERT INTO slip_component_states").
				WithArgs("c1", "unit_tests", "", string(status), "", "", pgxmock.AnyArg(), pgxmock.AnyArg(), want).
				WillReturnResult(pgxmock.NewResult("INSERT", 1))
			mock.ExpectExec("UPDATE routing_slips SET unit_tests_status").
				WithArgs(string(status), "c1").
				WillReturnResult(pgxmock.NewResult("UPDATE", 1))
			mock.ExpectExec("UPDATE routing_slips SET").
				WithArgs(pgxmock.AnyArg(), "c1").
				WillReturnResult(pgxmock.NewResult("UPDATE", 1))
			mock.ExpectCommit()

			require.NoError(t, store.UpdateStepWithHistory(context.Background(), "c1", "unit_tests", "", status,
				StateHistoryEntry{Step: "unit_tests", Status: status, ClaimedBy: "run-1"}))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// itemsMatcher decodes the aggregate jsonb argument so a test can assert on the items.
type itemsMatcher struct{ items *[]ComponentStepData }

func (m itemsMatcher) Match(v any) bool {
	s, ok := v.(string)
	if !ok {
		return false
	}
	var wrapper struct {
		Items []ComponentStepData `json:"items"`
	}
	if err := json.NewDecoder(strings.NewReader(s)).Decode(&wrapper); err != nil {
		return false
	}
	*m.items = wrapper.Items
	return true
}

func TestPostgresStore_recomputeAggregate_MergesIntoExistingItems(t *testing.T) {
	store, mock := newMockStore(t)
	started := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	completed := started.Add(time.Minute)
	existing, err := json.Marshal(map[string][]ComponentStepData{"items": {
		{Component: "api", Status: StepStatusRunning, StartedAt: &started},
		{Component: "worker", Status: StepStatusPending},
	}})
	require.NoError(t, err)

	var written []ComponentStepData
	mock.ExpectBegin()
	expectLock(mock, "c1")
	mock.ExpectExec("INSERT INTO slip_component_states").WithArgs(anyArgs(9)...).
		WillReturnResult(pgxmock.NewResult("INSERT", 1))
	mock.ExpectQuery("SELECT builds FROM routing_slips").WithArgs("c1").
		WillReturnRows(pgxmock.NewRows([]string{"builds"}).AddRow(existing))
	mock.ExpectQuery("FROM slip_component_states").WithArgs("c1", []string{"builds", "component_builds"}).
		WillReturnRows(pgxmock.NewRows([]string{"component", "status", "message", "image_tag", "updated_at"}).
			AddRow("api", "completed", "", "", completed))
	mock.ExpectExec("UPDATE routing_slips SET builds_status").WithArgs("completed", itemsMatcher{&written}, "c1").
		WillReturnResult(pgxmock.NewResult("UPDATE", 1))
	mock.ExpectCommit()

	require.NoError(t, store.UpdateComponentStatus(
		context.Background(), "c1", "api", "component_builds", StepStatusCompleted))
	require.NoError(t, mock.ExpectationsWereMet())

	require.Len(t, written, 2, "a component that has not reported stays in the list")
	require.NotNil(t, written[0].StartedAt, "the recorded start survives the completion")
	assert.Equal(t, started, written[0].StartedAt.UTC())
	require.NotNil(t, written[0].CompletedAt)
	assert.Equal(t, completed, written[0].CompletedAt.UTC())
}

func TestUpdateExistingComponent_CompletedAt(t *testing.T) {
	early := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	late := early.Add(time.Hour)
	tests := []struct {
		name            string
		dest, src, want *time.Time
	}{
		{name: "the first completion is recorded", src: &early, want: &early},
		{name: "a later completion wins", dest: &early, src: &late, want: &late},
		{name: "an earlier completion is ignored", dest: &late, src: &early, want: &late},
		{name: "no completion keeps the old one", dest: &early, want: &early},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dest := ComponentStepData{CompletedAt: tt.dest}
			updateExistingComponent(&dest, ComponentStepData{CompletedAt: tt.src})
			assert.Equal(t, tt.want, dest.CompletedAt)
		})
	}
}

func TestPostgresStore_aggregateStepAliases(t *testing.T) {
	store, _ := newMockStore(t)
	assert.Equal(t, []string{"builds", "component_builds"}, store.aggregateStepAliases("builds"))
	assert.Equal(t, []string{"unit_tests"}, store.aggregateStepAliases("unit_tests"), "no component step, no alias")
}

// A failed rollback must not hide the error that caused it.
func TestPostgresStore_inTx_KeepsTheFirstError(t *testing.T) {
	store, mock := newMockStore(t)
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT correlation_id FROM routing_slips").WithArgs("c1").
		WillReturnRows(pgxmock.NewRows([]string{"correlation_id"}))
	mock.ExpectRollback().WillReturnError(errors.New("rollback broke"))

	err := store.UpdateStep(context.Background(), "c1", "unit_tests", "", StepStatusRunning)
	require.ErrorIs(t, err, ErrSlipNotFound)
	assert.NotContains(t, err.Error(), "rollback broke")
}
