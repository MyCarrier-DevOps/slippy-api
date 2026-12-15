package postgresmigrator

import (
	"context"
	"errors"
	"testing"

	"github.com/pashagolub/pgxmock/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func versionedMigrator(t *testing.T, versions ...int) (*Migrator, pgxmock.PgxPoolIface) {
	t.Helper()
	mock, err := pgxmock.NewPool()
	require.NoError(t, err)
	t.Cleanup(mock.Close)
	migrations := make([]Migration, 0, len(versions))
	for _, v := range versions {
		migrations = append(migrations, Migration{Version: v, Name: "m", UpSQL: "UP", DownSQL: "DOWN"})
	}
	m, err := NewMigrator(mock, nil, WithMigrations(migrations))
	require.NoError(t, err)
	return m, mock
}

func expectVersionRead(mock pgxmock.PgxPoolIface, version int) {
	yes := func() *pgxmock.Rows { return pgxmock.NewRows([]string{"exists"}).AddRow(true) }
	mock.ExpectQuery("SELECT to_regclass").WithArgs("schema_version").WillReturnRows(yes())
	mock.ExpectQuery("SELECT EXISTS").WithArgs("schema_version").WillReturnRows(yes())
	mock.ExpectQuery("SELECT version FROM schema_version").
		WillReturnRows(pgxmock.NewRows([]string{"version"}).AddRow(version))
}

// expectStep expects one migration transaction that runs sql and records version.
func expectStep(mock pgxmock.PgxPoolIface, sql string, version int32) {
	done := pgxmock.NewResult("OK", 1)
	mock.ExpectBegin()
	mock.ExpectExec("SET LOCAL statement_timeout").WillReturnResult(done)
	mock.ExpectExec("SET LOCAL lock_timeout").WillReturnResult(done)
	mock.ExpectExec(sql).WillReturnResult(done)
	mock.ExpectExec("INSERT INTO schema_version").WithArgs(version).WillReturnResult(done)
	mock.ExpectCommit()
}

// messageLogger keeps the info messages.
type messageLogger struct {
	NopLogger
	messages []string
}

func (l *messageLogger) Info(_ context.Context, message string, _ map[string]any) {
	l.messages = append(l.messages, message)
}

func TestCreateTables_AppliesOnlyNewerMigrations(t *testing.T) {
	const (
		upToDate  = "No migrations needed - database is up to date"
		completed = "Database migration completed"
	)
	tests := []struct {
		name              string
		current           int
		wantLog, wantNone string
	}{
		{name: "one newer migration", current: 1, wantLog: completed, wantNone: upToDate},
		{name: "already at the latest version", current: 2, wantLog: upToDate, wantNone: completed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, mock := versionedMigrator(t, 1, 2)
			log := &messageLogger{}
			m.logger = log
			done := pgxmock.NewResult("OK", 0)
			mock.ExpectBegin()
			mock.ExpectExec("CREATE TABLE IF NOT EXISTS schema_version").WillReturnResult(done)
			mock.ExpectExec("ALTER TABLE schema_version").WillReturnResult(done)
			mock.ExpectCommit()
			expectVersionRead(mock, tt.current)
			if tt.current < 2 {
				expectStep(mock, "UP", 2)
			}

			require.NoError(t, m.CreateTables(context.Background()))
			require.NoError(t, mock.ExpectationsWereMet())
			assert.Contains(t, log.messages, tt.wantLog)
			assert.NotContains(t, log.messages, tt.wantNone)
		})
	}
}

// A failed rollback must not hide the error that caused it.
func TestInTx_KeepsTheFirstError(t *testing.T) {
	m, mock := versionedMigrator(t)
	boom := errors.New("boom")
	mock.ExpectBegin()
	mock.ExpectExec("CREATE TABLE").WillReturnError(boom)
	mock.ExpectRollback().WillReturnError(errors.New("rollback broke"))

	require.ErrorIs(t, m.CreateTables(context.Background()), boom)
}

func TestMigrateToVersion_UpAppliesOnlyTheRangeAbove(t *testing.T) {
	m, mock := versionedMigrator(t, 1, 2, 3)
	expectVersionRead(mock, 1)
	expectStep(mock, "UP", 2)

	require.NoError(t, m.MigrateToVersion(context.Background(), 2))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMigrateToVersion_DownRecordsTheVersionBelow(t *testing.T) {
	tests := []struct {
		name            string
		versions        []int
		current, target int
		wantRecorded    int32
	}{
		{name: "the target exists", versions: []int{1, 2, 3}, current: 3, target: 2, wantRecorded: 2},
		{name: "the target is a gap", versions: []int{1, 3}, current: 3, target: 2, wantRecorded: 1},
		{name: "the first migration is reverted", versions: []int{1}, current: 1, target: 0, wantRecorded: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, mock := versionedMigrator(t, tt.versions...)
			expectVersionRead(mock, tt.current)
			expectStep(mock, "DOWN", tt.wantRecorded)

			require.NoError(t, m.MigrateToVersion(context.Background(), tt.target))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestDropTables_ReverseOrder(t *testing.T) {
	m, mock := versionedMigrator(t)
	m.SetExpectedTables([]string{"a", "b", "c"})
	for _, table := range []string{"c", "b", "a"} {
		mock.ExpectExec("DROP TABLE IF EXISTS " + table + " CASCADE").WillReturnResult(pgxmock.NewResult("DROP", 0))
	}

	require.NoError(t, m.DropTables(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())
}
