package slippy

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MyCarrier-DevOps/slippy-api/slippy/postgresmigrator"
)

// serveUnmigratedDatabase answers every query on conn with a single false, which is how a
// database without slippy_schema_version answers the version check.
func serveUnmigratedDatabase(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	backend := pgproto3.NewBackend(conn, conn)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	for {
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := backend.Flush(); err != nil {
			return
		}
		msg, err := backend.Receive()
		if err != nil {
			return
		}
		if _, ok := msg.(*pgproto3.Query); !ok {
			return
		}
		backend.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
			{Name: []byte("exists"), DataTypeOID: pgtype.BoolOID, DataTypeSize: 1, TypeModifier: -1},
		}})
		backend.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("f")}})
		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
	}
}

func unmigratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://u:p@127.0.0.1:5432/db?sslmode=disable")
	require.NoError(t, err)
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go serveUnmigratedDatabase(server)
		return client, nil
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func TestRunPostgresMigrations_RequiresPipelineConfig(t *testing.T) {
	_, err := RunPostgresMigrations(context.Background(), unmigratedPool(t), PostgresMigrateOptions{})
	require.ErrorContains(t, err, "PipelineConfig is required for migrations")
}

func TestRunPostgresMigrations_DryRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := pgTestPipelineConfig(t)
	latest := GetPostgresDynamicMigrationVersion(cfg)

	tests := []struct {
		name       string
		target     int
		wantTarget int
	}{
		{name: "target 0 means latest", target: 0, wantTarget: latest},
		{name: "an explicit target is kept", target: 1, wantTarget: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := &capturingLogger{}

			result, err := RunPostgresMigrations(ctx, unmigratedPool(t), PostgresMigrateOptions{
				PipelineConfig: cfg, TargetVersion: tt.target, DryRun: true, Logger: log,
			})

			require.NoError(t, err)
			assert.Equal(t, &MigrateResult{Direction: "up"}, result, "a dry run applies nothing")
			require.NotEmpty(t, log.calls, "the caller's logger is used")
			last := log.calls[len(log.calls)-1]
			assert.Equal(t, "[DRY RUN] Would migrate", last.message)
			assert.Equal(t, tt.wantTarget, last.fields["to_version"])
		})
	}

	t.Run("a nil logger is allowed", func(t *testing.T) {
		_, err := RunPostgresMigrations(ctx, unmigratedPool(t), PostgresMigrateOptions{
			PipelineConfig: cfg, DryRun: true,
		})
		require.NoError(t, err)
	})
}

func TestValidatePostgresSchema(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.ErrorContains(t, ValidatePostgresSchema(ctx, unmigratedPool(t), nil),
		"PipelineConfig is required for schema validation")

	err := ValidatePostgresSchema(ctx, unmigratedPool(t), pgTestPipelineConfig(t))
	var missing *postgresmigrator.SchemaValidationError
	require.ErrorAs(t, err, &missing, "with a config, the database itself is checked")
}

func TestNewPostgresDynamicMigrationManager_Logger(t *testing.T) {
	assert.NotNil(t, NewPostgresDynamicMigrationManager(pgTestPipelineConfig(t), nil).logger)

	log := &capturingLogger{}
	assert.Same(t, log, NewPostgresDynamicMigrationManager(pgTestPipelineConfig(t), log).logger)
}
