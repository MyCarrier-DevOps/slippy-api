//go:build integration

package slippy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The environments table against a real Postgres: what v9 declares, what it refuses, and that a
// process which needs the table does not start without it (DEVOPS-799).
func TestEnvironmentsMigration_V9_Integration(t *testing.T) {
	ctx := context.Background()
	cfg := pgTestPipelineConfig(t)
	pool := newPGMigrationTestPool(t)
	store, err := NewPostgresStore(pool, cfg, nil)
	require.NoError(t, err)

	_, err = RunPostgresMigrations(ctx, pool, PostgresMigrateOptions{PipelineConfig: cfg, TargetVersion: 8})
	require.NoError(t, err)
	err = store.ProbeSchema(ctx)
	require.ErrorIs(t, err, ErrSchemaBehind)
	require.ErrorContains(t, err, TableEnvironments)

	res, err := RunPostgresMigrations(ctx, pool, PostgresMigrateOptions{PipelineConfig: cfg})
	require.NoError(t, err)
	assert.Equal(t, 9, res.EndVersion)
	require.NoError(t, store.ProbeSchema(ctx))

	declared := map[string]EnvironmentClass{
		"dev": "dev", "preprod": "preprod", "uat": "preprod", "qa": "preprod", "prod": "prod",
		"prodactive": "prod",
	}
	for name, class := range declared {
		env, err := store.ResolveEnvironment(ctx, name)
		require.NoError(t, err)
		assert.Equal(t, Environment{Name: name, Class: class, Source: EnvironmentDeclared}, env)
	}

	_, err = pool.Exec(ctx, "INSERT INTO environments (name, class) VALUES ('saia-qa', 'dev')")
	require.NoError(t, err)
	env, err := store.ResolveEnvironment(ctx, "saia-qa")
	require.NoError(t, err)
	assert.Equal(t, Environment{Name: "saia-qa", Class: EnvironmentClassDev, Source: EnvironmentDeclared}, env)

	for name, values := range map[string]string{
		"another class": "('lab', 'staging')", "upper case": "('Lab', 'dev')",
		"trailing hyphen": "('lab-', 'dev')", "a second row": "('uat', 'dev')",
	} {
		_, err := pool.Exec(ctx, "INSERT INTO environments (name, class) VALUES "+values)
		assert.Error(t, err, name)
	}

	_, err = RunPostgresMigrations(ctx, pool, PostgresMigrateOptions{PipelineConfig: cfg, TargetVersion: 8})
	require.NoError(t, err)
	require.ErrorIs(t, store.ProbeSchema(ctx), ErrSchemaBehind, "the down removes the table")
	_, err = RunPostgresMigrations(ctx, pool, PostgresMigrateOptions{PipelineConfig: cfg})
	require.NoError(t, err)
}

// A table named environments that v9 did not create could hold any class, and the down would drop it.
func TestEnvironmentsMigration_V9_RefusesAForeignTable_Integration(t *testing.T) {
	ctx := context.Background()
	const table = "CREATE TABLE environments (name text PRIMARY KEY, class text NOT NULL);"
	const addCheck = "ALTER TABLE environments ADD CONSTRAINT ck_environments_class CHECK "
	for name, ddl := range map[string]string{
		"no class constraint":      table,
		"another class constraint": table + addCheck + "(class <> '')",
		"not validated":            table + addCheck + "(class IN ('dev', 'preprod', 'prod')) NOT VALID",
	} {
		t.Run(name, func(t *testing.T) {
			cfg := pgTestPipelineConfig(t)
			pool := newPGMigrationTestPool(t)
			_, err := RunPostgresMigrations(ctx, pool, PostgresMigrateOptions{PipelineConfig: cfg, TargetVersion: 8})
			require.NoError(t, err)
			_, err = pool.Exec(ctx, ddl)
			require.NoError(t, err)

			_, err = RunPostgresMigrations(ctx, pool, PostgresMigrateOptions{PipelineConfig: cfg})
			require.ErrorContains(t, err, "ck_environments_class")
			var rows int
			require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM environments").Scan(&rows))
			assert.Zero(t, rows, "the refusal rolls the seed back")
		})
	}
}
