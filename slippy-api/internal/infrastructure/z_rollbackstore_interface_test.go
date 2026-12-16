package infrastructure

import (
	"github.com/MyCarrier-DevOps/slippy-api/slippy"

	"github.com/MyCarrier-DevOps/slippy-api/internal/domain"
)

// Compile-time check: run() passes *slippy.PostgresStore straight to the rollback routes as a
// domain.RollbackStore, and to the environment route as a domain.EnvironmentResolver. If either
// side drifts, these lines fail to compile.
var (
	_ domain.RollbackStore       = (*slippy.PostgresStore)(nil)
	_ domain.EnvironmentResolver = (*slippy.PostgresStore)(nil)
)
