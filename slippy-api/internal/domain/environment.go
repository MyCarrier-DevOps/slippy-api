package domain

import (
	"context"

	"github.com/MyCarrier-DevOps/slippy-api/slippy"
)

// Environment is an alias for the upstream slippy.Environment: a deploy target and its class
// (DEVOPS-799).
type Environment = slippy.Environment

// EnvironmentResolver says which stage an environment serves. run() wires the Postgres slip store in
// directly, since *slippy.PostgresStore implements it.
type EnvironmentResolver interface {
	// ResolveEnvironment always has an answer for a valid name: the declared class, or a guess. A name
	// that is not a lowercase DNS label is slippy.ErrInvalidEnvironment.
	ResolveEnvironment(ctx context.Context, name string) (Environment, error)
}
