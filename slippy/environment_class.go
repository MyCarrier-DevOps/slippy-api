package slippy

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
)

// EnvironmentClass is the stage that an environment serves.
type EnvironmentClass string

// The classes that the environments table accepts (migration v9).
const (
	EnvironmentClassDev     EnvironmentClass = "dev"
	EnvironmentClassPreprod EnvironmentClass = "preprod"
	EnvironmentClassProd    EnvironmentClass = "prod"
)

// EnvironmentSource says where an environment's class comes from.
type EnvironmentSource string

const (
	// EnvironmentDeclared is a row of the environments table.
	EnvironmentDeclared EnvironmentSource = "declared"
	// EnvironmentInferred is a guess from the name of an environment that has no row.
	EnvironmentInferred EnvironmentSource = "inferred"
	// EnvironmentDefault is dev, for an environment with no row and a name that says nothing.
	EnvironmentDefault EnvironmentSource = "default"
)

// Environment is a deploy target and the stage it serves. The environments table is the one place
// that says so: a caller asks for the class and does not read it from the name (DEVOPS-799).
type Environment struct {
	Name   string            `json:"name"   doc:"Environment name"`
	Class  EnvironmentClass  `json:"class"  doc:"Stage that the environment serves"                                                                                                                                          enum:"dev,preprod,prod"`
	Source EnvironmentSource `json:"source" doc:"declared: the environment has a row in the environments table. inferred: it has none, and the class is a guess from its name. default: the name says nothing, so it is dev" enum:"declared,inferred,default"`
}

// ResolveEnvironment returns the class of an environment. One that the environments table does not
// have gets a guess from its name, or dev. A name that is not a lowercase DNS label is
// ErrInvalidEnvironment.
func (s *PostgresStore) ResolveEnvironment(ctx context.Context, name string) (Environment, error) {
	if !environmentNamePattern.MatchString(name) {
		return Environment{}, fmt.Errorf("%w: %q is not a lowercase DNS label", ErrInvalidEnvironment, name)
	}
	env := Environment{Name: name, Source: EnvironmentDeclared}
	err := s.pool.QueryRow(ctx, "SELECT class FROM environments WHERE name = $1", name).Scan(&env.Class)
	if errors.Is(err, pgx.ErrNoRows) {
		env.Class, env.Source = guessEnvironmentClass(name)
		return env, nil
	}
	if err != nil {
		return Environment{}, fmt.Errorf("read environment %s: %w", name, err)
	}
	return env, nil
}

// These match a whole hyphen-separated part of a name, with or without a number after it: uat2 in
// saia-uat2, but not the uat inside evaluation.
var (
	devNamePart     = regexp.MustCompile(`(^|-)(dev|feature)\d*(-|$)`)
	preprodNamePart = regexp.MustCompile(`(^|-)(preprod|qa|uat)\d*(-|$)`)
)

// guessEnvironmentClass gives an undeclared environment a class from its name. Only the exact name
// prod is prod, so that a guess never makes a run write a prod step. dev comes before preprod, so
// that a feature environment never writes a preprod step because of another part of its name.
func guessEnvironmentClass(name string) (EnvironmentClass, EnvironmentSource) {
	switch {
	case name == "prod":
		return EnvironmentClassProd, EnvironmentInferred
	case devNamePart.MatchString(name):
		return EnvironmentClassDev, EnvironmentInferred
	case preprodNamePart.MatchString(name):
		return EnvironmentClassPreprod, EnvironmentInferred
	default:
		return EnvironmentClassDev, EnvironmentDefault
	}
}
