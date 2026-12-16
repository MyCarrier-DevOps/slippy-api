package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2/humatest"
	"github.com/stretchr/testify/assert"

	"github.com/MyCarrier-DevOps/slippy-api/slippy"

	"github.com/MyCarrier-DevOps/slippy-api/internal/domain"
)

type mockEnvironments struct {
	env   domain.Environment
	err   error
	asked string
}

func (m *mockEnvironments) ResolveEnvironment(_ context.Context, name string) (domain.Environment, error) {
	m.asked = name
	return m.env, m.err
}

func TestGetEnvironment(t *testing.T) {
	uat := domain.Environment{Name: "uat", Class: "preprod", Source: "declared"}
	tests := map[string]struct {
		path      string
		store     mockEnvironments
		want      int
		wantAsked string
		wantBody  string
	}{
		"resolved": {
			"/environments/uat",
			mockEnvironments{env: uat},
			http.StatusOK,
			"uat",
			`"class":"preprod"`,
		},
		"says its source": {
			"/environments/uat",
			mockEnvironments{env: uat},
			http.StatusOK,
			"uat",
			`"source":"declared"`,
		},
		"not a lowercase name": {"/environments/Feature14", mockEnvironments{}, http.StatusUnprocessableEntity, "", ""},
		"refused by the library": {
			"/environments/uat", mockEnvironments{err: fmt.Errorf("x: %w", slippy.ErrInvalidEnvironment)},
			http.StatusUnprocessableEntity, "uat", "",
		},
		"store failure keeps its detail out": {
			"/environments/uat", mockEnvironments{err: errors.New("dsn secret")},
			http.StatusInternalServerError, "uat", "internal error",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, api := humatest.New(t)
			RegisterEnvironmentRoutes(api, NewEnvironmentHandler(&tt.store))

			resp := api.Get(tt.path)

			assert.Equal(t, tt.want, resp.Code)
			assert.Equal(t, tt.wantAsked, tt.store.asked)
			assert.Contains(t, resp.Body.String(), tt.wantBody)
			assert.NotContains(t, resp.Body.String(), "secret")
		})
	}
}
