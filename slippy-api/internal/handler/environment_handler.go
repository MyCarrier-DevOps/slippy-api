package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/MyCarrier-DevOps/slippy-api/slippy"

	"github.com/MyCarrier-DevOps/slippy-api/internal/domain"
)

// EnvironmentHandler serves the class of an environment (DEVOPS-799), so that no caller derives it
// from the name.
type EnvironmentHandler struct {
	environments domain.EnvironmentResolver
}

// NewEnvironmentHandler creates a handler backed by the given resolver.
func NewEnvironmentHandler(environments domain.EnvironmentResolver) *EnvironmentHandler {
	return &EnvironmentHandler{environments: environments}
}

// GetEnvironmentInput names the environment.
type GetEnvironmentInput struct {
	Name string `path:"name" maxLength:"63" pattern:"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$" doc:"Environment name, such as uat or feature14"`
}

// GetEnvironmentOutput carries the environment and its class.
type GetEnvironmentOutput struct {
	Body domain.Environment
}

// RegisterEnvironmentRoutes registers the environment route. main.go registers it on the v1-only group.
func RegisterEnvironmentRoutes(api huma.API, h *EnvironmentHandler) {
	huma.Register(api, huma.Operation{
		OperationID: "get-environment",
		Method:      http.MethodGet,
		Path:        "/environments/{name}",
		Summary:     "Get the class of an environment",
		Description: "Every valid name has an answer. source says whether the class is declared, " +
			"guessed from the name, or the default.",
		Security: apiKeySecurity,
		Tags:     []string{"v1"},
	}, h.getEnvironment)
}

func (h *EnvironmentHandler) getEnvironment(
	ctx context.Context,
	input *GetEnvironmentInput,
) (*GetEnvironmentOutput, error) {
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.getEnvironment",
		trace.WithAttributes(attribute.String("environment.name", input.Name)),
	)
	defer span.End()

	env, err := h.environments.ResolveEnvironment(ctx, input.Name)
	if errors.Is(err, slippy.ErrInvalidEnvironment) {
		recordHandlerError(span, err)
		return nil, huma.NewError(http.StatusUnprocessableEntity, "invalid environment name", err)
	}
	if err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "environment: resolve failed", "environment", input.Name, "error", err)
		return nil, huma.NewError(http.StatusInternalServerError, "internal error")
	}
	span.SetAttributes(
		attribute.String("environment.class", string(env.Class)),
		attribute.String("environment.source", string(env.Source)),
	)
	span.SetStatus(codes.Ok, "")
	return &GetEnvironmentOutput{Body: env}, nil
}
