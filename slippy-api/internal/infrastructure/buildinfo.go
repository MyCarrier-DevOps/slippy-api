package infrastructure

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	ch "github.com/MyCarrier-DevOps/goLibMyCarrier/clickhouse"

	"github.com/MyCarrier-DevOps/slippy-api/internal/domain"
)

// buildinfoTracerName is the instrumentation scope for buildinfo/image-tag operations.
const buildinfoTracerName = "slippy-api/buildinfo"

// errNoBuildInfoRows is returned when ci.buildinfo has no rows for a correlation ID.
var errNoBuildInfoRows = errors.New("no ci.buildinfo rows found for correlation ID")

// BuildInfoReader resolves per-component image tags by querying ci.buildinfo and
// ci.repoproperties in ClickHouse, using the routing slip to derive context.
type BuildInfoReader struct {
	session ch.ClickhouseSessionInterface
	reader  domain.SlipReader
}

// NewBuildInfoReader creates an ImageTagReader backed by ClickHouse.
// The reader is used to load the routing slip for slip-tag computation.
func NewBuildInfoReader(session ch.ClickhouseSessionInterface, reader domain.SlipReader) *BuildInfoReader {
	return &BuildInfoReader{
		session: session,
		reader:  reader,
	}
}

// Compile-time interface compliance check.
var _ domain.ImageTagReader = (*BuildInfoReader)(nil)

// ResolveImageTags loads the slip, determines build_scope from ci.repoproperties,
// and returns per-component image tags from ci.buildinfo.
func (b *BuildInfoReader) ResolveImageTags(ctx context.Context, correlationID string) (*domain.ImageTagResult, error) {
	ctx, span := otel.Tracer(buildinfoTracerName).Start(ctx, "buildinfo.ResolveImageTags",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("db.system", "clickhouse"),
			attribute.String("db.operation", "ResolveImageTags"),
			attribute.String("slip.correlation_id", correlationID),
		),
	)
	defer span.End()

	// Step 1: Load the slip to get repository, commit SHA, and created_at.
	slip, err := b.reader.Load(ctx, correlationID)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, err
	}

	// Step 2: Compute the slip tag (YY.WW.SHA7).
	slipTag := computeSlipTag(slip)
	span.SetAttributes(
		attribute.String("slip.repository", slip.Repository),
		attribute.String("slip.branch", slip.Branch),
		attribute.String("image_tag.slip_tag", slipTag),
	)

	// Step 3: Parse owner/repo from the slip's repository field.
	org, repoName, err := parseOwnerRepo(slip.Repository)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, fmt.Errorf("invalid repository format %q: %w", slip.Repository, err)
	}

	// Step 4: Look up build_scope from ci.repoproperties. When it cannot be
	// resolved, answer "all" and say so (DEVOPS-184): "all" is the
	// MyCarrier-Engineering default, and failing would block their prod gate.
	buildScope, err := b.queryBuildScope(ctx, org, repoName)
	if err != nil {
		buildScope = domain.BuildScopeAll
		recordBuildScopeFallback(ctx, span, slip.Repository, correlationID, err)
	}
	span.SetAttributes(attribute.String("image_tag.build_scope", buildScope))

	// Step 5: Query ci.buildinfo by CorrelationId for component details.
	componentTags, err := b.queryBuildInfo(ctx, correlationID)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, err
	}

	// Step 6: Build the result based on build_scope.
	result := &domain.ImageTagResult{
		Tags:       make(map[string]string, len(componentTags)),
		BuildScope: buildScope,
		SlipTag:    slipTag,
	}

	switch buildScope {
	case domain.BuildScopeAll:
		// All components share the slip-computed tag.
		for component := range componentTags {
			result.Tags[component] = slipTag
		}
	default:
		// Each component carries its actual tag from ci.buildinfo.
		for component, tag := range componentTags {
			result.Tags[component] = tag
		}
	}

	span.SetAttributes(attribute.Int("image_tag.component_count", len(result.Tags)))
	span.SetStatus(codes.Ok, "")
	return result, nil
}

// recordBuildScopeFallback makes a build_scope fallback to "all" visible: a span
// attribute to filter on, a span event and a warning log with the reason.
func recordBuildScopeFallback(ctx context.Context, span trace.Span, repository, correlationID string, reason error) {
	span.SetAttributes(attribute.Bool("image_tag.build_scope_fallback", true))
	span.AddEvent("build_scope defaulted to 'all'", trace.WithAttributes(
		attribute.String("image_tag.build_scope_fallback_reason", reason.Error()),
	))
	slog.WarnContext(ctx, "image_tag: build_scope unresolved, defaulting to 'all'",
		"repository", repository,
		"correlation_id", correlationID,
		"reason", reason.Error())
}

// queryBuildScope queries ci.repoproperties for the build_scope of a repository
// and returns "all" or "modified", or an error saying why it cannot.
func (b *BuildInfoReader) queryBuildScope(
	ctx context.Context,
	org, repoName string,
) (scope string, err error) {
	// build_scope is Nullable(String) in ci.repoproperties, and clickhouse-go
	// cannot scan NULL into a string, so map NULL to '' in the query.
	query := `SELECT ifNull(build_scope, '') FROM ci.repoproperties
		WHERE repository ILIKE ?
		AND organization = ?
		LIMIT 1`

	rows, err := b.session.QueryWithArgs(ctx, query, repoName, org)
	if err != nil {
		return "", fmt.Errorf("failed to query ci.repoproperties: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("failed to close rows: %w", closeErr)
		}
	}()

	if rows.Next() {
		var buildScope string
		if scanErr := rows.Scan(&buildScope); scanErr != nil {
			return "", fmt.Errorf("failed to scan build_scope: %w", scanErr)
		}
		switch buildScope {
		case domain.BuildScopeAll, domain.BuildScopeModified:
			return buildScope, nil
		case "":
			return "", errors.New("build_scope is empty or NULL in ci.repoproperties")
		default:
			return "", fmt.Errorf("unknown build_scope %q in ci.repoproperties", buildScope)
		}
	}

	if rowsErr := rows.Err(); rowsErr != nil {
		return "", fmt.Errorf("error iterating ci.repoproperties rows: %w", rowsErr)
	}

	return "", fmt.Errorf("no ci.repoproperties row for %s/%s", org, repoName)
}

// queryBuildInfo queries ci.buildinfo by CorrelationId and returns
// a map of component → ImageTag for all rows with BuildStatus = 'OK'.
func (b *BuildInfoReader) queryBuildInfo(
	ctx context.Context,
	correlationID string,
) (tags map[string]string, err error) {
	// Use ROW_NUMBER to get the latest tag per component (same pattern as
	// offload-generator's ClickHouseImageTagResolver).
	query := `SELECT Component, ImageTag FROM (
		SELECT Component, ImageTag, BuildStatus,
		       ROW_NUMBER() OVER (PARTITION BY Component ORDER BY Timestamp DESC) AS rn
		FROM ci.buildinfo
		WHERE CorrelationId = ?
	) WHERE rn = 1 AND BuildStatus = 'OK'`

	rows, err := b.session.QueryWithArgs(ctx, query, correlationID)
	if err != nil {
		return nil, fmt.Errorf("failed to query ci.buildinfo: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("failed to close rows: %w", closeErr)
		}
	}()

	result := make(map[string]string)
	for rows.Next() {
		var component, imageTag string
		if scanErr := rows.Scan(&component, &imageTag); scanErr != nil {
			return nil, fmt.Errorf("failed to scan ci.buildinfo row: %w", scanErr)
		}
		result[component] = imageTag
	}

	if rowsErr := rows.Err(); rowsErr != nil {
		return nil, fmt.Errorf("error iterating ci.buildinfo rows: %w", rowsErr)
	}

	if len(result) == 0 {
		return nil, errNoBuildInfoRows
	}

	return result, nil
}

// computeSlipTag computes the image tag from a slip's creation date and commit SHA.
// Format: YY.WW.SHA7 (e.g., "26.09.aef1234").
func computeSlipTag(slip *domain.Slip) string {
	if slip == nil || slip.CommitSHA == "" {
		return ""
	}
	year, week := slip.CreatedAt.ISOWeek()
	yy := year % 100
	sha7 := slip.CommitSHA
	if len(sha7) > 7 {
		sha7 = sha7[:7]
	}
	return fmt.Sprintf("%02d.%02d.%s", yy, week, sha7)
}

// parseOwnerRepo splits a "owner/repo" string into its two components.
func parseOwnerRepo(repository string) (org, repo string, err error) {
	parts := strings.SplitN(repository, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("expected 'owner/repo' format, got %q", repository)
	}
	return parts[0], parts[1], nil
}
