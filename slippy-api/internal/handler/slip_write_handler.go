package handler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/MyCarrier-DevOps/slippy-api/slippy"

	"github.com/MyCarrier-DevOps/slippy-api/internal/domain"
)

// SlipWriteHandler holds dependencies for write route handlers.
type SlipWriteHandler struct {
	writer      domain.SlipWriter
	invalidator domain.Invalidator // nil-safe; skipped when nil
}

// NewSlipWriteHandler creates a handler backed by the given writer.
// invalidator is optional — pass nil when caching is not enabled.
func NewSlipWriteHandler(writer domain.SlipWriter, invalidator domain.Invalidator) *SlipWriteHandler {
	return &SlipWriteHandler{writer: writer, invalidator: invalidator}
}

// invalidate evicts the cached slip entry after a successful write.
// It is a no-op when no invalidator is configured.
func (h *SlipWriteHandler) invalidate(ctx context.Context, correlationID string) {
	if h.invalidator != nil {
		h.invalidator.InvalidateByCorrelationID(ctx, correlationID)
	}
}

// writeApiKeySecurity marks an operation as requiring write API key authentication.
var writeApiKeySecurity = []map[string][]string{{"writeApiKey": {}}}

// --- Input / Output types ------------------------------------------------

// ComponentDefinitionInput is a JSON-friendly DTO for component definitions.
// The upstream slippy.ComponentDefinition has no JSON tags, so we need this
// local type for proper request deserialization.
type ComponentDefinitionInput struct {
	Name           string `json:"name"                      maxLength:"256"  doc:"Component identifier"`
	DockerfilePath string `json:"dockerfile_path,omitempty" maxLength:"1024" doc:"Path to Dockerfile"`
}

// CreateSlipInput captures the request body for creating a routing slip.
type CreateSlipInput struct {
	Body struct {
		// Deliberately untagged: validateCorrelationIDFormat below already owns emptiness,
		// length and the character set for this field, and returns 400 with a precise
		// message. Duplicating the rule as schema tags would only move an existing 400 to
		// a 422 and split the rule across two places. The *references* to a correlation ID
		// — promoted_to, superseded_by — do carry tags, because nothing validated them.
		CorrelationID string `json:"correlation_id" doc:"Unique slip identifier (from Kafka event)"`
		Repository    string `json:"repository" maxLength:"256" doc:"Full repository name (owner/repo)"`
		Branch        string `json:"branch" maxLength:"512" doc:"Git branch name"`
		// No pattern on commit_sha: the resolver deliberately accepts short refs as well
		// as full SHAs (isFullCommitSHA), so a strict 40-hex pattern would reject callers
		// the service supports. 64 leaves room for SHA-256 object names.
		CommitSHA string `json:"commit_sha" maxLength:"64" doc:"Git commit SHA"`
		// Generous: commit messages drive squash-merge PR ancestry, so truncating them
		// would degrade slip resolution. 16 KiB bounds the field without touching real use.
		CommitMessage string                     `json:"commit_message,omitempty" maxLength:"16384" doc:"Commit message (enables squash merge PR-based ancestry)"`
		Components    []ComponentDefinitionInput `json:"components,omitempty" maxItems:"100" doc:"Components to track in aggregate steps"`
		// Dispatch states whether this push will dispatch any CI work, so the library does
		// not have to infer it from the component count (DEVOPS-341).
		//
		// HOW TO DERIVE THE VALUE is stated once, in slippy.DispatchIntent's godoc: it turns
		// on pushhookparser's dispatch behaviour and the pipeline config in Vault, neither of
		// which anything in this repository can read or notice going stale. This hop forwards
		// the caller's statement and must never re-derive it.
		//
		// WHAT A STATED VALUE DOES, per branch of the pinned library's CreateSlipForPush.
		// Kept here rather than in the doc: string because no test in this module exercises
		// any of it — see the "Dispatch field" rule in CLAUDE.md:
		//   - ended same-commit row under a DIFFERENT correlation id: "nothing" dedups onto
		//     it and the response carries THAT run's slip; "something" repaves it, deleting
		//     its history, even with zero components. Both are consulted BEFORE the `failed`
		//     carve-out, so a stated value overrides it either way.
		//   - no existing row: "nothing" seeds no component rows even when components are
		//     supplied, and leaves an aggregate first step pending.
		//   - ended row carrying THIS push's correlation id: Dispatch changes nothing. The
		//     self-correlation exclusion sits above the intent switch and is unconditional.
		//
		// The enum is enforced here rather than left to the library. The library degrades an
		// unrecognized value to the legacy component-count inference, and that degradation is
		// not safe: a mis-cased "Nothing" arriving with components present repaves and
		// destroys the prior run's history. Rejecting at the boundary with a 422 is the whole
		// point of validating here.
		//
		// OMIT the field to mean "unspecified" — the library's zero value, which keeps the
		// pre-DEVOPS-341 inference. An explicit "" is rejected: state a value or say nothing.
		// An explicit JSON null is NOT rejected: huma skips validation of a null on a
		// non-required property, so `"dispatch": null` is a second accepted spelling of
		// unspecified.
		//
		// The field is typed as the library's DispatchIntent (a named string; the generated
		// schema is identical to a plain string with the same enum) so the value that reaches
		// the writer is never an unchecked conversion.
		Dispatch domain.DispatchIntent `json:"dispatch,omitempty" enum:"something,nothing" doc:"Whether this push dispatches CI work: something or nothing. Omit for unspecified. A stated value is authoritative rather than a hint: it can decide whether an earlier run's history for this commit is preserved or replaced, and can leave the returned slip tracking none of the components you supplied. See slippy.DispatchIntent before choosing a value."`
	}
}

// CreateSlipOutput wraps the response for slip creation.
// Warnings are converted from []error to []string for JSON serialization.
type CreateSlipOutput struct {
	Body struct {
		Slip             *domain.Slip `json:"slip"`
		Warnings         []string     `json:"warnings,omitempty"`
		AncestryResolved bool         `json:"ancestry_resolved"`
	}
}

// StepBody is the optional request body for step start/complete endpoints.
type StepBody struct {
	ComponentName string `json:"component_name,omitempty" maxLength:"256" doc:"Component name. Required for a component of an aggregate step. On any other step the write is recorded for that component only and does not set the step's status"`
	// ClaimedBy is read by start only; complete ignores it. Validated like the claim
	// endpoint's claimed_by, but optional: a start that names no run leaves the step
	// unclaimed, which a reader treats as not any run's own.
	ClaimedBy string `json:"claimed_by,omitempty" minLength:"1" maxLength:"128" pattern:"^[A-Za-z0-9._:/-]+$" doc:"Run that is starting the step (the CLI's workflow name). The slip read shows it as the step's claimed_by while a step started without component_name is running; for a start with component_name, the read shows it only on that start's state_history entry. Used by start only"`
	// Environment is a lowercase DNS label, as a Kubernetes namespace is, so that one environment
	// has one spelling in the slip history. The fail and skip bodies take the same field.
	Environment string `json:"environment,omitempty" minLength:"1" maxLength:"63" pattern:"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$" doc:"Environment whose run writes the step, such as uat or feature14. Required on a step whose pipeline config says is_environment (the deploy and tests steps): a write without it is refused with 422. It is recorded on the state_history entry. Once a gate that requires the step has completed, the write is recorded as a component named after the environment and does not change the step"`
	Role        string `json:"role,omitempty"                                                                               doc:"Whether the environment is the target of its own deploy (primary, the default) or is released together with another one (secondary, as qa is with prod). A secondary write to a step whose pipeline config says is_environment is recorded as a component (component_name, or the environment when that is empty) and does not change the step. It must name the environment"                   enum:"primary,secondary"`
}

// StepInput captures path params and optional body for step start/complete.
// Body is a pointer so that the request body is optional in the OpenAPI spec —
// pipeline-level steps don't need a body at all.
type StepInput struct {
	CorrelationID string `path:"correlationID" doc:"Routing slip correlation ID"`
	StepName      string `path:"stepName"      doc:"Pipeline step name"`
	Body          *StepBody
}

// componentName returns the component name from the optional body, or empty string if no body.
func (s *StepInput) componentName() string {
	if s.Body == nil {
		return ""
	}
	return s.Body.ComponentName
}

// claimedBy returns the claimant from the optional body, or empty string if no body.
func (s *StepInput) claimedBy() string {
	if s.Body == nil {
		return ""
	}
	return s.Body.ClaimedBy
}

// environment returns the run's environment from the optional body, or the zero value if none.
func (s *StepInput) environment() domain.StepEnvironment {
	if s.Body == nil {
		return domain.StepEnvironment{}
	}
	return stepEnvironment(s.Body.Environment, s.Body.Role)
}

// stepEnvironment is the environment and role fields that every step write body has.
func stepEnvironment(name, role string) domain.StepEnvironment {
	return domain.StepEnvironment{Name: name, Secondary: role == "secondary"}
}

// FailStepInput captures path params and body for step failure.
type FailStepInput struct {
	CorrelationID string `path:"correlationID" doc:"Routing slip correlation ID"`
	StepName      string `path:"stepName"      doc:"Pipeline step name"`
	Body          struct {
		ComponentName string `json:"component_name,omitempty" maxLength:"256" doc:"Component name. Required for a component of an aggregate step. On any other step the write is recorded for that component only and does not set the step's status"`
		// Reasons are appended to the slip's state_history jsonb, which is rewritten whole
		// on every append — so an unbounded reason is unbounded, quadratic growth in the
		// document the platform treats as the authority on step completion.
		Reason      string `json:"reason" maxLength:"4096" doc:"Failure reason"`
		Environment string `json:"environment,omitempty" minLength:"1" maxLength:"63" pattern:"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$" doc:"Environment whose run writes the step, such as uat or feature14. Required on a step whose pipeline config says is_environment (the deploy and tests steps): a write without it is refused with 422. It is recorded on the state_history entry. Once a gate that requires the step has completed, the write is recorded as a component named after the environment and does not change the step"`
		Role        string `json:"role,omitempty" enum:"primary,secondary" doc:"Whether the environment is the target of its own deploy (primary, the default) or is released together with another one (secondary, as qa is with prod). A secondary write to a step whose pipeline config says is_environment is recorded as a component (component_name, or the environment when that is empty) and does not change the step. It must name the environment"`
	}
}

// SkipStepInput captures path params and body for step skip.
type SkipStepInput struct {
	CorrelationID string `path:"correlationID" doc:"Routing slip correlation ID"`
	StepName      string `path:"stepName"      doc:"Pipeline step name"`
	Body          *struct {
		ComponentName string `json:"component_name,omitempty" maxLength:"256" doc:"Component name. Required for a component of an aggregate step. On any other step the write is recorded for that component only and does not set the step's status"`
		Reason        string `json:"reason,omitempty" maxLength:"4096" doc:"Skip reason"`
		Environment   string `json:"environment,omitempty" minLength:"1" maxLength:"63" pattern:"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$" doc:"Environment whose run writes the step, such as uat or feature14. Required on a step whose pipeline config says is_environment (the deploy and tests steps): a write without it is refused with 422. It is recorded on the state_history entry. Once a gate that requires the step has completed, the write is recorded as a component named after the environment and does not change the step"`
		Role          string `json:"role,omitempty" enum:"primary,secondary" doc:"Whether the environment is the target of its own deploy (primary, the default) or is released together with another one (secondary, as qa is with prod). A secondary write to a step whose pipeline config says is_environment is recorded as a component (component_name, or the environment when that is empty) and does not change the step. It must name the environment"`
	}
}

// componentName returns the component name from the optional body, or empty string if no body.
func (s *SkipStepInput) componentName() string {
	if s.Body == nil {
		return ""
	}
	return s.Body.ComponentName
}

// environment returns the run's environment from the optional body, or the zero value if none.
func (s *SkipStepInput) environment() domain.StepEnvironment {
	if s.Body == nil {
		return domain.StepEnvironment{}
	}
	return stepEnvironment(s.Body.Environment, s.Body.Role)
}

// reason returns the skip reason from the optional body, or empty string if no body.
func (s *SkipStepInput) reason() string {
	if s.Body == nil {
		return ""
	}
	return s.Body.Reason
}

// PromoteSlipInput captures path params and body for promoting a slip.
type PromoteSlipInput struct {
	CorrelationID string `path:"correlationID" doc:"Routing slip correlation ID"`
	Body          struct {
		PromotedTo string `json:"promoted_to" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$" doc:"Correlation ID of the new slip on the target branch"`
	}
}

// AbandonSlipInput captures path params and body for abandoning a slip.
type AbandonSlipInput struct {
	CorrelationID string `path:"correlationID" doc:"Routing slip correlation ID"`
	Body          struct {
		SupersededBy string `json:"superseded_by" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$" doc:"Correlation ID of the newer slip that supersedes this one"`
	}
}

// ClaimSlipInput captures path params and body for claiming an adopted slip.
type ClaimSlipInput struct {
	CorrelationID string `path:"correlationID" doc:"Routing slip correlation ID"`
	Body          struct {
		// Required: an unattributed claim is not much use to the operator reading
		// the history later, which is the whole point of the marker.
		ClaimedBy string `json:"claimed_by" minLength:"1" maxLength:"128" pattern:"^[A-Za-z0-9._:/-]+$" doc:"Adopter that is taking over this slip (e.g. \"rerunner\"); recorded as the history entry's actor"`
		Reason    string `json:"reason,omitempty" maxLength:"512" doc:"Optional scope of the adopted work (e.g. \"retrigger builds and unit tests\")"`
		// Optional compare-and-set: claim only if the slip is currently in one of these
		// statuses, enforced in the store's transaction. Omit to claim out of any status except
		// one whose run has a step or component in flight. A refusal is 409 with nothing
		// written (DEVOPS-367).
		IfStatus []string `json:"if_status,omitempty" maxItems:"8" uniqueItems:"true" enum:"pending,in_progress,failed,compensating,completed,compensated,abandoned,promoted" doc:"Claim only if the slip's CURRENT status is one of these, whether or not a claim is already held; omit to claim out of any status except one whose run has a step or component in flight — name the status here to adopt a running run deliberately"`
	}
}

// ClaimSlipOutput reports what the claim did. Symmetric with ReleaseClaimOutput, and for the
// same reason: the interesting half of the outcome is which arm the store took, and a caller
// that must not duplicate work cannot recover that from the status code alone.
//
// in_flight is the field that actually answers "may I dispatch?", and claimed is not. A step
// write does not move the slip's status, so a slip dispatched out of failed still reads failed
// until its first post-job; a second adopter in that window passes the same if_status and gets
// the same claimed=false as a retry whose response was lost before anything dispatched
// (DEVOPS-367, PR #87 seventh review). Both booleans are non-omitempty so the generated client
// renders them as plain bools and a caller cannot mistake absent for false.
type ClaimSlipOutput struct {
	Body struct {
		Claimed  bool   `json:"claimed" doc:"true when this call recorded the claim; false when a claim was already held and nothing was written — the slip is claimed either way"`
		Prior    string `json:"prior,omitempty" doc:"the status the claim was taken out of: the current status when this call claimed, the recorded one when a claim was already held"`
		InFlight bool   `json:"in_flight" doc:"true when a step or component of the run was running or held at decision time, read under the same row lock as the claim; with claimed=false it means another run is executing against this slip and the caller must not dispatch"`
	}
}

// ReleaseClaimInput captures path params and body for releasing a claim.
type ReleaseClaimInput struct {
	CorrelationID string `path:"correlationID" doc:"Routing slip correlation ID"`
	Body          struct {
		ReleasedBy string `json:"released_by" minLength:"1" maxLength:"128" pattern:"^[A-Za-z0-9._:/-]+$" doc:"Who is releasing the claim (e.g. \"slippy-cli/post-job\"); recorded as the history entry's actor"`
		Reason     string `json:"reason,omitempty" maxLength:"512" doc:"Why the claimed work will not report (e.g. the terminal write that failed)"`
	}
}

// ReleaseClaimOutput reports what the release did.
type ReleaseClaimOutput struct {
	Body struct {
		Released bool   `json:"released" doc:"true when the claim was cleared; false when the run still has a step or component in flight and the claim is kept — release again when that work reports, or let the terminal write end it"`
		Status   string `json:"status,omitempty" doc:"the slip's status at decision time; a release never changes it"`
	}
}

// SetImageTagInput captures path params and body for setting an image tag.
type SetImageTagInput struct {
	CorrelationID string `path:"correlationID" doc:"Routing slip correlation ID"`
	ComponentName string `path:"componentName" doc:"Component name"`
	Body          struct {
		ImageTag string `json:"image_tag" maxLength:"256" doc:"Container image tag (e.g. 26.09.aef1234)"`
	}
}

// --- Route Registration --------------------------------------------------

// RegisterWriteRoutes registers all write-related routes on the given huma API.
func RegisterWriteRoutes(api huma.API, h *SlipWriteHandler) {
	huma.Register(api, huma.Operation{
		OperationID:   "create-slip",
		Method:        http.MethodPost,
		Path:          "/slips",
		Summary:       "Create a new routing slip for a push event",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusCreated,
		Tags:          []string{"v1"},
	}, h.createSlip)

	huma.Register(api, huma.Operation{
		OperationID:   "start-step",
		Method:        http.MethodPost,
		Path:          "/slips/{correlationID}/steps/{stepName}/start",
		Summary:       "Mark a pipeline step as running",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusNoContent,
		Tags:          []string{"v1"},
	}, h.startStep)

	huma.Register(api, huma.Operation{
		OperationID:   "complete-step",
		Method:        http.MethodPost,
		Path:          "/slips/{correlationID}/steps/{stepName}/complete",
		Summary:       "Mark a pipeline step as completed",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusNoContent,
		Tags:          []string{"v1"},
	}, h.completeStep)

	huma.Register(api, huma.Operation{
		OperationID:   "fail-step",
		Method:        http.MethodPost,
		Path:          "/slips/{correlationID}/steps/{stepName}/fail",
		Summary:       "Mark a pipeline step as failed",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusNoContent,
		Tags:          []string{"v1"},
	}, h.failStep)

	huma.Register(api, huma.Operation{
		OperationID:   "skip-step",
		Method:        http.MethodPost,
		Path:          "/slips/{correlationID}/steps/{stepName}/skip",
		Summary:       "Mark a pipeline step as skipped",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusNoContent,
		Tags:          []string{"v1"},
	}, h.skipStep)

	huma.Register(api, huma.Operation{
		OperationID:   "set-image-tag",
		Method:        http.MethodPut,
		Path:          "/slips/{correlationID}/components/{componentName}/image-tag",
		Summary:       "Record the built container image tag for a component",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusNoContent,
		Tags:          []string{"v1"},
	}, h.setImageTag)

	huma.Register(api, huma.Operation{
		OperationID:   "promote-slip",
		Method:        http.MethodPost,
		Path:          "/slips/{correlationID}/promote",
		Summary:       "Mark a routing slip as promoted to another branch",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusNoContent,
		Tags:          []string{"v1"},
	}, h.promoteSlip)

	huma.Register(api, huma.Operation{
		OperationID:   "abandon-slip",
		Method:        http.MethodPost,
		Path:          "/slips/{correlationID}/abandon",
		Summary:       "Mark a routing slip as abandoned, superseded by a newer push",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusNoContent,
		Tags:          []string{"v1"},
	}, h.abandonSlip)

	huma.Register(api, huma.Operation{
		OperationID: "claim-slip",
		Method:      http.MethodPost,
		Path:        "/slips/{correlationID}/claim",
		Summary:     "Claim an adopted routing slip before dispatching work against it",
		Description: "Records that the caller has work in flight against a slip it did not create: " +
			"sets the slip's claim flag and appends an adoption marker to its state history. The claim " +
			"never changes the slip's status. Adopters MUST call this before dispatching any workflow. An " +
			"unclaimed ended slip (failed, completed, abandoned, promoted, compensated) is eligible to be " +
			"replaced by a same-commit push, which deletes the row out from under in-flight work; a " +
			"claimed slip is refused by that repave, so such a push deduplicates onto it instead. A " +
			"non-2xx response means the claim is not confirmed and the caller must dispatch nothing; it " +
			"does not mean the slip is unclaimed, because the write is not cancelled by a client " +
			"timeout. if_status is a COMPARE-AND-SET ON THE SLIP'S CURRENT STATUS, whether or not a " +
			"claim is already held; a mismatch is 409 with nothing written. Claiming again is the " +
			"recovery, and a repeat claim whose if_status still matches the current status is a no-op " +
			"rather than a conflict: it answers 200 with claimed=false, meaning a claim was already " +
			"held and this call wrote nothing. So a retry after a lost response claims when nothing was " +
			"dispatched — the status has not moved — and is refused once a POST-JOB has reported, " +
			"because the dispatch being retried already happened. BRANCH ON in_flight, NOT ON claimed: " +
			"a pre-job's step write does not move the slip's status, so a run dispatched out of failed " +
			"still reads failed until its first post-job, and a second adopter in that window gets the " +
			"same claimed=false as a lost-response retry. claimed=false with in_flight=true means " +
			"another run is executing against this slip and the caller MUST NOT dispatch; " +
			"claimed=false with in_flight=false means the held claim has no running work behind it, " +
			"which is the window where dispatching is the recovery. omitting if_status claims out of " +
			"any status EXCEPT one whose run has a step or component in flight. A claim ends when the " +
			"run releases it, or when a terminal status write ends it.",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusOK,
		Tags:          []string{"v1"},
	}, h.claimSlip)

	huma.Register(api, huma.Operation{
		OperationID: "release-claim",
		Method:      http.MethodPost,
		Path:        "/slips/{correlationID}/release",
		Summary:     "Release a claim once the claimant's run has nothing in flight",
		Description: "Ends a prior claim: clears it and appends a release marker, never changing the slip's " +
			"status. While any step or component of the run is still running or held the claim is kept — " +
			"released=false with nothing written, and the slip's status reported either way — because every " +
			"post-job releases on exit and the last one clears. A slip " +
			"with no claim is 409; a terminal status write already ends the claim, so 409 after a completed " +
			"run is the normal outcome (DEVOPS-367).",
		Security:      writeApiKeySecurity,
		DefaultStatus: http.StatusOK,
		Tags:          []string{"v1"},
	}, h.releaseClaim)
}

// --- Validation ----------------------------------------------------------

// correlationIDMaxLen is the maximum permitted length for a correlation ID.
const correlationIDMaxLen = 128

// validateCorrelationIDFormat returns a 400 huma error when s is empty,
// exceeds correlationIDMaxLen characters, or contains any character outside
// the allowed set [A-Za-z0-9._:-]. The check is intentionally NOT a UUID
// parse — it enforces the bounded allow-list requested in code review (PR
// #42). Empty rejection is explicit here rather than relying on downstream
// library behavior (defense-in-depth).
func validateCorrelationIDFormat(s string) error {
	if s == "" {
		return huma.NewError(http.StatusBadRequest, "correlation_id must not be empty")
	}
	if len(s) > correlationIDMaxLen {
		return huma.NewError(http.StatusBadRequest,
			fmt.Sprintf("correlation_id exceeds maximum length of %d characters", correlationIDMaxLen))
	}
	for _, r := range s {
		if (r < 'A' || r > 'Z') &&
			(r < 'a' || r > 'z') &&
			(r < '0' || r > '9') &&
			r != '.' && r != '_' && r != ':' && r != '-' {
			return huma.NewError(http.StatusBadRequest,
				fmt.Sprintf("correlation_id contains invalid character %q; allowed: [A-Za-z0-9._:-]", r))
		}
	}
	return nil
}

// --- Handlers ------------------------------------------------------------

func (h *SlipWriteHandler) createSlip(ctx context.Context, input *CreateSlipInput) (*CreateSlipOutput, error) {
	if err := validateCorrelationIDFormat(input.Body.CorrelationID); err != nil {
		return nil, err
	}
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.createSlip",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.Body.CorrelationID),
			attribute.String("slip.repository", input.Body.Repository),
			attribute.String("slip.branch", input.Body.Branch),
			attribute.String("slip.commit_sha", input.Body.CommitSHA),
			attribute.Int("slip.components_count", len(input.Body.Components)),
			// Recorded even when empty: "which callers have adopted dispatch yet" is the
			// question this answers during the DEVOPS-341 rollout.
			attribute.String("slip.dispatch", string(input.Body.Dispatch)),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "slip: create",
		"correlation_id", input.Body.CorrelationID,
		"repository", input.Body.Repository,
		"branch", input.Body.Branch,
		"commit_sha", input.Body.CommitSHA,
		"components_count", len(input.Body.Components),
		"dispatch", input.Body.Dispatch)

	components := make([]domain.ComponentDefinition, len(input.Body.Components))
	for i, c := range input.Body.Components {
		components[i] = domain.ComponentDefinition{
			Name:           c.Name,
			DockerfilePath: c.DockerfilePath,
		}
	}

	result, err := h.writer.CreateSlipForPush(ctx, domain.PushOptions{
		CorrelationID: input.Body.CorrelationID,
		Repository:    input.Body.Repository,
		Branch:        input.Body.Branch,
		CommitSHA:     input.Body.CommitSHA,
		CommitMessage: input.Body.CommitMessage,
		Components:    components,
		Dispatch:      input.Body.Dispatch,
	})
	if err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "slip: create failed",
			"correlation_id", input.Body.CorrelationID,
			"repository", input.Body.Repository, "error", err)
		return nil, mapWriteError(err)
	}

	span.SetAttributes(
		attribute.Bool("slip.ancestry_resolved", result.AncestryResolved),
		attribute.Int("slip.warnings_count", len(result.Warnings)),
	)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "slip: created",
		"correlation_id", input.Body.CorrelationID,
		"repository", input.Body.Repository,
		"ancestry_resolved", result.AncestryResolved,
		"warnings_count", len(result.Warnings))

	h.invalidate(ctx, input.Body.CorrelationID)
	out := &CreateSlipOutput{}
	out.Body.Slip = result.Slip
	out.Body.AncestryResolved = result.AncestryResolved
	for _, w := range result.Warnings {
		out.Body.Warnings = append(out.Body.Warnings, w.Error())
	}
	return out, nil
}

func (h *SlipWriteHandler) startStep(ctx context.Context, input *StepInput) (*struct{}, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	componentName := input.componentName()
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.startStep",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.step_name", input.StepName),
			attribute.String("slip.component_name", componentName),
			attribute.String("slip.claimed_by", input.claimedBy()),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "step: start",
		"correlation_id", input.CorrelationID,
		"step", input.StepName, "component", componentName, "claimed_by", input.claimedBy())

	if err := h.writer.StartStep(
		ctx,
		input.CorrelationID,
		input.StepName,
		componentName,
		input.claimedBy(),
		input.environment(),
	); err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "step: start failed",
			"correlation_id", input.CorrelationID,
			"step", input.StepName, "component", componentName, "error", err)
		return nil, mapWriteError(err)
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "step: started",
		"correlation_id", input.CorrelationID,
		"step", input.StepName, "component", componentName)
	return &struct{}{}, nil
}

func (h *SlipWriteHandler) completeStep(ctx context.Context, input *StepInput) (*struct{}, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	componentName := input.componentName()
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.completeStep",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.step_name", input.StepName),
			attribute.String("slip.component_name", componentName),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "step: complete",
		"correlation_id", input.CorrelationID,
		"step", input.StepName, "component", componentName)

	if err := h.writer.CompleteStep(
		ctx,
		input.CorrelationID,
		input.StepName,
		componentName,
		input.environment(),
	); err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "step: complete failed",
			"correlation_id", input.CorrelationID,
			"step", input.StepName, "component", componentName, "error", err)
		return nil, mapWriteError(err)
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "step: completed",
		"correlation_id", input.CorrelationID,
		"step", input.StepName, "component", componentName)
	return &struct{}{}, nil
}

func (h *SlipWriteHandler) failStep(ctx context.Context, input *FailStepInput) (*struct{}, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.failStep",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.step_name", input.StepName),
			attribute.String("slip.component_name", input.Body.ComponentName),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "step: fail",
		"correlation_id", input.CorrelationID,
		"step", input.StepName, "component", input.Body.ComponentName,
		"reason", input.Body.Reason)

	if err := h.writer.FailStep(
		ctx,
		input.CorrelationID,
		input.StepName,
		input.Body.ComponentName,
		input.Body.Reason,
		stepEnvironment(input.Body.Environment, input.Body.Role),
	); err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "step: fail failed",
			"correlation_id", input.CorrelationID,
			"step", input.StepName, "component", input.Body.ComponentName, "error", err)
		return nil, mapWriteError(err)
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "step: failed (recorded)",
		"correlation_id", input.CorrelationID,
		"step", input.StepName, "component", input.Body.ComponentName)
	return &struct{}{}, nil
}

func (h *SlipWriteHandler) skipStep(ctx context.Context, input *SkipStepInput) (*struct{}, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	componentName := input.componentName()
	reason := input.reason()
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.skipStep",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.step_name", input.StepName),
			attribute.String("slip.component_name", componentName),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "step: skip",
		"correlation_id", input.CorrelationID,
		"step", input.StepName, "component", componentName, "reason", reason)

	if err := h.writer.SkipStep(
		ctx,
		input.CorrelationID,
		input.StepName,
		componentName,
		reason,
		input.environment(),
	); err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "step: skip failed",
			"correlation_id", input.CorrelationID,
			"step", input.StepName, "component", componentName, "error", err)
		return nil, mapWriteError(err)
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "step: skipped",
		"correlation_id", input.CorrelationID,
		"step", input.StepName, "component", componentName)
	return &struct{}{}, nil
}

func (h *SlipWriteHandler) setImageTag(ctx context.Context, input *SetImageTagInput) (*struct{}, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.setImageTag",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.component_name", input.ComponentName),
			attribute.String("slip.image_tag", input.Body.ImageTag),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "image_tag: set",
		"correlation_id", input.CorrelationID,
		"component", input.ComponentName, "image_tag", input.Body.ImageTag)

	if err := h.writer.SetComponentImageTag(
		ctx,
		input.CorrelationID,
		input.ComponentName,
		input.Body.ImageTag,
	); err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "image_tag: set failed",
			"correlation_id", input.CorrelationID,
			"component", input.ComponentName, "error", err)
		return nil, mapWriteError(err)
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "image_tag: set ok",
		"correlation_id", input.CorrelationID,
		"component", input.ComponentName, "image_tag", input.Body.ImageTag)
	return &struct{}{}, nil
}

//nolint:dupl // promoteSlip and abandonSlip share intentional parallel structure; the operations are semantically distinct.
func (h *SlipWriteHandler) promoteSlip(ctx context.Context, input *PromoteSlipInput) (*struct{}, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.promoteSlip",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.promoted_to", input.Body.PromotedTo),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "slip: promote",
		"correlation_id", input.CorrelationID, "promoted_to", input.Body.PromotedTo)

	if err := h.writer.PromoteSlip(ctx, input.CorrelationID, input.Body.PromotedTo); err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "slip: promote failed",
			"correlation_id", input.CorrelationID,
			"promoted_to", input.Body.PromotedTo, "error", err)
		return nil, mapWriteError(err)
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "slip: promoted",
		"correlation_id", input.CorrelationID, "promoted_to", input.Body.PromotedTo)
	return &struct{}{}, nil
}

//nolint:dupl // abandonSlip and promoteSlip share intentional parallel structure; the operations are semantically distinct.
func (h *SlipWriteHandler) abandonSlip(ctx context.Context, input *AbandonSlipInput) (*struct{}, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.abandonSlip",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.superseded_by", input.Body.SupersededBy),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "slip: abandon",
		"correlation_id", input.CorrelationID, "superseded_by", input.Body.SupersededBy)

	if err := h.writer.AbandonSlip(ctx, input.CorrelationID, input.Body.SupersededBy); err != nil {
		recordHandlerError(span, err)
		slog.ErrorContext(ctx, "slip: abandon failed",
			"correlation_id", input.CorrelationID,
			"superseded_by", input.Body.SupersededBy, "error", err)
		return nil, mapWriteError(err)
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "slip: abandoned",
		"correlation_id", input.CorrelationID, "superseded_by", input.Body.SupersededBy)
	return &struct{}{}, nil
}

func (h *SlipWriteHandler) claimSlip(ctx context.Context, input *ClaimSlipInput) (*ClaimSlipOutput, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.claimSlip",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.claimed_by", input.Body.ClaimedBy),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "slip: claim",
		"correlation_id", input.CorrelationID,
		"claimed_by", input.Body.ClaimedBy, "reason", input.Body.Reason)

	ifStatus := make([]slippy.SlipStatus, 0, len(input.Body.IfStatus))
	for _, s := range input.Body.IfStatus {
		ifStatus = append(ifStatus, slippy.SlipStatus(s))
	}
	out, err := h.writer.ClaimSlip(
		ctx,
		input.CorrelationID,
		ifStatus,
		input.Body.ClaimedBy,
		input.Body.Reason,
	)
	if err != nil {
		recordHandlerError(span, err)
		// Logged at Error, not Warn, even for the expected not-found: the caller is
		// about to abandon a dispatch it was asked to perform, and the operator who
		// triggered the rerun needs the correlation ID to find out why nothing ran.
		slog.ErrorContext(ctx, "slip: claim failed",
			"correlation_id", input.CorrelationID,
			"claimed_by", input.Body.ClaimedBy, "error", err)
		return nil, mapWriteError(err)
	}
	// `prior` keeps omitempty for the same reason ReleaseClaimOutput.Status does: dropping it
	// would mark the field required in the generated spec and regenerate the published
	// client's field as `string` rather than `*string`, a source break bought for nothing.
	resp := &ClaimSlipOutput{}
	resp.Body.Claimed = out.Claimed
	resp.Body.Prior = string(out.Prior)
	resp.Body.InFlight = out.InFlight
	if !out.Claimed {
		// A claim was already held and the store wrote nothing, so there is no cached read to
		// drop — the same reasoning as the release's held arm. The slip IS claimed on return;
		// this is information for a caller that must not dispatch twice, not a failure — and
		// in_flight is the half of it that says whether the other run is actually executing.
		span.SetStatus(codes.Ok, "")
		slog.InfoContext(ctx, "slip: already claimed, nothing written",
			"correlation_id", input.CorrelationID, "claimed_by", input.Body.ClaimedBy,
			"prior", resp.Body.Prior, "in_flight", resp.Body.InFlight)
		return resp, nil
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "slip: claimed",
		"correlation_id", input.CorrelationID, "claimed_by", input.Body.ClaimedBy,
		"prior", resp.Body.Prior, "in_flight", resp.Body.InFlight)
	return resp, nil
}

func (h *SlipWriteHandler) releaseClaim(
	ctx context.Context,
	input *ReleaseClaimInput,
) (*ReleaseClaimOutput, error) {
	if err := validateCorrelationIDFormat(input.CorrelationID); err != nil {
		return nil, err
	}
	ctx, span := otel.Tracer(handlerTracerName).Start(ctx, "handler.releaseClaim",
		trace.WithAttributes(
			attribute.String("slip.correlation_id", input.CorrelationID),
			attribute.String("slip.released_by", input.Body.ReleasedBy),
		),
	)
	defer span.End()

	slog.InfoContext(ctx, "slip: release claim",
		"correlation_id", input.CorrelationID,
		"released_by", input.Body.ReleasedBy, "reason", input.Body.Reason)

	out, err := h.writer.ReleaseClaim(ctx, input.CorrelationID, input.Body.ReleasedBy, input.Body.Reason)
	if err != nil {
		recordHandlerError(span, err)
		if errors.Is(err, slippy.ErrNotClaimed) {
			// The normal outcome after a terminal status write already ended the claim; not an
			// operator problem.
			slog.InfoContext(ctx, "slip: nothing to release", "correlation_id", input.CorrelationID)
		} else {
			slog.ErrorContext(ctx, "slip: release claim failed",
				"correlation_id", input.CorrelationID, "released_by", input.Body.ReleasedBy, "error", err)
		}
		return nil, mapWriteError(err)
	}
	// Status is set on BOTH arms: a release never changes the status, and the store reads it
	// under the same lock it decides on, so it is known whether or not the claim was cleared.
	// A caller polling a held claim gets the slip's status without a second request.
	//
	// The field keeps `omitempty` even though it is now always populated. Dropping it would
	// mark `status` required in the generated spec, which regenerates the published client's
	// field as `string` instead of `*string` — a source break for any consumer that bumps
	// slippy-client and dereferences the pointer, bought for nothing, since the value is
	// never empty on either arm.
	resp := &ReleaseClaimOutput{}
	resp.Body.Released = out.Released
	resp.Body.Status = string(out.Status)
	if !out.Released {
		// The claim is kept and nothing was written, so there is no cached read to drop.
		span.SetStatus(codes.Ok, "")
		slog.InfoContext(ctx, "slip: claim held, run still in flight",
			"correlation_id", input.CorrelationID, "released_by", input.Body.ReleasedBy,
			"status", resp.Body.Status)
		return resp, nil
	}
	h.invalidate(ctx, input.CorrelationID)
	span.SetStatus(codes.Ok, "")
	slog.InfoContext(ctx, "slip: claim released",
		"correlation_id", input.CorrelationID, "released_by", input.Body.ReleasedBy, "status", resp.Body.Status)
	return resp, nil
}

// --- Error Mapping -------------------------------------------------------

// skipOverFailedStepDetail is the 409 detail for a skip the library refused with
// ErrSkipOverFailedCanary. It names the step from the library's *StepError when there is one.
func skipOverFailedStepDetail(err error) string {
	const rule = "a failed canary or prod deploy step cannot be skipped; nothing written — " +
		"re-run the step to a new verdict instead"
	var stepErr *slippy.StepError
	if errors.As(err, &stepErr) && stepErr.StepName != "" {
		return "refusing to skip " + stepErr.StepName + ": the step is failed, and " + rule
	}
	return "refusing to skip: " + rule
}

// mapWriteError converts domain/store errors to huma status errors for write ops.
func mapWriteError(err error) error {
	switch {
	case errors.Is(err, slippy.ErrSlipNotFound):
		// Deliberately more than "slip not found". On a WRITE the overwhelmingly
		// likely cause is not a typo in the correlation ID but that the row was
		// replaced: a same-commit push repaves an ended slip by deleting it and
		// inserting a fresh one under a new correlation ID, so a straggling write
		// from the superseded run arrives here with nowhere to land. Nothing
		// distinguishes the two cases at this layer — the row is simply gone, and
		// DEVOPS-277 declined to leave a tombstone behind — so the message names
		// the likely cause and the recovery instead of guessing (DEVOPS-285).
		return huma.NewError(
			http.StatusNotFound,
			"no routing slip with this correlation ID; it was either never created or has been "+
				"replaced by a newer run for the same commit. Re-read the slip for this "+
				"repository and commit to get the current correlation ID before retrying",
		)
	case errors.Is(err, slippy.ErrInvalidCorrelationID):
		return huma.NewError(http.StatusBadRequest, "invalid correlation ID")
	case errors.Is(err, slippy.ErrInvalidRepository):
		return huma.NewError(http.StatusBadRequest, "invalid repository")
	case errors.Is(err, slippy.ErrInvalidConfiguration):
		return huma.NewError(http.StatusBadRequest, "invalid configuration")
	case errors.Is(err, domain.ErrCreationInProgress):
		return huma.NewError(
			http.StatusConflict,
			"slip creation already in progress for this commit; duplicate suppressed",
		)
	case errors.Is(err, slippy.ErrTerminalAlreadyExists):
		return huma.NewError(
			http.StatusConflict,
			"step already in terminal state; transition rejected (I5 freshness gate)",
		)
	case errors.Is(err, slippy.ErrClaimPreconditionFailed):
		// Nothing was written. Either the slip's CURRENT status was outside if_status (or it has
		// no status), or if_status was omitted and a step or component of the run is in flight —
		// an omitted if_status never adopts a running run; name its status to do so deliberately.
		// The library's own error rides along as the error detail: it says which of those
		// causes fired, including a slip with no status at all, which is a data defect rather
		// than a status the caller declines to adopt (pushhookparser#55 review, bcarlock).
		return huma.NewError(
			http.StatusConflict,
			"claim precondition failed; nothing written — the slip's current status is not in "+
				"if_status, or if_status was omitted and the run has work in flight",
			err,
		)
	case errors.Is(err, slippy.ErrNotClaimed):
		// Normal outcome when a terminal status write ended the claim before the release ran.
		return huma.NewError(
			http.StatusConflict,
			"slip is not currently claimed; nothing to release (a terminal status write ends a claim on its own)",
		)
	case errors.Is(err, slippy.ErrSkipOverFailedCanary):
		// Nothing was written. skipped counts as success, so a skip over a failed prod_canary would
		// unblock prod_deploy (DEVOPS-521), and one over a failed prod_deploy or prod_tests would
		// clear that primary failure (DEVOPS-554). The library returns the sentinel inside a
		// *StepError, so this arm must sit above the 422 default.
		return huma.NewError(http.StatusConflict, skipOverFailedStepDetail(err), err)
	case errors.Is(err, domain.ErrWriteContended):
		// Per-slip write-lock contention that outlasted the DB lock_timeout and the
		// in-adapter retries (translated from the driver error at the adapter boundary).
		// The transaction rolled back with nothing applied, so it is safe to retry —
		// surface it as retryable rather than a generic 500.
		return huma.NewError(
			http.StatusServiceUnavailable,
			"write contended on the per-slip lock and did not complete; safe to retry",
		)
	case errors.Is(err, domain.ErrStoreUnavailable):
		// Transient store failure (see domain.ErrStoreUnavailable for replay semantics). Sits
		// above the StepError/SlipError 422 default on purpose: the lib wraps store errors in
		// those, and a 422 is a non-retryable refusal to the CLI (DEVOPS-314 3c).
		return huma.NewError(
			http.StatusServiceUnavailable,
			"slip store temporarily unavailable; the write may not have completed, safe to retry (state is replay-safe; a replayed write may append a duplicate history entry)",
		)
	case errors.Is(err, domain.ErrStatementTimeout):
		// Server-side statement_timeout fired — a slow query, not a client cancel.
		return huma.NewError(http.StatusGatewayTimeout, "database statement timeout")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		// A context deadline/cancellation that reaches mapWriteError means the
		// AUTHORITATIVE insert (UpdateStepWithHistory / slip_component_states) did NOT
		// land — the write-op timeout fired before the row was durable.
		//
		// This branch is only reachable for the start/skip and pipeline-level
		// complete/fail paths (componentName == ""). For those paths, UpdateStepWithStatus
		// calls store.UpdateStepWithHistory directly; a timeout there propagates as a
		// *StepError wrapping context.DeadlineExceeded, which errors.Is unwraps here.
		// checkPipelineCompletion errors for pipeline-level steps are already swallowed
		// in steps.go (logged as Warn, not returned), so they never reach this point.
		//
		// For component-level complete/fail (componentName != ""), the adapter routes
		// through goLib's RunPostExecution, which calls store.UpdateStepWithHistory first
		// (durable), then checkPipelineCompletion on the same write-op-bounded context.
		// A timeout inside checkPipelineCompletion is wrapped by goLib as ErrSlipNotFound
		// (→ 404) or ErrSlipStatusUpdateFailed (→ 500) before it returns, so a raw
		// context.DeadlineExceeded is NOT produced for that sub-path. In other words,
		// for component events: the component row is durable when this branch fires, but
		// it will not be reached — the 404/500 cases above win instead. The residual gap
		// (slip-level completion may not advance if the post-insert completion-check times
		// out) is tracked as a follow-up: derive slip-completion on Load so step/aggregate
		// status self-heals without a separate slip-status write.
		//
		// Returning 504 tells the CLI to re-POST, preventing silent data loss on the
		// insert-failure paths. Without this branch the error would unwrap into
		// *StepError/*SlipError and surface as a misleading 422.
		return huma.NewError(http.StatusGatewayTimeout, "upstream timeout")
	default:
		if strings.Contains(err.Error(), "invalid push options") {
			return huma.NewError(http.StatusBadRequest, err.Error())
		}
		var stepErr *slippy.StepError
		if errors.As(err, &stepErr) {
			return huma.NewError(http.StatusUnprocessableEntity, stepErr.Error())
		}
		var slipErr *slippy.SlipError
		if errors.As(err, &slipErr) {
			return huma.NewError(http.StatusUnprocessableEntity, slipErr.Error())
		}
		return huma.NewError(http.StatusInternalServerError, "internal error")
	}
}
