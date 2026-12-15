package domain

import (
	"context"
	"errors"
	"fmt"

	"github.com/MyCarrier-DevOps/slippy-api/slippy"
)

// ErrCreationInProgress indicates a concurrent creation of the same repo:sha
// slip is in progress and the dedup lock-miss path could not observe the slip
// before its poll deadline. Callers should treat this as a duplicate/conflict
// (HTTP 409), not a server fault (HTTP 500).
var ErrCreationInProgress = errors.New("slip creation in progress")

// ErrWriteContended is the storage-agnostic signal that a slip write lost the per-slip
// write-lock race and did not complete (the transaction rolled back with nothing applied).
// The infrastructure adapter translates the backend-specific error (Postgres SQLSTATE
// 55P03) into this sentinel so the transport layer maps it (→ HTTP 503, retryable) without
// importing driver types.
var ErrWriteContended = errors.New("slip write contended on the per-slip lock")

// ErrStoreUnavailable is the storage-agnostic signal that a slip write failed because the
// backing store was transiently unavailable — connection loss, failover or shutdown, too many
// connections, serialization/deadlock abort. The write may not have completed (a connection
// can drop mid-commit); slip state is replay-safe, so a retry is safe, but a replayed write
// may append a duplicate history entry. Pool exhaustion is NOT this error: acquire blocks
// until the context deadline and surfaces as context.DeadlineExceeded (504). Translated by
// the adapter from driver errors; the transport layer maps it (-> HTTP 503, retryable)
// without importing driver types. Deterministic failures are never wrapped in it.
var ErrStoreUnavailable = errors.New("slip store transiently unavailable")

// ErrStatementTimeout is the storage-agnostic signal that a slip write exceeded the
// database's server-side statement timeout (Postgres SQLSTATE 57014). Translated by the
// adapter so the transport layer maps it (→ HTTP 504) without importing driver types.
var ErrStatementTimeout = errors.New("slip write exceeded the database statement timeout")

// Slip is an alias for the upstream slippy.Slip type.
// This keeps domain consumers decoupled from direct import of the library package,
// while avoiding unnecessary type duplication (DRY).
type Slip = slippy.Slip

// SlipWithCommit pairs a slip with the commit SHA that matched it.
type SlipWithCommit = slippy.SlipWithCommit

// Write-related type aliases — decouple domain consumers from the library package.
type (
	StepStatus          = slippy.StepStatus
	StepEnvironment     = slippy.StepEnvironment
	StateHistoryEntry   = slippy.StateHistoryEntry
	AncestryEntry       = slippy.AncestryEntry
	PushOptions         = slippy.PushOptions
	DispatchIntent      = slippy.DispatchIntent
	CreateSlipResult    = slippy.CreateSlipResult
	ComponentDefinition = slippy.ComponentDefinition
)

// SlipReader defines the read-only interface for querying routing slips.
// This is the contract that handlers depend on — implementations include the
// ClickHouse store adapter and the caching decorator.
type SlipReader interface {
	// Load retrieves a slip by its correlation ID
	Load(ctx context.Context, correlationID string) (*Slip, error)

	// LoadByCommit retrieves a slip by repository and commit SHA
	LoadByCommit(ctx context.Context, repository, commitSHA string) (*Slip, error)

	// LoadByCommitExact returns the LIVE slip for the EXACT commitSHA, bypassing
	// ancestry resolution. Returns slippy.ErrSlipNotFound when no live slip exists for
	// this exact commit. Use for in-flight dedup-loser polling. For ancestry or
	// image-tag historical lookup, use LoadByCommit or FindByCommits.
	LoadByCommitExact(ctx context.Context, repository, commitSHA string) (*Slip, error)

	// FindByCommits finds the first matching slip for an ordered list of commits.
	// Returns the slip and the matched commit SHA.
	FindByCommits(ctx context.Context, repository string, commits []string) (*Slip, string, error)

	// FindAllByCommits finds all slips matching any commit in the ordered list.
	FindAllByCommits(ctx context.Context, repository string, commits []string) (FindAllResult, error)
}

// FindAllResult is the outcome of a FindAllByCommits lookup.
//
// Truncated reports one specific shortfall: the ancestry fallback hit its resolution cap
// before covering every requested commit, so Slips may omit slips the caller asked about. It
// is a field rather than an error because the partial answer is still worth returning — for
// the single-lineage caller the dropped tail is entirely redundant, since resolution walks
// backwards from each ref — but an operation that promises to find *all* matches must not
// return a short answer that reads as a complete one.
//
// What Truncated does NOT cover, and what `false` therefore does NOT guarantee: the direct
// store lookup matches commits by exact SHA and FindAllByCommits short-circuits the moment it
// returns any row, skipping ancestry for the rest of the batch. So a mixed-lineage batch —
// commit A with a direct slip, commit B reachable only through ancestry — returns just A's
// slip with Truncated=false. `false` means "the ancestry cap did not bite", not "every
// requested commit was exhaustively resolved". Callers must not read it as the latter: a
// consumer treating a missing commit as "no slip yet" could create a second slip for one that
// already has an ancestry-reachable one, the phantom-slip condition the dedup lock exists to
// prevent, by a path the lock cannot observe.
//
// Making `false` a true completeness guarantee would mean resolving ancestry for the commits
// the direct lookup did not match, rather than short-circuiting on the first hit — a
// behavioural change with fan-out implications, tracked as a follow-up.
type FindAllResult struct {
	Slips     []SlipWithCommit
	Truncated bool
}

// TruncatedSearchError qualifies a not-found produced without examining every commit the
// caller supplied.
//
// FindByCommits shares FindAllByCommits' 256-resolution cap, but has no result struct to
// carry a flag — it returns (slip, matchedCommit, error). A bare ErrSlipNotFound there
// renders as a plain 404, which reads as "no slip exists for any of these commits" when the
// truth is "none of the first N; the rest were never looked at". The distinction matters
// beyond tidiness: a consumer treating 404 as "no slip yet" may create a second slip for a
// commit that already has one — the phantom-slip condition the Redis dedup lock exists to
// prevent, reached by a path the lock cannot see, because the lock keys on repo:sha for the
// creating request and cannot know a lookup was silently shortened.
//
// It unwraps to slippy.ErrSlipNotFound, so every existing errors.Is check and the 404
// mapping keep working unchanged; only callers that ask for the detail see it.
type TruncatedSearchError struct {
	Resolved  int // commits actually examined
	Requested int // commits the caller supplied
}

func (e *TruncatedSearchError) Error() string {
	return fmt.Sprintf("no slip found in the first %d of %d commits", e.Resolved, e.Requested)
}

func (e *TruncatedSearchError) Unwrap() error { return slippy.ErrSlipNotFound }

// Invalidator is a post-write hook that removes cached entries for a slip.
// Implementations must treat failures as non-fatal and log rather than propagate.
type Invalidator interface {
	InvalidateByCorrelationID(ctx context.Context, correlationID string)
}

// SlipWriter defines the write interface for mutating routing slips.
// Methods map to business-level operations used by pushhookparser (slip creation)
// and Slippy CI CLI (pre-job/post-job step lifecycle).
type SlipWriter interface {
	// CreateSlipForPush creates a new routing slip for a git push event,
	// including ancestry resolution and ancestor abandonment/promotion.
	CreateSlipForPush(ctx context.Context, opts PushOptions) (*CreateSlipResult, error)

	// StartStep marks a pipeline step as running. claimedBy names the run that starts it
	// (the CLI's workflow name); empty means the caller named none, and the step is then
	// reported unclaimed. env is the environment whose run writes the step, here and on the
	// three verbs below; its zero value means the caller named none.
	StartStep(
		ctx context.Context,
		correlationID, stepName, componentName, claimedBy string,
		env StepEnvironment,
	) error

	// CompleteStep marks a pipeline step as completed.
	CompleteStep(ctx context.Context, correlationID, stepName, componentName string, env StepEnvironment) error

	// FailStep marks a pipeline step as failed with a reason.
	FailStep(ctx context.Context, correlationID, stepName, componentName, reason string, env StepEnvironment) error

	// SkipStep marks a pipeline step as skipped with an optional reason.
	SkipStep(ctx context.Context, correlationID, stepName, componentName, reason string, env StepEnvironment) error

	// SetComponentImageTag records the built container image tag for a component.
	SetComponentImageTag(ctx context.Context, correlationID, componentName, imageTag string) error

	// PromoteSlip marks a slip as promoted to another branch via a PR merge.
	PromoteSlip(ctx context.Context, correlationID, promotedTo string) error

	// AbandonSlip marks a slip as abandoned, superseded by a newer push.
	AbandonSlip(ctx context.Context, correlationID, supersededBy string) error

	// ClaimSlip records that an adopter now has work in flight against an
	// existing slip: it sets the slip's claim flag (claimed_from) and appends an
	// adoption marker to the slip's state history. The claim never writes the
	// slip's status (DEVOPS-367).
	//
	// Any caller that adopts a correlation ID it did not create must claim it
	// BEFORE dispatching work. An ended slip (failed, completed, abandoned,
	// promoted, compensated) stays repave-eligible, so a same-commit push in the
	// window between adoption and the adopter's first step write deletes the row
	// out from under the in-flight work and every later write 404s. Claiming
	// closes that window: a claimed slip is not repaveable, so the push dedups
	// onto the adopter's slip instead (DEVOPS-285).
	//
	// A nil error means the claim is committed, and ClaimOutcome says which arm did it:
	// Claimed=true when THIS call recorded it, Claimed=false when one was already held and
	// nothing was written. Both mean the slip is claimed on return. A caller that must not
	// duplicate work reads InFlight rather than Claimed — see ClaimOutcome for why Claimed
	// cannot answer that on its own. An error means the claim is NOT
	// CONFIRMED — it does NOT mean the slip is unclaimed: the claim commits as one
	// store transaction on a cancellation-detached context (instrumentedWrite/
	// writeContext), so a caller that times out can see an error against a slip that
	// is already claimed. A caller that gets an error must still dispatch nothing;
	// the recovery is to claim again.
	//
	// A repeat claim on a slip whose claim is still held is a NO-OP — ClaimOutcome{Claimed:
	// false}, nothing written — FOR AS LONG AS ifStatus still names the slip's CURRENT status.
	// That qualifier is the whole of DEVOPS-367's fix and is not a technicality: once the
	// status has moved off what the caller named, the repeat is a 409 with nothing written,
	// exactly as a first claim would be. The rerunner's retry is the case it is tuned for —
	// it succeeds while nothing has been dispatched, and is refused once a POST-JOB has
	// reported (a terminal step write, the only one that reconciles the slip's status),
	// because the dispatch it is retrying already happened. Between those two lies the window
	// InFlight covers: a dispatched run whose pre-job has started a step has not moved the
	// status, so ifStatus still agrees and the repeat arm answers. Read InFlight there.
	//
	// Inside that window re-claiming is the recovery, and the no-op is what makes it safe: a
	// deterministic rejection of every repeat would burn a consumer's whole retry budget and
	// DLQ the message. Do not add an ALREADY-CLAIMED rejection — the 409 here is a status
	// mismatch, never "someone else holds it". The claim records no owner, so a second
	// adopter's claim takes the same no-op arm; this grants no exclusivity, and this
	// interface deliberately does not promise any.
	//
	// If an adopter cannot dispatch after a committed claim, end the claim with
	// ReleaseClaim. Do NOT "release" it with AbandonSlip: abandoned loses the `failed`
	// empty-run-guard carve-out (see emptyRunGuardApplies) and suppresses the next
	// push's unit tests. A claim left held is not self-healing for a same-commit push
	// — the slip joins the accepted zombie class documented at
	// PostgresStore.LoadByCommit ("no timeout or escape hatch ...
	// operator-recoverable") — so escalate to an operator if it cannot be released.
	//
	// Because the claim never writes status, a `failed` slip stays `failed` while it is
	// claimed, so consumer-side stranded-slip cleanup that keys on `failed`
	// (pushhookparser's AbandonStrandedSlip carve-out) still matches it. Those paths must
	// recognise a claimed slip — but the exemption they owe it lasts only while the run has
	// WORK IN FLIGHT, not for the life of the claim. pushhookparser's cleanup was narrowed to
	// exactly that (DEVOPS-367): a claimed slip with a step or component running or held is
	// left alone; a claimed slip with nothing in flight is reaped like an unclaimed one,
	// because a claim taken by a pre-job whose workflow was never dispatched has nothing that
	// will ever release it.
	//
	// claimedBy names the adopter (it becomes the history entry's actor); reason
	// is optional free text describing the scope of the adopted work.
	// ifStatus bounds which statuses may be claimed out of, enforced by the store in the same
	// transaction as the write. It is a compare-and-set on the slip's CURRENT status, whether
	// or not a claim is already held — the idempotent repeat sits behind that check, not in
	// front of it. nil means any status EXCEPT one whose run has a step or component IN FLIGHT
	// (running or held); a caller that means to adopt a running run names its status in
	// ifStatus. That refusal reads the step and aggregate columns rather than the status NAME,
	// so a pending slip with a step running is refused and an in_progress slip with nothing
	// running is claimable (DEVOPS-367, PR #87 finding j3). A retry after a lost response
	// therefore still claims when nothing was dispatched — the status has not moved — and is
	// refused once a post-job has reported, because the dispatch it is retrying already
	// happened.
	ClaimSlip(
		ctx context.Context, correlationID string, ifStatus []slippy.SlipStatus, claimedBy, reason string,
	) (ClaimOutcome, error)

	// ReleaseClaim ends a claim once nothing of the run is in flight. While any step or
	// component is running or held the store KEEPS the claim and writes nothing, reporting
	// Released=false with no error — every post-job releases on exit and the last one clears,
	// so all but that last one take this arm. Never writes status. slippy.ErrNotClaimed when
	// there is no claim (DEVOPS-367).
	ReleaseClaim(ctx context.Context, correlationID, releasedBy, reason string) (ReleaseOutcome, error)
}

// ClaimOutcome is what a claim did. Claimed=true means THIS call recorded the claim;
// Claimed=false means one was already held and nothing was written — the idempotent repeat,
// which is the normal outcome for every pre-job of a run after the first. Prior is the status
// the claim was taken out of: the current status on a fresh claim, the recorded claimed_from
// on a repeat. InFlight reports whether a step or component of the run was running or held at
// decision time, read by the store from the same locked row as the status and the claim.
//
// InFlight is the field a caller that must not duplicate work branches on, NOT Claimed. A step
// write does not move the slip's status — StartStep writes running, which is not terminal, so
// the pipeline-completion reconcile is never reached — so a slip dispatched out of failed still
// reads failed until its first post-job. A second adopter arriving in that window passes the
// same if_status and takes the same idempotent repeat arm as a retry whose response was lost
// before anything dispatched; on Claimed alone the two are indistinguishable (DEVOPS-367,
// PR #87 seventh review).
type ClaimOutcome struct {
	Claimed  bool
	Prior    slippy.SlipStatus
	InFlight bool
}

// ReleaseOutcome is what a release did. Released=false with a nil error means the claim is
// held because the run still has work in flight and nothing was written. Status is the slip's
// status at decision time on BOTH arms — the store reads it under the same lock it decides
// on, and a release never changes it.
type ReleaseOutcome struct {
	Released bool
	Status   slippy.SlipStatus
}
