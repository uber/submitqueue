// Copyright (c) 2025 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package git is a Merger implementation that drives git through a
// gitworkspace.Workspace. It applies a MergeRequest's ordered steps onto a
// target branch, honoring each step's merge strategy, and (for a committing
// Merge) pushes the result.
//
// Strategy → git operation:
//
//   - REBASE:        cherry-pick each URI's head commit onto the target tip.
//   - SQUASH_REBASE: cherry-pick the step's changes, then collapse them into a
//     single commit (squash unit = the step).
//   - MERGE:         create a --no-ff merge commit per URI, preserving the
//     original commit hashes in second-parent history.
//   - PROMOTE:       fast-forward the target to an already-existing commit with
//     no content transform. PROMOTE must be the entire request (one step, one
//     change, one URI) because a pre-existing commit cannot descend from
//     commits produced by an earlier transforming step.
//   - DEFAULT:       resolved to the instance's configured DefaultStrategy
//     before any step runs.
//
// Authorship: the committer is always the workspace's configured identity,
// since it is what applied the change. The author is the person who wrote it —
// carried across automatically by cherry-pick under REBASE, and set explicitly
// on the commits SQUASH_REBASE and MERGE mint, from the author recorded on the
// commit each change's URI pins. See author.go.
//
// Atomicity: for a committing merge nothing reaches the remote until every step
// has applied cleanly (PROMOTE excepted, which is itself a single atomic
// fast-forward ref update). A step that fails to apply aborts the in-progress
// git operation and returns without pushing, and the target's push is the point
// of no return.
//
// Contention: if the push fails because the remote tip moved between reset and
// push, the whole reset/apply/push cycle is retried up to Params.MaxPushAttempts
// (default 10). Detection re-fetches the remote tip after a push failure and
// compares it to the SHA reset to at the start of the cycle.
//
// Dry-run (CheckMergeability) applies the exact same steps but never pushes;
// intermediate steps are committed locally so a cumulative multi-step check
// sees the same conflict surface, then the checkout is reset to discard them.
// Reported StepResults carry no Outputs.
//
// Change URIs are resolved through resolveChange (see changeref.go), which
// reduces any supported provider URI to the commit to apply, the ref that
// commit canonically lives under, and a label. github:// and git:// are
// supported; an unrecognized scheme is a terminal invalid request.
//
// Object availability: every referenced commit is fetched and verified before
// any step is applied. A change is replayed as the full range from its merge
// base with the target up to its head, because a URI pins a pull request to a
// single head SHA while the pull request itself is routinely several commits.
package git

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/uber-go/tally"
	"go.uber.org/zap"

	mergestrategypb "github.com/uber/submitqueue/api/base/mergestrategy/protopb"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	runwaypb "github.com/uber/submitqueue/api/runway/messagequeue/protopb"
	"github.com/uber/submitqueue/platform/extension/gitworkspace"
	coremetrics "github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/runway/extension/merger"
)

// defaultMaxPushAttempts caps the retry loop when the remote tip keeps moving
// under us. Bounded to prevent an infinite loop against a busy remote.
const defaultMaxPushAttempts = 10

// Params holds the dependencies for the git Merger.
type Params struct {
	// Workspaces opens the git workspace every operation runs in. The workspace
	// owns the checkout, the git runtime and the committer identity, and the
	// Merger must be the only user of the checkout it opens.
	Workspaces gitworkspace.Factory
	// Repo names the repository Workspaces opens.
	Repo string
	// Remote is the name of the git remote to fetch from and push to
	// (e.g. "origin").
	Remote string
	// Target is the destination branch ref on the remote (e.g. "main").
	Target string
	// DefaultStrategy resolves a step whose strategy is DEFAULT. Must be a
	// concrete strategy (REBASE, SQUASH_REBASE, MERGE, or PROMOTE).
	DefaultStrategy mergestrategypb.Strategy
	// MaxPushAttempts caps how many times a committing merge retries the full
	// reset/apply/push cycle when the remote tip moves under it. Defaults to
	// defaultMaxPushAttempts when zero or negative.
	MaxPushAttempts int
	// FetchRefspecs are extra refspecs fetched on every cycle. Only needed for
	// a remote that refuses to serve an unadvertised object by SHA; leave empty
	// otherwise, since fetching broad patterns such as
	// "+refs/pull/*/head:refs/remotes/origin/pr/*" costs a full ref
	// advertisement on every attempt.
	FetchRefspecs []string
	// CheckStaleness enables verifying, before applying, that each change's
	// canonical ref still points at the commit its URI names.
	CheckStaleness bool
	// AllowUnrelatedHistories lets a MERGE step integrate a change that shares
	// no ancestry with the target — importing one repository's history into
	// another. Off by default: the refusal it lifts is a real safeguard, since
	// without it a merge of the wrong object fails loudly instead of quietly
	// producing a nonsense result. Enable it on a queue that exists to perform
	// such an import.
	AllowUnrelatedHistories bool
	// Logger is the structured logger.
	Logger *zap.SugaredLogger
	// MetricsScope is the metrics scope for instrumentation.
	MetricsScope tally.Scope
	// Auth refreshes the credential the remote is reached with before every
	// command that contacts it. Nil when the remote needs none, or when its
	// credential does not expire.
	Auth Auth
}

// Auth keeps the credential git presents to the remote current.
//
// The merger never decides what a credential is, where it comes from, or how
// it reaches git — a deployment's wiring knows where the checkout keeps it and
// supplies an implementation bound to that. The merger only says when: Refresh
// runs immediately before every fetch, push and ls-remote, so an
// implementation backed by an expiring token renews it exactly when it is
// about to be used. It must therefore be cheap and idempotent.
//
// A Refresh error is returned as a plain error, so the consumer retries the
// request; it is never reported as a conflict or an invalid request.
type Auth interface {
	Refresh(ctx context.Context) error
}

// gitMerger implements merger.Merger by running `git` commands in a workspace.
type gitMerger struct {
	workspaces      gitworkspace.Factory
	repo            string
	remote          string
	target          string
	defaultStrategy mergestrategypb.Strategy
	maxPushAttempts int
	fetchRefspecs   []string
	checkStaleness  bool

	// allowUnrelatedHistories permits a MERGE across disjoint history graphs.
	allowUnrelatedHistories bool
	logger                  *zap.SugaredLogger
	metricsScope            tally.Scope
	auth                    Auth

	// mu serializes concurrent operations — the underlying checkout cannot be
	// safely shared between operations.
	mu sync.Mutex
	// ws is the workspace of the operation holding mu, nil between operations.
	ws gitworkspace.Workspace
}

// Verify gitMerger implements merger.Merger at compile time.
var _ merger.Merger = (*gitMerger)(nil)

// resolvedStep pairs a request step with its resolved (non-DEFAULT) strategy
// and the changes it names, already parsed.
type resolvedStep struct {
	step     *runwaymq.MergeStep
	strategy mergestrategypb.Strategy
	// refs holds one changeRef per URI of the step's change, in application
	// order. Resolution happens once, during validation, so the apply paths
	// work from parsed refs rather than re-parsing the URIs they came from.
	refs []changeRef
}

// NewMerger constructs a git-backed Merger running in the workspaces Params
// opens. The checkout must already exist and have the configured remote, and
// DefaultStrategy must be a concrete strategy.
func NewMerger(params Params) (merger.Merger, error) {
	if params.Workspaces == nil {
		return nil, errors.New("git workspace factory is required")
	}
	if !isConcreteStrategy(params.DefaultStrategy) {
		return nil, fmt.Errorf("default strategy must be concrete (REBASE, SQUASH_REBASE, MERGE, or PROMOTE), got %v", params.DefaultStrategy)
	}
	maxAttempts := params.MaxPushAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxPushAttempts
	}
	return &gitMerger{
		workspaces:      params.Workspaces,
		repo:            params.Repo,
		remote:          params.Remote,
		target:          params.Target,
		defaultStrategy: params.DefaultStrategy,
		maxPushAttempts: maxAttempts,
		fetchRefspecs:   params.FetchRefspecs,
		checkStaleness:  params.CheckStaleness,

		allowUnrelatedHistories: params.AllowUnrelatedHistories,
		logger:                  params.Logger.Named("git_merger"),
		metricsScope:            params.MetricsScope.SubScope("git_merger"),
		auth:                    params.Auth,
	}, nil
}

// CheckMergeability applies the request's steps as a dry run: it verifies each
// step applies cleanly without committing to the remote, and returns per-step
// results with empty Outputs.
func (m *gitMerger) CheckMergeability(ctx context.Context, req *runwaymq.MergeRequest) (*runwaymq.MergeResult, error) {
	return m.process(ctx, req, false)
}

// Merge applies the request's steps and commits the result to the remote,
// returning per-step Outputs (the revisions produced on the target).
func (m *gitMerger) Merge(ctx context.Context, req *runwaymq.MergeRequest) (*runwaymq.MergeResult, error) {
	return m.process(ctx, req, true)
}

// process is the shared entry point for both Merge and CheckMergeability. The
// commit flag selects whether the result is pushed to the remote (Merge) or
// applied locally and discarded (CheckMergeability).
func (m *gitMerger) process(ctx context.Context, req *runwaymq.MergeRequest, commit bool) (ret *runwaymq.MergeResult, retErr error) {
	opName := "check"
	if commit {
		opName = "merge"
	}
	op := coremetrics.Begin(m.metricsScope, opName, coremetrics.LongLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	steps, err := m.resolveAndValidate(req)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	ws, err := m.workspaces.For(ctx, m.repo)
	if err != nil {
		return nil, fmt.Errorf("open git workspace for %s: %w", m.repo, err)
	}
	m.ws = ws
	defer func() {
		m.ws = nil
		if err := ws.Close(); err != nil {
			m.logger.Warnw("closing git workspace failed", "repo", m.repo, "err", err)
		}
	}()

	// PROMOTE is exclusive: validated to be the entire request (one step).
	if steps[0].strategy == mergestrategypb.Strategy_PROMOTE {
		return m.promote(ctx, req, steps[0], commit)
	}
	return m.applyTransforming(ctx, req, steps, commit)
}

// resolveAndValidate normalizes DEFAULT strategies to the configured default,
// resolves every change URI once for the apply paths to work from, checks that
// the request's changes agree on a provider, and enforces the PROMOTE
// composition rule. All failures here are terminal (merger.ErrInvalidRequest):
// retrying never succeeds, so the controller publishes a FAILED result rather
// than nacking.
func (m *gitMerger) resolveAndValidate(req *runwaymq.MergeRequest) ([]resolvedStep, error) {
	if len(req.GetSteps()) == 0 {
		return nil, fmt.Errorf("%w: request has no steps", merger.ErrInvalidRequest)
	}

	resolved := make([]resolvedStep, 0, len(req.GetSteps()))
	var first providerCheck
	promoteSeen := false
	for _, step := range req.GetSteps() {
		strategy := step.GetStrategy()
		if strategy == mergestrategypb.Strategy_DEFAULT {
			strategy = m.defaultStrategy
		}
		if !isConcreteStrategy(strategy) {
			return nil, fmt.Errorf("%w: unsupported strategy %v", merger.ErrInvalidRequest, step.GetStrategy())
		}
		if strategy == mergestrategypb.Strategy_PROMOTE {
			promoteSeen = true
		}

		ch := step.GetChange()
		if ch == nil || len(ch.GetUris()) == 0 {
			return nil, fmt.Errorf("%w: step %q has no change URIs", merger.ErrInvalidRequest, step.GetStepId())
		}
		refs := make([]changeRef, 0, len(ch.GetUris()))
		for _, uri := range ch.GetUris() {
			ref, err := resolveChange(uri)
			if err != nil {
				return nil, err
			}
			if err := first.check(ref, step.GetStepId()); err != nil {
				return nil, err
			}
			refs = append(refs, ref)
		}
		resolved = append(resolved, resolvedStep{step: step, strategy: strategy, refs: refs})
	}

	// PROMOTE must be the entire request: one step, one change, one URI. A
	// pre-existing commit cannot descend from commits an earlier transforming
	// step produced, and PROMOTE pushes <sha>:target directly rather than
	// HEAD:target, so it cannot compose with any other step.
	if promoteSeen {
		if len(resolved) != 1 ||
			len(resolved[0].step.GetChange().GetUris()) != 1 {
			return nil, fmt.Errorf("%w: PROMOTE must be the entire request (one step, one change, one URI)", merger.ErrInvalidRequest)
		}
	}

	return resolved, nil
}

// providerCheck holds the provider the first change in a request established,
// and rejects any later change addressed through a different one.
//
// There is no sense in one merge being addressed through two providers, and
// SubmitQueue already refuses it within a single change. Catching it here costs
// nothing and keeps the apply paths from having to reason about a request whose
// changes were resolved by different parsers.
type providerCheck struct {
	provider string
	stepID   string
	set      bool
}

// check records the first change's provider and compares every later one to it.
func (o *providerCheck) check(ref changeRef, stepID string) error {
	if !o.set {
		o.provider, o.stepID, o.set = ref.Provider, stepID, true
		return nil
	}
	if ref.Provider != o.provider {
		return fmt.Errorf("%w: request mixes change providers: step %q uses %q, step %q uses %q",
			merger.ErrInvalidRequest, o.stepID, o.provider, stepID, ref.Provider)
	}
	return nil
}

// applyTransforming runs the reset/apply/push cycle for the transforming
// strategies (REBASE, SQUASH_REBASE, MERGE), retrying on remote contention when
// committing. For a dry run it applies the steps locally then discards them.
func (m *gitMerger) applyTransforming(ctx context.Context, req *runwaymq.MergeRequest, steps []resolvedStep, commit bool) (*runwaymq.MergeResult, error) {
	// Fetch and vet every change the request names before the first attempt, so
	// an unusable request fails without having touched the checkout. This sits
	// outside the retry loop deliberately: the refs are fixed for the whole
	// request, and re-checking them per attempt would re-query the remote to
	// learn what it already told us.
	refs := stepChangeRefs(steps)
	if err := m.ensureObjects(ctx, refs); err != nil {
		return nil, err
	}
	if err := m.checkStale(ctx, refs); err != nil {
		return nil, err
	}

	var lastErr error
	for attempt := 1; attempt <= m.maxPushAttempts; attempt++ {
		baseSHA, stepResults, err := m.tryApply(ctx, steps, commit)
		if err == nil {
			if !commit {
				// Discard the local commits the dry run created so the checkout
				// is clean for the next operation, and report empty Outputs.
				if derr := m.resetToRemote(ctx); derr != nil {
					return nil, fmt.Errorf("discard after dry-run: %w", derr)
				}
				stripOutputs(stepResults)
			}
			m.logger.Debugw("merge complete", "id", req.GetId(), "target", m.target, "commit", commit)
			return successResult(req, stepResults), nil
		}

		// A conflict is terminal — no retry. Discard any partial dry-run state.
		if errors.Is(err, merger.ErrConflict) {
			if !commit {
				_ = m.resetToRemote(ctx)
			}
			return nil, err
		}

		// Only a push failure caused by the remote tip moving under us (between
		// reset and push) is worth retrying; everything else is fatal. baseSHA
		// is empty when the failure happened before reset captured a base.
		if !commit || baseSHA == "" {
			return nil, err
		}
		currentSHA, refetchErr := m.refetchTipSHA(ctx)
		if refetchErr != nil {
			return nil, fmt.Errorf("refetch after push failure failed: %v (original push error: %w)", refetchErr, err)
		}
		if currentSHA == baseSHA {
			return nil, err
		}

		coremetrics.NamedCounter(m.metricsScope, "merge", "stale_base_retries", 1)
		m.logger.Warnw("remote tip moved during merge, retrying",
			"attempt", attempt,
			"max_attempts", m.maxPushAttempts,
			"base_sha", baseSHA,
			"current_sha", currentSHA,
			"err", err,
		)
		lastErr = err
	}

	coremetrics.NamedCounter(m.metricsScope, "merge", "stale_base_giveup", 1)
	return nil, fmt.Errorf("exceeded %d merge attempts due to remote contention: %w", m.maxPushAttempts, lastErr)
}

// tryApply runs one full reset+apply(+push) cycle. The returned baseSHA is the
// SHA the cycle was based on (set as soon as resetToRemote completes) so the
// caller can distinguish concurrent-push contention from other failures.
func (m *gitMerger) tryApply(ctx context.Context, steps []resolvedStep, commit bool) (string, []*runwaymq.StepResult, error) {
	if err := m.resetToRemote(ctx); err != nil {
		coremetrics.NamedCounter(m.metricsScope, "merge", "reset_errors", 1)
		return "", nil, err
	}
	baseSHA, err := m.headSHA(ctx)
	if err != nil {
		return "", nil, err
	}

	stepResults, err := m.applySteps(ctx, steps)
	if err != nil {
		// The failing apply function aborts its own in-progress git operation;
		// the next attempt starts with resetToRemote regardless.
		return baseSHA, nil, err
	}

	if commit {
		if err := m.push(ctx); err != nil {
			coremetrics.NamedCounter(m.metricsScope, "merge", "git_push_errors", 1)
			return baseSHA, nil, err
		}
	}
	return baseSHA, stepResults, nil
}

// applied is what one step produced: the commits created on the target, in
// application order.
type applied struct {
	outputs []*runwaymq.StepOutput
}

// applySteps dispatches each step by its resolved strategy, in order, building
// up local HEAD and collecting one StepResult per step.
func (m *gitMerger) applySteps(ctx context.Context, steps []resolvedStep) ([]*runwaymq.StepResult, error) {
	results := make([]*runwaymq.StepResult, 0, len(steps))
	for _, rs := range steps {
		var (
			out applied
			err error
		)
		switch rs.strategy {
		case mergestrategypb.Strategy_REBASE:
			out, err = m.applyRebase(ctx, rs)
		case mergestrategypb.Strategy_SQUASH_REBASE:
			out, err = m.applySquashRebase(ctx, rs)
		case mergestrategypb.Strategy_MERGE:
			out, err = m.applyMerge(ctx, rs)
		default:
			// resolveAndValidate rejects anything else; defensive.
			return nil, fmt.Errorf("%w: unsupported strategy %v", merger.ErrInvalidRequest, rs.strategy)
		}
		if err != nil {
			return nil, err
		}
		results = append(results, &runwaymq.StepResult{StepId: rs.step.GetStepId(), Outputs: out.outputs})
	}
	return results, nil
}

// applyRebase cherry-picks the head SHA of every URI of every change in the
// step, in order, returning one StepOutput per newly-created commit.
func (m *gitMerger) applyRebase(ctx context.Context, rs resolvedStep) (applied, error) {
	picked, err := m.pickStepChanges(ctx, rs)
	if err != nil {
		return applied{}, err
	}
	return applied{outputs: toOutputs(picked)}, nil
}

// applySquashRebase collapses each change in the step into a single commit.
//
// The squash unit is the change, not the step: a change is one pull request,
// and squashing it is what "squash the PR" means. A step whose change carries
// several URIs is a stack of pull requests, and collapsing those into one
// commit would erase the per-PR boundary the stack exists to express. So each
// URI is picked as its own range and squashed on its own, in order, yielding
// one commit — and one output — per change that had anything to contribute.
func (m *gitMerger) applySquashRebase(ctx context.Context, rs resolvedStep) (applied, error) {
	var out applied
	for _, ref := range rs.refs {
		sha, squashed, err := m.squashChange(ctx, rs.step, ref)
		if err != nil {
			return applied{}, err
		}
		if squashed {
			out.outputs = append(out.outputs, &runwaymq.StepOutput{Id: sha})
		}
	}
	return out, nil
}

// squashChange replays one change and collapses whatever it produced into a
// single commit, reporting squashed=false when it produced nothing worth
// keeping.
//
// Two cases produce nothing. A change already present on the target creates no
// commits at all. A change that does create commits whose net tree matches the
// base — its effect was already there, spread differently — would squash to an
// empty commit, so the intermediates are dropped instead. Both keep redelivery
// idempotent.
func (m *gitMerger) squashChange(ctx context.Context, step *runwaymq.MergeStep, ref changeRef) (string, bool, error) {
	preSHA, err := m.headSHA(ctx)
	if err != nil {
		return "", false, err
	}

	created, err := m.pickRange(ctx, ref)
	if err != nil {
		return "", false, err
	}
	if len(created) == 0 {
		return "", false, nil
	}

	preTree, err := m.commitTreeSHA(ctx, preSHA)
	if err != nil {
		return "", false, err
	}
	postTree, err := m.commitTreeSHA(ctx, "HEAD")
	if err != nil {
		return "", false, err
	}
	if preTree == postTree {
		if _, err := m.run(ctx, "reset", "--hard", preSHA); err != nil {
			return "", false, fmt.Errorf("git reset --hard %s after empty squash: %w", preSHA, err)
		}
		return "", false, nil
	}

	if _, err := m.run(ctx, "reset", "--soft", preSHA); err != nil {
		return "", false, fmt.Errorf("git reset --soft %s: %w", preSHA, err)
	}
	// The squash is a new commit, so it carries no authorship of its own.
	// Credit it to the change's own author rather than to the merger.
	author, err := m.commitAuthor(ctx, ref.SHA)
	if err != nil {
		return "", false, err
	}
	if _, err := m.run(ctx, append([]string{"commit", "-m", squashMessage(step, ref)}, author.args()...)...); err != nil {
		return "", false, fmt.Errorf("git commit (squash): %w", err)
	}
	sha, err := m.headSHA(ctx)
	if err != nil {
		return "", false, err
	}
	return sha, true, nil
}

// applyMerge creates a --no-ff merge commit for every change in the step,
// keeping the change's original commits reachable through second-parent
// history — the property that distinguishes MERGE from the picking strategies,
// which rewrite those commits. A change already contained in HEAD produces no
// output, which is what makes redelivery idempotent.
func (m *gitMerger) applyMerge(ctx context.Context, rs resolvedStep) (applied, error) {
	var out applied
	for _, ref := range rs.refs {
		contained, err := m.isAncestor(ctx, ref.SHA, "HEAD")
		if err != nil {
			return applied{}, err
		}
		if contained {
			continue
		}

		args := []string{"merge", "--no-ff", "--no-commit"}
		if m.allowUnrelatedHistories {
			args = append(args, "--allow-unrelated-histories")
		}
		o, err := m.runCombined(ctx, append(args, ref.SHA)...)
		if err != nil {
			// Read the index before aborting clears it; a non-zero exit alone
			// does not establish that anything collided.
			conflicted := m.unmergedPaths(ctx)
			_, _ = m.run(ctx, "merge", "--abort")
			return applied{}, m.classifyMergeFailure(ref, o, conflicted, err)
		}
		// The merge commit is minted by the merger, so it would otherwise be
		// authored by the service. git merge takes no --author, so the merge
		// stops short of committing and the commit credits the change's author;
		// the change's own commits keep theirs through the second parent.
		author, err := m.commitAuthor(ctx, ref.SHA)
		if err != nil {
			_, _ = m.run(ctx, "merge", "--abort")
			return applied{}, err
		}
		if _, err := m.run(ctx, append([]string{"commit", "--no-edit"}, author.args()...)...); err != nil {
			_, _ = m.run(ctx, "merge", "--abort")
			return applied{}, fmt.Errorf("git commit (merge %s): %w", ref.SHA, err)
		}
		mergeSHA, err := m.headSHA(ctx)
		if err != nil {
			return applied{}, err
		}
		out.outputs = append(out.outputs, &runwaymq.StepOutput{Id: mergeSHA})
	}
	return out, nil
}

// promote fast-forwards the target to an already-existing commit. It is only
// reachable for a validated single-step/single-change/single-URI request.
func (m *gitMerger) promote(ctx context.Context, req *runwaymq.MergeRequest, rs resolvedStep, commit bool) (*runwaymq.MergeResult, error) {
	// Validated to be one step with one change of one URI, so the request names
	// exactly one commit.
	ref := rs.refs[0]
	sha := ref.SHA

	// PROMOTE does not go through tryApply, so it performs the same availability
	// and freshness checks itself. Without them a commit the remote cannot
	// supply turns every containment query into a plain error, which the
	// consumer retries forever instead of reporting. They sit outside the retry
	// loop because the commit under promotion is fixed for the whole request —
	// only the target tip moves between attempts.
	if err := m.ensureObjects(ctx, []changeRef{ref}); err != nil {
		return nil, err
	}
	if err := m.checkStale(ctx, []changeRef{ref}); err != nil {
		return nil, err
	}

	var lastErr error
	for attempt := 1; attempt <= m.maxPushAttempts; attempt++ {
		if err := m.resetToRemote(ctx); err != nil {
			return nil, err
		}
		tip, err := m.headSHA(ctx)
		if err != nil {
			return nil, err
		}

		// Idempotent: the commit is already the tip or contained in it.
		if sha == tip {
			return promoteResult(req, rs, sha, commit), nil
		}
		contained, err := m.isAncestor(ctx, sha, tip)
		if err != nil {
			return nil, err
		}
		if contained {
			return promoteResult(req, rs, sha, commit), nil
		}

		// Only a true fast-forward is allowed; divergence is terminal. It is not a
		// conflict: the target moved, and the change may still apply to it.
		fastForward, err := m.isAncestor(ctx, tip, sha)
		if err != nil {
			return nil, err
		}
		if !fastForward {
			return nil, fmt.Errorf("%w: promote target %s is not a fast-forward of %s", merger.ErrRejected, sha, tip)
		}

		if !commit {
			return promoteResult(req, rs, sha, commit), nil
		}

		refspec := sha + ":refs/heads/" + m.target
		if _, err := m.runRemote(ctx, "push", m.remote, refspec); err != nil {
			// The target may have moved under us; re-fetch and re-classify.
			coremetrics.NamedCounter(m.metricsScope, "promote", "push_retries", 1)
			m.logger.Warnw("promote push failed, re-classifying",
				"attempt", attempt, "max_attempts", m.maxPushAttempts, "err", err)
			lastErr = err
			continue
		}
		return promoteResult(req, rs, sha, commit), nil
	}
	coremetrics.NamedCounter(m.metricsScope, "promote", "giveup", 1)
	return nil, fmt.Errorf("exceeded %d promote attempts due to remote contention: %w", m.maxPushAttempts, lastErr)
}

// classifyMergeFailure distinguishes invalid requests and content conflicts
// from Git infrastructure failures. A non-conflict preserves its command error
// so the service error processor can classify the diagnostic.
func (m *gitMerger) classifyMergeFailure(ref changeRef, out []byte, conflicted []string, cause error) error {
	detail := strings.TrimSpace(string(out))
	if strings.Contains(detail, "refusing to merge unrelated histories") {
		coremetrics.NamedCounter(m.metricsScope, "merge", "unrelated_histories", 1)
		return fmt.Errorf("%w: %s shares no history with the merge target; integrating an imported history requires the merger to allow unrelated histories",
			merger.ErrInvalidRequest, ref.Label)
	}
	if len(conflicted) == 0 {
		coremetrics.NamedCounter(m.metricsScope, "merge", "merge_errors", 1)
		return fmt.Errorf("git merge %s: %w", ref.SHA, cause)
	}
	coremetrics.NamedCounter(m.metricsScope, "merge", "merge_conflicts", 1)
	return &merger.ConflictError{Files: conflicted, Err: fmt.Errorf("%w: git merge %s: %s", merger.ErrConflict, ref.SHA, detail)}
}

// pickStepChanges applies every change in the step, in order, returning the
// SHAs of the commits created on the target (empty for a change whose content
// was already present).
func (m *gitMerger) pickStepChanges(ctx context.Context, rs resolvedStep) ([]string, error) {
	var picked []string
	for _, ref := range rs.refs {
		created, err := m.pickRange(ctx, ref)
		if err != nil {
			return nil, err
		}
		picked = append(picked, created...)
	}
	return picked, nil
}

// pickRange replays every commit the change introduces, not just its head.
//
// A change URI pins a pull request to its head commit, and a pull request is
// routinely more than one commit. Cherry-picking the head alone applies only
// that commit's diff against its own parent, which either conflicts against
// context the earlier commits would have established, or — worse, when the
// commits touch different files — succeeds while silently dropping everything
// before the head. The unit to replay is therefore the range from the change's
// merge base with the target up to its head.
func (m *gitMerger) pickRange(ctx context.Context, ref changeRef) ([]string, error) {
	base, err := m.mergeBase(ctx, "HEAD", ref.SHA)
	if err != nil {
		return nil, err
	}
	if base == "" {
		// No common ancestor: there is no range to compute, and replaying an
		// imported history commit-by-commit would rewrite every SHA in it,
		// which is the opposite of what such a request wants.
		return nil, fmt.Errorf("%w: change %s shares no history with the merge target; use the MERGE strategy to integrate an unrelated history",
			merger.ErrInvalidRequest, ref.Label)
	}

	// A change wholly contained in the target has an empty range — its merge
	// base with HEAD is its own head. That is the already-landed case, and it
	// is a no-op rather than an error.
	pending, err := m.revList(ctx, base, ref.SHA)
	if err != nil {
		return nil, err
	}
	if len(pending) == 0 {
		return nil, nil
	}

	preSHA, err := m.headSHA(ctx)
	if err != nil {
		return nil, err
	}
	if err := m.cherryPickRange(ctx, base, ref.SHA); err != nil {
		return nil, err
	}
	return m.revList(ctx, preSHA, "HEAD")
}

// cherryPickRange cherry-picks base..head, resuming past commits git declines
// to apply because they would be empty.
//
// A multi-commit range runs through git's sequencer, which changes the control
// flow versus a single pick: the operation stops on the offending commit and
// --skip advances to the next one rather than ending the operation. Two kinds
// of commit stop it harmlessly — one whose content is already on the target
// (the change was partially landed) and one that was empty to begin with — and
// both should be skipped rather than treated as failures. Anything else ends
// the attempt, and the in-progress pick is aborted so the checkout stays
// usable for the next request.
func (m *gitMerger) cherryPickRange(ctx context.Context, base, head string) error {
	out, err := m.runCombined(ctx, "cherry-pick", base+".."+head)
	for err != nil {
		if isRedundantCherryPick(out) {
			out, err = m.runCombined(ctx, "cherry-pick", "--skip")
			continue
		}
		// Ask the index what happened before aborting clears it. A non-zero
		// exit alone does not establish a conflict; without unmerged paths,
		// preserve the command error for infrastructure classification.
		conflicted := m.unmergedPaths(ctx)
		_, _ = m.run(ctx, "cherry-pick", "--abort")
		detail := strings.TrimSpace(string(out))
		if len(conflicted) == 0 {
			coremetrics.NamedCounter(m.metricsScope, "merge", "cherry_pick_errors", 1)
			return fmt.Errorf("git cherry-pick %s..%s: %w", base, head, err)
		}
		coremetrics.NamedCounter(m.metricsScope, "merge", "cherry_pick_conflicts", 1)
		return &merger.ConflictError{Files: conflicted, Err: fmt.Errorf("%w: git cherry-pick %s..%s: %s", merger.ErrConflict, base, head, detail)}
	}
	return nil
}

// unmergedPaths returns the paths the index holds as conflicted, if any. That is
// what separates a genuine content conflict from any other reason a git
// invocation exited non-zero, and it has to be read before the operation is
// aborted, since aborting clears the index.
func (m *gitMerger) unmergedPaths(ctx context.Context) []string {
	out, err := m.run(ctx, "ls-files", "--unmerged")
	if err != nil {
		return nil
	}
	return parseUnmergedPaths(out)
}

// parseUnmergedPaths reads `git ls-files --unmerged` output, one
// "<mode> <object> <stage>\t<path>" line per conflicted stage, into the sorted,
// distinct paths.
func parseUnmergedPaths(out []byte) []string {
	seen := map[string]struct{}{}
	var paths []string
	for _, line := range strings.Split(string(out), "\n") {
		_, path, ok := strings.Cut(line, "\t")
		if !ok || path == "" {
			continue
		}
		if _, dup := seen[path]; dup {
			continue
		}
		seen[path] = struct{}{}
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}

// mergeBase returns the best common ancestor of two commits, or "" when they
// share no history. git exits 1 for the latter, which is an answer rather than
// a failure.
func (m *gitMerger) mergeBase(ctx context.Context, a, b string) (string, error) {
	cmd, out, err := m.execGit("merge-base", a, b)
	if err != nil {
		return "", err
	}
	switch out.ExitCode {
	case 0:
		return strings.TrimSpace(out.Stdout), nil
	case 1:
		return "", nil
	}
	return "", fmt.Errorf("git merge-base %s %s: %w", a, b, gitworkspace.CommandFailure(ctx, cmd, out))
}

// revList lists the commits reachable from `to` but not from `from`, oldest
// first. The commits an apply produced are derived from the checkout this way
// rather than tracked per-invocation, which stays correct when the sequencer
// drops some of them.
func (m *gitMerger) revList(ctx context.Context, from, to string) ([]string, error) {
	out, err := m.run(ctx, "rev-list", "--reverse", from+".."+to)
	if err != nil {
		return nil, fmt.Errorf("git rev-list %s..%s: %w", from, to, err)
	}
	return strings.Fields(string(out)), nil
}

// resetToRemote fetches the configured remote and hard-resets the checkout's
// HEAD to refs/remotes/<remote>/<target>, producing a clean working tree pinned
// to the latest remote tip.
func (m *gitMerger) resetToRemote(ctx context.Context) error {
	if _, err := m.runRemote(ctx, "fetch", m.remote); err != nil {
		return fmt.Errorf("git fetch %s: %w", m.remote, err)
	}
	// Deployment-supplied refspecs, for a server that refuses a fetch for an
	// unadvertised object and so cannot satisfy the by-SHA fetch in
	// ensureObject. Normally empty.
	for _, refspec := range m.fetchRefspecs {
		if _, err := m.runRemote(ctx, "fetch", m.remote, refspec); err != nil {
			return fmt.Errorf("git fetch %s %s: %w", m.remote, refspec, err)
		}
	}
	remoteRef := m.remote + "/" + m.target
	if _, err := m.run(ctx, "reset", "--hard", remoteRef); err != nil {
		return fmt.Errorf("git reset --hard %s: %w", remoteRef, err)
	}
	if _, err := m.run(ctx, "clean", "-fdx"); err != nil {
		return fmt.Errorf("git clean: %w", err)
	}
	return nil
}

// headSHA returns the SHA at HEAD in the local checkout.
func (m *gitMerger) headSHA(ctx context.Context) (string, error) {
	out, err := m.run(ctx, "rev-parse", "HEAD")
	if err != nil {
		return "", fmt.Errorf("git rev-parse HEAD: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// refetchTipSHA fetches the remote and returns the current SHA at
// refs/remotes/<remote>/<target>. Used after a push failure to detect whether
// the remote tip moved under us.
func (m *gitMerger) refetchTipSHA(ctx context.Context) (string, error) {
	if _, err := m.runRemote(ctx, "fetch", m.remote); err != nil {
		return "", fmt.Errorf("git fetch %s: %w", m.remote, err)
	}
	remoteRef := m.remote + "/" + m.target
	out, err := m.run(ctx, "rev-parse", remoteRef)
	if err != nil {
		return "", fmt.Errorf("git rev-parse %s: %w", remoteRef, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// isAncestor reports whether ancestor is an ancestor of (or equal to)
// descendant. `git merge-base --is-ancestor` exits 0 for true, 1 for false;
// any other exit is a real error.
func (m *gitMerger) isAncestor(ctx context.Context, ancestor, descendant string) (bool, error) {
	cmd, out, err := m.execGit("merge-base", "--is-ancestor", ancestor, descendant)
	if err != nil {
		return false, err
	}
	switch out.ExitCode {
	case 0:
		return true, nil
	case 1:
		return false, nil
	}
	return false, fmt.Errorf("git merge-base --is-ancestor %s %s: %w",
		ancestor, descendant, gitworkspace.CommandFailure(ctx, cmd, out))
}

// commitTreeSHA returns the tree SHA recorded in the commit object at ref.
func (m *gitMerger) commitTreeSHA(ctx context.Context, ref string) (string, error) {
	out, err := m.run(ctx, "rev-parse", ref+"^{tree}")
	if err != nil {
		return "", fmt.Errorf("git rev-parse %s^{tree}: %w", ref, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// push pushes the current HEAD to refs/heads/<target> on the remote.
func (m *gitMerger) push(ctx context.Context) error {
	refspec := "HEAD:refs/heads/" + m.target
	if _, err := m.runRemote(ctx, "push", m.remote, refspec); err != nil {
		return fmt.Errorf("git push %s %s: %w", m.remote, refspec, err)
	}
	return nil
}

// execGit runs one git command in the operation's workspace. A non-zero exit
// is reported in the Output; the error is reserved for not running it at all.
func (m *gitMerger) execGit(args ...string) (gitworkspace.Command, gitworkspace.Output, error) {
	cmd := gitworkspace.Command{Alias: args[0], Bin: "git", Args: args}
	outs, err := m.ws.Exec([]gitworkspace.Command{cmd})
	if err != nil {
		return cmd, gitworkspace.Output{}, fmt.Errorf("git %s: %w", args[0], err)
	}
	return cmd, outs[0], nil
}

// run executes a git command and returns its stdout. A non-zero exit is an
// error carrying the command's diagnostics for classification.
func (m *gitMerger) run(ctx context.Context, args ...string) ([]byte, error) {
	cmd, out, err := m.execGit(args...)
	if err != nil {
		return nil, err
	}
	if out.ExitCode != 0 {
		return nil, gitworkspace.CommandFailure(ctx, cmd, out)
	}
	return []byte(out.Stdout), nil
}

// runRemote is like run, for a command that contacts the remote: it refreshes
// the credential first, so the command never runs on an expired one.
func (m *gitMerger) runRemote(ctx context.Context, args ...string) ([]byte, error) {
	if m.auth != nil {
		if err := m.auth.Refresh(ctx); err != nil {
			return nil, fmt.Errorf("refresh credential before git %s: %w", args[0], err)
		}
	}
	return m.run(ctx, args...)
}

// runCombined is like run but returns stdout and stderr together, on success
// and on failure, for callers that inspect git's diagnostics.
func (m *gitMerger) runCombined(ctx context.Context, args ...string) ([]byte, error) {
	cmd, out, err := m.execGit(args...)
	if err != nil {
		return nil, err
	}
	combined := []byte(out.Stdout + out.Stderr)
	if out.ExitCode != 0 {
		return combined, gitworkspace.CommandFailure(ctx, cmd, out)
	}
	return combined, nil
}

// isConcreteStrategy reports whether s names a concrete integration strategy
// (i.e. not DEFAULT and not an unknown value).
func isConcreteStrategy(s mergestrategypb.Strategy) bool {
	switch s {
	case mergestrategypb.Strategy_REBASE,
		mergestrategypb.Strategy_SQUASH_REBASE,
		mergestrategypb.Strategy_MERGE,
		mergestrategypb.Strategy_PROMOTE:
		return true
	default:
		return false
	}
}

// isRedundantCherryPick reports whether git's cherry-pick output indicates the
// pick was rejected because the change is already present on target.
func isRedundantCherryPick(out []byte) bool {
	s := string(out)
	return strings.Contains(s, "previous cherry-pick is now empty") ||
		strings.Contains(s, "nothing to commit")
}

// squashMessage synthesizes a commit message for one squashed change. The wire
// carries no upstream commit message, so the change is named by its provider
// label — which is why this goes through the resolver rather than one
// provider's fields, so a non-GitHub change is named too instead of being
// silently omitted.
func squashMessage(step *runwaymq.MergeStep, ref changeRef) string {
	if step.GetStepId() != "" {
		return fmt.Sprintf("squash: %s (%s)", step.GetStepId(), ref.Label)
	}
	return fmt.Sprintf("squash: %s", ref.Label)
}

// toOutputs wraps commit SHAs as StepOutputs in order.
func toOutputs(shas []string) []*runwaymq.StepOutput {
	if len(shas) == 0 {
		return nil
	}
	outputs := make([]*runwaymq.StepOutput, 0, len(shas))
	for _, sha := range shas {
		outputs = append(outputs, &runwaymq.StepOutput{Id: sha})
	}
	return outputs
}

// stripOutputs clears the Outputs of every step result — used for a dry-run
// check, which reports mergeability only.
func stripOutputs(steps []*runwaymq.StepResult) {
	for _, s := range steps {
		s.Outputs = nil
	}
}

// successResult builds a SUCCEEDED MergeResult echoing the request id.
func successResult(req *runwaymq.MergeRequest, steps []*runwaymq.StepResult) *runwaymq.MergeResult {
	return &runwaymq.MergeResult{
		Id:      req.GetId(),
		Outcome: runwaypb.Outcome_SUCCEEDED,
		Steps:   steps,
	}
}

// promoteResult builds a SUCCEEDED MergeResult for a promote. A committing
// promote reports the promoted SHA as the step's single output; a dry-run check
// reports no output.
func promoteResult(req *runwaymq.MergeRequest, rs resolvedStep, sha string, commit bool) *runwaymq.MergeResult {
	var outputs []*runwaymq.StepOutput
	if commit {
		outputs = []*runwaymq.StepOutput{{Id: sha}}
	}
	return &runwaymq.MergeResult{
		Id:      req.GetId(),
		Outcome: runwaypb.Outcome_SUCCEEDED,
		Steps:   []*runwaymq.StepResult{{StepId: rs.step.GetStepId(), Outputs: outputs}},
	}
}
