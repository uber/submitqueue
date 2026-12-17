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

package main

import (
	"fmt"
	"maps"
	"math"
	"os"
	"time"

	yamlv3 "gopkg.in/yaml.v3"

	"github.com/uber/submitqueue/service/githubauth"
	"github.com/uber/submitqueue/submitqueue/extension/conflict/tango/tangoclient"
)

// Change provider types selectable from configuration.
const (
	changeProviderTypeFake        = "fake"
	changeProviderTypeGit         = "git"
	changeProviderTypeGitHub      = "github"
	changeProviderTypePhabricator = "phabricator"
	changeProviderTypeRouting     = "routing"
)

// Build runner types selectable from configuration.
const (
	buildRunnerTypeFake          = "fake"
	buildRunnerTypeGitHubActions = "githubactions"
	buildRunnerTypeBuildkite     = "buildkite"
)

// Validator types selectable from configuration.
const (
	validatorTypeFake   = "fake"
	validatorTypeGitHub = "github"
)

// Conflict analyzer types selectable from configuration.
const (
	analyzerTypeAll         = "all"
	analyzerTypeNone        = "none"
	analyzerTypePathOverlap = "pathoverlap"
	analyzerTypeTango       = "tango"
)

// Granularities a pathoverlap analyzer compares paths at.
const (
	pathOverlapByFile      = "file"
	pathOverlapByDirectory = "directory"
)

// Scorer types selectable from configuration.
const (
	scorerTypeEvidence  = "evidence"
	scorerTypeHeuristic = "heuristic"
	scorerTypeComposite = "composite"
)

// maxBucket is the open upper bound of a size bucket, and defaultFlatScore the
// score a queue with no stated opinion gives every batch.
const (
	maxBucket        = 1<<31 - 1
	defaultFlatScore = 0.5
)

// Ways a composite scorer combines its components.
const combineAvg = "avg"

// Evidence an evidence scorer prices, as named in configuration. The set is
// closed: a factor under any other name would be applied to nothing and never
// noticed.
const (
	factorPathPassed = "pathPassed"
	factorPathFailed = "pathFailed"
	factorLanding    = "landing"
	factorCancelling = "cancelling"
)

// neutralFactor leaves the scorer's price untouched.
const neutralFactor = 1.0

// defaultBuildBudget is how many builds a queue may have occupying CI at once
// when it states no budget of its own. Four is enough for speculation to be
// visible — a queue that can only build one path never speculates — while
// staying well inside what a modest CI pool absorbs.
const defaultBuildBudget = 4

// Defaults for the provider integrations, matching each vendor's convention.
const (
	// defaultGitRemote and defaultGitTokenUser match git's own convention and
	// the username a forge expects a token to be presented under.
	defaultGitRemote      = "origin"
	defaultGitTokenUser   = "x-access-token"
	defaultGitHubTokenEnv = "GITHUB_TOKEN"
	defaultGitHubBaseURL  = "https://api.github.com"
	defaultGitHubHost     = "github.com"
	defaultPhabTokenEnv   = "PHAB_API_TOKEN"
	defaultHTTPTimeout    = 30 * time.Second
)

// profilesConfig selects, per queue, which implementation of each extension the
// orchestrator wires.
//
// It carries no secret: every integration names the *environment variable*
// holding its credential, so the file stays committable and a deployment
// rotates a token without editing it. `type` is an open string rather than a
// closed set in the schema, so supporting a new provider is a new value here and
// a new implementation behind it — not a change to the shape of this file.
type profilesConfig struct {
	// Tango is the process-level setup shared by every queue that uses the
	// tango analyzer. It is required only when one does.
	Tango tangoConfig `yaml:"tango"`
	// Defaults applies to any queue without an override for a given extension.
	Defaults queueProfileConfig `yaml:"defaults"`
	// Queues holds per-queue overrides.
	Queues []namedQueueProfileConfig `yaml:"queues"`
}

// tangoConfig is how this process reaches Tango and how much memory the
// signature cache may use.
type tangoConfig struct {
	// Address is the host:port of the Tango service's gRPC inbound.
	Address string `yaml:"address"`
	// SignatureCacheBytes bounds the in-memory signature cache shared by every
	// queue. It has no default, because a zero budget would silently cache
	// nothing.
	SignatureCacheBytes int64 `yaml:"signatureCacheBytes"`
}

// namedQueueProfileConfig is one queue's overrides. Each extension is
// independently optional: an absent block inherits that one extension from the
// defaults, so a queue that differs only in its analyzer says only that.
type namedQueueProfileConfig struct {
	Name           string                `yaml:"name"`
	ChangeProvider *changeProviderConfig `yaml:"changeProvider"`
	Validator      *validatorConfig      `yaml:"validator"`
	BuildRunner    *buildRunnerConfig    `yaml:"buildRunner"`
	Analyzer       *analyzerConfig       `yaml:"analyzer"`
	Scorer         *scorerConfig         `yaml:"scorer"`
	Speculator     *speculatorConfig     `yaml:"speculator"`
}

// queueProfileConfig is the full set of extensions a queue resolves to.
type queueProfileConfig struct {
	ChangeProvider changeProviderConfig `yaml:"changeProvider"`
	Validator      validatorConfig      `yaml:"validator"`
	BuildRunner    buildRunnerConfig    `yaml:"buildRunner"`
	Analyzer       analyzerConfig       `yaml:"analyzer"`
	Scorer         scorerConfig         `yaml:"scorer"`
	Speculator     speculatorConfig     `yaml:"speculator"`
}

// changeProviderConfig selects how change metadata is fetched. The github and
// phabricator blocks are shared by the single-provider types and by routing, which
// dispatches between them on the change URI's scheme.
type changeProviderConfig struct {
	Type        string                `yaml:"type"`
	Git         *gitProviderConfig    `yaml:"git"`
	GitHub      *githubProviderConfig `yaml:"github"`
	Phabricator *phabProviderConfig   `yaml:"phabricator"`
}

// gitProviderConfig configures the git change provider, which derives change
// metadata from a repository rather than asking a service for it.
//
// It mirrors Runway's merger block deliberately: each service keeps its own
// copy of a queue's repository and says for itself where that copy fetches
// from, so the two are configured independently even when they name the same
// remote.
type gitProviderConfig struct {
	// RemoteURL is where this service's copy fetches from. A URL or a local
	// path; a bind-mounted bare repository and a remote host differ only here.
	RemoteURL string `yaml:"remoteUrl"`
	// Remote is the name the copy records RemoteURL under.
	Remote string `yaml:"remote"`
	// Target is the branch a change's first commit is measured against.
	Target string `yaml:"target"`
	// RepoPath is where this service keeps its copy. It belongs to this service
	// alone — another service reading the same remote keeps its own.
	RepoPath string `yaml:"repoPath"`
	// TokenEnv names the environment variable holding a credential for an
	// http(s) remote. Empty means the remote needs none, which is the case for a
	// local path and for SSH served by the host's own configuration.
	TokenEnv string `yaml:"tokenEnv"`
	// TokenUser is the username the credential is presented under.
	TokenUser string `yaml:"tokenUser"`
	// GitHubApp authenticates as a GitHub App installation instead of with
	// the token TokenEnv names, for a remote hosted on GitHub. Its
	// installation tokens expire within the hour and are minted again before
	// each fetch that needs one. Mutually exclusive with TokenEnv.
	GitHubApp *githubauth.AppConfig `yaml:"githubApp"`
}

// githubProviderConfig configures the GitHub change provider.
type githubProviderConfig struct {
	// TokenEnv names the environment variable holding the API token. Defaults
	// to GITHUB_TOKEN unless GitHubApp is set.
	TokenEnv string `yaml:"tokenEnv"`
	// GitHubApp authenticates as a GitHub App installation instead of with a
	// token. Mutually exclusive with TokenEnv.
	GitHubApp *githubauth.AppConfig `yaml:"githubApp"`
	// BaseURL is the GitHub API root, for GitHub Enterprise.
	BaseURL string `yaml:"baseUrl"`
	// Timeout bounds each API call, as a Go duration ("30s").
	Timeout string `yaml:"timeout"`
}

// phabProviderConfig configures the Phabricator change provider.
type phabProviderConfig struct {
	TokenEnv string `yaml:"tokenEnv"`
	// Endpoint is the Conduit API root.
	Endpoint string `yaml:"endpoint"`
	Timeout  string `yaml:"timeout"`
}

// validatorConfig selects the custom validation a request passes before it is
// batched.
type validatorConfig struct {
	Type string `yaml:"type"`
	// TokenEnv names the environment variable holding the API token (github only).
	TokenEnv string `yaml:"tokenEnv"`
	// GitHubApp authenticates as a GitHub App installation instead of with a
	// token (github only). Mutually exclusive with TokenEnv.
	GitHubApp *githubauth.AppConfig `yaml:"githubApp"`
	// BaseURL is the GitHub API root, for GitHub Enterprise (github only).
	BaseURL string `yaml:"baseUrl"`
	// Host is the GitHub instance change URIs must name (github only).
	Host    string `yaml:"host"`
	Timeout string `yaml:"timeout"`
}

// buildRunnerConfig selects how a batch's build is triggered and polled.
type buildRunnerConfig struct {
	Type string `yaml:"type"`
	// TokenEnv names the environment variable holding the API token.
	TokenEnv string `yaml:"tokenEnv"`
	// GitHubApp authenticates as a GitHub App installation instead of with a
	// token (githubactions only). Mutually exclusive with TokenEnv.
	GitHubApp *githubauth.AppConfig `yaml:"githubApp"`
	// BaseURL is the API root. For githubactions it defaults to the public
	// GitHub API; for buildkite it is the pipeline's builds endpoint and is
	// required, since a Buildkite client is bound to one pipeline by its URL.
	BaseURL string `yaml:"baseUrl"`
	Timeout string `yaml:"timeout"`
	// Owner, Repo, and Workflow identify the workflow to dispatch
	// (githubactions only). Ref is the branch the workflow is read from.
	Owner    string `yaml:"owner"`
	Repo     string `yaml:"repo"`
	Workflow string `yaml:"workflow"`
	Ref      string `yaml:"ref"`
	// ExtraInputs are passed to every dispatch alongside the reserved sq_*
	// inputs (githubactions only).
	ExtraInputs map[string]string `yaml:"extraInputs"`
}

// analyzerConfig selects how conflicts between concurrent batches are detected.
type analyzerConfig struct {
	Type string `yaml:"type"`
	// By is the granularity a pathoverlap analyzer compares paths at: "file"
	// conflicts only batches changing the same file, "directory" coarsens that
	// to a shared parent directory. Defaults to "file"; ignored by other types.
	By string `yaml:"by"`
	// FailAlways makes every analysis return an error, for exercising the
	// analyzer failure path. Test-only.
	FailAlways bool `yaml:"failAlways"`
	// Tango names the repository Tango analyzes for this queue (tango only).
	Tango *tangoAnalyzerConfig `yaml:"tango"`
}

// tangoAnalyzerConfig is what Tango needs to know about one queue's repository.
type tangoAnalyzerConfig struct {
	// Remote identifies the repository to Tango. It must equal, exactly, a
	// repository remote in Tango's own configuration.
	Remote string `yaml:"remote"`
	// Strategy is how Tango computes the base target graph: "unset", "shell"
	// or "native". Required.
	Strategy string `yaml:"strategy"`
	// GitHub names the branch whose tip is the base revision. Required with
	// the github change provider, which keeps no clone to read it from.
	GitHub *tangoGitHubConfig `yaml:"github"`
}

// tangoGitHubConfig locates a queue's target branch on GitHub.
type tangoGitHubConfig struct {
	Owner  string `yaml:"owner"`
	Repo   string `yaml:"repo"`
	Branch string `yaml:"branch"`
}

// scorerConfig selects how a queue ranks candidate speculation paths. The
// ranking scorer is evidence wrapping a nested content base. Heuristic and
// composite belong on base (and on composite components), not at the top level.
type scorerConfig struct {
	Type string `yaml:"type"`
	// Factors revise the base price, one per piece of evidence (evidence only).
	// An omitted key keeps the inherited value, or 1 if neither defaults nor
	// the queue named it.
	Factors map[string]float64 `yaml:"factors"`
	// Base is the content scorer evidence revises (evidence only). An omitted
	// base on defaults is the default heuristic; a present base on a queue
	// replaces the default base wholesale.
	Base *scorerConfig `yaml:"base"`
	// Buckets map a batch's total lines changed onto a score (heuristic only).
	Buckets []bucketConfig `yaml:"buckets"`
	// Components are the scorers a composite combines, keyed by name.
	Components map[string]scorerConfig `yaml:"components"`
	// Combine names how a composite reduces its components. Defaults to "avg".
	Combine string `yaml:"combine"`
}

// bucketConfig is one band of a heuristic scorer: batches whose size falls in
// [Min, Max] score Score.
type bucketConfig struct {
	Min   int     `yaml:"min"`
	Max   int     `yaml:"max"`
	Score float64 `yaml:"score"`
}

// speculatorConfig tunes how much CI a queue's speculation may occupy. It has no
// `type`: there is one speculator, composed from the queue's scorer, and what
// varies between queues is what it is allowed to spend.
type speculatorConfig struct {
	// BuildBudget caps how many builds this queue may have occupying CI at once,
	// counted across every in-flight batch rather than per batch. Absent or 0
	// takes defaultBuildBudget; must not be negative.
	BuildBudget int `yaml:"buildBudget"`
}

// loadProfilesConfig reads and validates the profiles configuration at path.
func loadProfilesConfig(path string) (profilesConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return profilesConfig{}, fmt.Errorf("failed to read profiles config %q: %w", path, err)
	}

	var cfg profilesConfig
	if err := yamlv3.Unmarshal(data, &cfg); err != nil {
		return profilesConfig{}, fmt.Errorf("failed to parse profiles config %q: %w", path, err)
	}
	if err := cfg.normalizeAndValidate(); err != nil {
		return profilesConfig{}, fmt.Errorf("invalid profiles config %q: %w", path, err)
	}
	return cfg, nil
}

// normalizeAndValidate applies defaults and rejects a configuration that could
// not produce working extensions.
func (c *profilesConfig) normalizeAndValidate() error {
	if err := c.Defaults.normalizeAndValidate("defaults"); err != nil {
		return err
	}

	seen := make(map[string]bool, len(c.Queues))
	for i := range c.Queues {
		q := &c.Queues[i]
		if q.Name == "" {
			return fmt.Errorf("queue entry %d has an empty name", i)
		}
		if seen[q.Name] {
			return fmt.Errorf("queue %q appears more than once", q.Name)
		}
		seen[q.Name] = true

		where := fmt.Sprintf("queue %q", q.Name)
		if q.ChangeProvider != nil {
			if err := q.ChangeProvider.normalizeAndValidate(where); err != nil {
				return err
			}
		}
		if q.Validator != nil {
			if err := q.Validator.normalizeAndValidate(where); err != nil {
				return err
			}
		}
		if q.BuildRunner != nil {
			if err := q.BuildRunner.normalizeAndValidate(where); err != nil {
				return err
			}
		}
		if q.Analyzer != nil {
			if err := q.Analyzer.normalizeAndValidate(where); err != nil {
				return err
			}
		}
		if q.Scorer != nil {
			if err := q.Scorer.normalizeOverlay(where); err != nil {
				return err
			}
		}
		if q.Speculator != nil {
			if err := q.Speculator.normalizeAndValidate(where); err != nil {
				return err
			}
		}
	}
	if err := c.validateGitRepoPaths(); err != nil {
		return err
	}
	return c.validateTango()
}

type namedProfile struct {
	where   string
	profile queueProfileConfig
}

// namedProfiles lists the defaults followed by every queue's resolved profile,
// in config order.
func (c profilesConfig) namedProfiles() []namedProfile {
	profiles := []namedProfile{{where: "defaults", profile: c.Defaults}}
	for _, q := range c.Queues {
		profiles = append(profiles, namedProfile{where: fmt.Sprintf("queue %q", q.Name), profile: c.resolve(q)})
	}
	return profiles
}

// usesTango reports whether any profile selects the tango analyzer.
func (c profilesConfig) usesTango() bool {
	for _, p := range c.namedProfiles() {
		if p.profile.Analyzer.Type == analyzerTypeTango {
			return true
		}
	}
	return false
}

// validateTango rejects a tango analyzer without the process-level setup it
// needs. The defaults count as a queue, since queues without an override
// inherit them.
func (c profilesConfig) validateTango() error {
	if !c.usesTango() {
		return nil
	}
	if c.Tango.Address == "" {
		return fmt.Errorf("a queue uses the tango analyzer, so tango.address is required")
	}
	if c.Tango.SignatureCacheBytes <= 0 {
		return fmt.Errorf("a queue uses the tango analyzer, so tango.signatureCacheBytes must be positive")
	}
	return nil
}

// validateGitRepoPaths rejects two queues keeping their copies in one directory
// while disagreeing about what that copy is.
//
// A shared path is legitimate — two queues on the same repository should share
// one copy, and sharing it is what makes them share its lock. Sharing it with a
// different remote or target is not: whichever queue was built first silently
// decides what the other one reads.
func (c profilesConfig) validateGitRepoPaths() error {
	type owner struct {
		queue string
		cfg   gitProviderConfig
	}
	byPath := make(map[string]owner)

	for _, q := range c.Queues {
		resolved := c.resolve(q)
		if resolved.ChangeProvider.Type != changeProviderTypeGit || resolved.ChangeProvider.Git == nil {
			continue
		}
		git := *resolved.ChangeProvider.Git
		previous, seen := byPath[git.RepoPath]
		if !seen {
			byPath[git.RepoPath] = owner{queue: q.Name, cfg: git}
			continue
		}
		if previous.cfg.RemoteURL != git.RemoteURL || previous.cfg.Target != git.Target {
			return fmt.Errorf(
				"queues %q and %q share repoPath %q but read different repositories (%s@%s vs %s@%s); give each its own path",
				previous.queue, q.Name, git.RepoPath,
				previous.cfg.RemoteURL, previous.cfg.Target, git.RemoteURL, git.Target)
		}
	}
	return nil
}

// resolve returns the full profile for a queue: its own overrides where it has
// them, the defaults everywhere else.
func (c profilesConfig) resolve(q namedQueueProfileConfig) queueProfileConfig {
	profile := c.Defaults
	if q.ChangeProvider != nil {
		profile.ChangeProvider = *q.ChangeProvider
	}
	if q.Validator != nil {
		profile.Validator = *q.Validator
	}
	if q.BuildRunner != nil {
		profile.BuildRunner = *q.BuildRunner
	}
	if q.Analyzer != nil {
		profile.Analyzer = *q.Analyzer
	}
	if q.Scorer != nil {
		profile.Scorer = overlayScorer(profile.Scorer, *q.Scorer)
	}
	if q.Speculator != nil {
		profile.Speculator = *q.Speculator
	}
	return profile
}

// overlayScorer keeps default factors the queue did not name. A present base
// replaces the default base wholesale. Type stays evidence unless the override
// names one, which must still be evidence.
func overlayScorer(base, override scorerConfig) scorerConfig {
	if override.Type != "" {
		base.Type = override.Type
	}
	if len(override.Factors) > 0 {
		merged := maps.Clone(base.Factors)
		if merged == nil {
			merged = make(map[string]float64, len(override.Factors))
		}
		maps.Copy(merged, override.Factors)
		base.Factors = merged
	}
	if override.Base != nil {
		copied := *override.Base
		base.Base = &copied
	}
	return base
}

func (p *queueProfileConfig) normalizeAndValidate(where string) error {
	if err := p.ChangeProvider.normalizeAndValidate(where); err != nil {
		return err
	}
	if err := p.Validator.normalizeAndValidate(where); err != nil {
		return err
	}
	if err := p.BuildRunner.normalizeAndValidate(where); err != nil {
		return err
	}
	if err := p.Analyzer.normalizeAndValidate(where); err != nil {
		return err
	}
	if err := p.Scorer.normalizeAndValidate(where); err != nil {
		return err
	}
	if err := p.Speculator.normalizeAndValidate(where); err != nil {
		return err
	}
	return nil
}

func (c *changeProviderConfig) normalizeAndValidate(where string) error {
	if c.Type == "" {
		c.Type = changeProviderTypeFake
	}
	switch c.Type {
	case changeProviderTypeFake:
		return nil
	case changeProviderTypeGit:
		return c.ensureGit(where)
	case changeProviderTypeGitHub:
		if err := c.ensureGitHub(where); err != nil {
			return err
		}
	case changeProviderTypePhabricator:
		if err := c.ensurePhabricator(where); err != nil {
			return err
		}
	case changeProviderTypeRouting:
		// Routing dispatches on the URI scheme, so it needs at least one provider
		// to dispatch to; which ones is up to the deployment.
		if c.GitHub == nil && c.Phabricator == nil {
			return fmt.Errorf("%s: routing change provider needs a github or phabricator block", where)
		}
		if c.GitHub != nil {
			if err := c.ensureGitHub(where); err != nil {
				return err
			}
		}
		if c.Phabricator != nil {
			if err := c.ensurePhabricator(where); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("%s: unknown change provider type %q", where, c.Type)
	}
	return nil
}

// ensureGit defaults and checks the git block. Three values have no sensible
// default and are required: there is no public git remote to fall back on, no
// universal trunk name, and nowhere obvious to keep a copy.
func (c *changeProviderConfig) ensureGit(where string) error {
	if c.Git == nil {
		c.Git = &gitProviderConfig{}
	}
	if c.Git.Remote == "" {
		c.Git.Remote = defaultGitRemote
	}
	if c.Git.TokenUser == "" {
		c.Git.TokenUser = defaultGitTokenUser
	}
	if c.Git.RemoteURL == "" {
		return fmt.Errorf("%s: git change provider requires remoteUrl", where)
	}
	if c.Git.Target == "" {
		return fmt.Errorf("%s: git change provider requires target", where)
	}
	if c.Git.RepoPath == "" {
		return fmt.Errorf("%s: git change provider requires repoPath", where)
	}
	return validateGitHubCredential(c.Git.TokenEnv, c.Git.GitHubApp, where, "git change provider")
}

func (c *changeProviderConfig) ensureGitHub(where string) error {
	if c.GitHub == nil {
		c.GitHub = &githubProviderConfig{}
	}
	if err := validateGitHubCredential(c.GitHub.TokenEnv, c.GitHub.GitHubApp, where, "github change provider"); err != nil {
		return err
	}
	if c.GitHub.TokenEnv == "" && c.GitHub.GitHubApp == nil {
		c.GitHub.TokenEnv = defaultGitHubTokenEnv
	}
	if c.GitHub.BaseURL == "" {
		c.GitHub.BaseURL = defaultGitHubBaseURL
	}
	return nil
}

func (c *changeProviderConfig) ensurePhabricator(where string) error {
	if c.Phabricator == nil {
		c.Phabricator = &phabProviderConfig{}
	}
	if c.Phabricator.TokenEnv == "" {
		c.Phabricator.TokenEnv = defaultPhabTokenEnv
	}
	if c.Phabricator.Endpoint == "" {
		return fmt.Errorf("%s: phabricator change provider requires an endpoint", where)
	}
	return nil
}

func (v *validatorConfig) normalizeAndValidate(where string) error {
	if v.Type == "" {
		v.Type = validatorTypeFake
	}
	switch v.Type {
	case validatorTypeFake:
		return nil
	case validatorTypeGitHub:
		if err := validateGitHubCredential(v.TokenEnv, v.GitHubApp, where, "github validator"); err != nil {
			return err
		}
		if v.TokenEnv == "" && v.GitHubApp == nil {
			v.TokenEnv = defaultGitHubTokenEnv
		}
		if v.BaseURL == "" {
			v.BaseURL = defaultGitHubBaseURL
		}
		if v.Host == "" {
			v.Host = defaultGitHubHost
		}
		return nil
	default:
		return fmt.Errorf("%s: unknown validator type %q", where, v.Type)
	}
}

func (b *buildRunnerConfig) normalizeAndValidate(where string) error {
	if b.Type == "" {
		b.Type = buildRunnerTypeFake
	}
	switch b.Type {
	case buildRunnerTypeFake:
		return nil
	case buildRunnerTypeGitHubActions:
		if b.Owner == "" || b.Repo == "" || b.Workflow == "" {
			return fmt.Errorf("%s: githubactions build runner requires owner, repo, and workflow", where)
		}
		if err := validateGitHubCredential(b.TokenEnv, b.GitHubApp, where, "githubactions build runner"); err != nil {
			return err
		}
		if b.TokenEnv == "" && b.GitHubApp == nil {
			b.TokenEnv = defaultGitHubTokenEnv
		}
		if b.BaseURL == "" {
			b.BaseURL = defaultGitHubBaseURL
		}
	case buildRunnerTypeBuildkite:
		// A Buildkite client is bound to one pipeline by its base URL, so there
		// is no meaningful default to fall back on.
		if b.BaseURL == "" {
			return fmt.Errorf("%s: buildkite build runner requires baseUrl (the pipeline's builds endpoint)", where)
		}
		if b.TokenEnv == "" {
			return fmt.Errorf("%s: buildkite build runner requires tokenEnv", where)
		}
		if b.GitHubApp != nil {
			return fmt.Errorf("%s: buildkite build runner does not take githubApp", where)
		}
	default:
		return fmt.Errorf("%s: unknown build runner type %q", where, b.Type)
	}
	return nil
}

func (a *analyzerConfig) normalizeAndValidate(where string) error {
	if a.Type == "" {
		a.Type = analyzerTypeAll
	}
	switch a.Type {
	case analyzerTypeAll, analyzerTypeNone:
		return nil
	case analyzerTypePathOverlap:
		if a.By == "" {
			a.By = pathOverlapByFile
		}
		if a.By != pathOverlapByFile && a.By != pathOverlapByDirectory {
			return fmt.Errorf("%s: unknown pathoverlap granularity %q", where, a.By)
		}
		return nil
	case analyzerTypeTango:
		if a.Tango == nil || a.Tango.Remote == "" {
			return fmt.Errorf("%s: tango analyzer needs a tango block with a remote", where)
		}
		if a.Tango.Strategy == "" {
			return fmt.Errorf("%s: tango analyzer needs a strategy: unset, shell or native", where)
		}
		if !tangoclient.ValidStrategy(a.Tango.Strategy) {
			return fmt.Errorf("%s: unknown tango strategy %q", where, a.Tango.Strategy)
		}
		return nil
	default:
		return fmt.Errorf("%s: unknown analyzer type %q", where, a.Type)
	}
}

// normalizeAndValidate applies defaults and rejects a ranking scorer that
// could not be built. An empty block is evidence wrapping the default
// heuristic, with every factor neutral.
func (s *scorerConfig) normalizeAndValidate(where string) error {
	return s.normalizeRanking(where, true)
}

// normalizeOverlay validates a queue's scorer override without inventing a
// base: omitted base means inherit the default base.
func (s *scorerConfig) normalizeOverlay(where string) error {
	return s.normalizeRanking(where, false)
}

func (s *scorerConfig) normalizeRanking(where string, fillBase bool) error {
	if s.Type == "" {
		s.Type = scorerTypeEvidence
	}
	if s.Type != scorerTypeEvidence {
		return fmt.Errorf("%s: scorer type %q belongs under base, not at the ranking layer", where, s.Type)
	}
	if len(s.Buckets) > 0 || len(s.Components) > 0 || s.Combine != "" {
		return fmt.Errorf("%s: buckets, components, and combine belong under base", where)
	}
	if err := validateFactors(where, s.Factors); err != nil {
		return err
	}
	if s.Base != nil {
		return s.Base.normalizeContent(where + " base")
	}
	if fillBase {
		s.Base = &scorerConfig{}
		return s.Base.normalizeContent(where + " base")
	}
	return nil
}

func validateFactors(where string, factors map[string]float64) error {
	for name, factor := range factors {
		switch name {
		case factorPathPassed, factorPathFailed, factorLanding, factorCancelling:
		default:
			return fmt.Errorf("%s: unknown scorer factor %q", where, name)
		}
		// Zero would permanently pin matching batches to 0; negatives cannot
		// represent either direction in the factor contract.
		if !(factor > 0) || math.IsInf(factor, 0) {
			return fmt.Errorf("%s: scorer factor %q is %v, must be finite and positive", where, name, factor)
		}
	}
	return nil
}

func (s *scorerConfig) normalizeContent(where string) error {
	if len(s.Factors) > 0 || s.Base != nil {
		return fmt.Errorf("%s: factors and base belong on the ranking scorer, not under base", where)
	}
	if s.Type == "" {
		s.Type = scorerTypeHeuristic
	}
	switch s.Type {
	case scorerTypeHeuristic:
		if len(s.Buckets) == 0 {
			s.Buckets = []bucketConfig{{Min: 0, Max: maxBucket, Score: defaultFlatScore}}
		}
		for _, b := range s.Buckets {
			if b.Min > b.Max {
				return fmt.Errorf("%s: scorer bucket min %d exceeds max %d", where, b.Min, b.Max)
			}
			if b.Score < 0 || b.Score > 1 {
				return fmt.Errorf("%s: scorer bucket score %v is outside [0,1]", where, b.Score)
			}
		}
	case scorerTypeComposite:
		if len(s.Components) == 0 {
			return fmt.Errorf("%s: composite scorer needs at least one component", where)
		}
		for name, component := range s.Components {
			if err := component.normalizeContent(fmt.Sprintf("%s component %q", where, name)); err != nil {
				return err
			}
			s.Components[name] = component
		}
		if s.Combine == "" {
			s.Combine = combineAvg
		}
		if s.Combine != combineAvg {
			return fmt.Errorf("%s: unknown composite combine %q", where, s.Combine)
		}
	default:
		return fmt.Errorf("%s: unknown scorer type %q", where, s.Type)
	}
	return nil
}

func (s *speculatorConfig) normalizeAndValidate(where string) error {
	// A negative budget is rejected rather than clamped: sticky would compute no
	// free slots from it, so the queue would batch and then never build anything,
	// which looks like a stuck queue rather than a misconfigured one.
	if s.BuildBudget < 0 {
		return fmt.Errorf("%s: build budget %d is negative", where, s.BuildBudget)
	}
	if s.BuildBudget == 0 {
		s.BuildBudget = defaultBuildBudget
	}
	return nil
}

// timeoutOr parses a Go duration string, falling back when it is empty or
// unparseable — a bad value should not stop the service from starting.
func timeoutOr(value string, fallback time.Duration) time.Duration {
	if value == "" {
		return fallback
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return d
}

// validateGitHubCredential checks a block's choice between a token named by
// tokenEnv and a GitHub App installation: at most one may be set, and an app
// must be complete. It runs before tokenEnv is defaulted, so the default
// applies only to a block that chose neither.
func validateGitHubCredential(tokenEnv string, app *githubauth.AppConfig, where, what string) error {
	if app == nil {
		return nil
	}
	if tokenEnv != "" {
		return fmt.Errorf("%s: %s takes tokenEnv or githubApp, not both", where, what)
	}
	if err := app.NormalizeAndValidate(); err != nil {
		return fmt.Errorf("%s: %s: %w", where, what, err)
	}
	return nil
}

// tokenFrom reads the credential the named environment variable holds,
// reporting whether it was both set and non-empty.
func tokenFrom(env string) (string, bool) {
	if env == "" {
		return "", false
	}
	v, ok := os.LookupEnv(env)
	if !ok || v == "" {
		return "", false
	}
	return v, true
}
