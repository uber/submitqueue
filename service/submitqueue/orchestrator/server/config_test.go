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
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	gitrepo "github.com/uber/submitqueue/platform/git/repo"
	"go.uber.org/zap/zaptest"

	"github.com/uber/submitqueue/platform/base/change"
	gitexec "github.com/uber/submitqueue/platform/git/exec"
	gitexectest "github.com/uber/submitqueue/platform/git/exectest"
	changesetfake "github.com/uber/submitqueue/submitqueue/core/changeset/fake"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/buildrunner"
	"github.com/uber/submitqueue/submitqueue/extension/changeprovider"
	"github.com/uber/submitqueue/submitqueue/extension/conflict"
	"github.com/uber/submitqueue/submitqueue/extension/conflict/tango"
	"github.com/uber/submitqueue/submitqueue/extension/conflict/tango/tangoclient"
	"github.com/uber/submitqueue/submitqueue/extension/speculation/speculator"
	"github.com/uber/submitqueue/submitqueue/extension/validator"
)

func TestValidateProfileQueueTenants(t *testing.T) {
	cfg := profilesConfig{Queues: []namedQueueProfileConfig{{Name: "queue-a"}}}
	require.NoError(t, validateProfileQueueTenants([]string{"queue-a", "queue-b"}, cfg))
	require.Error(t, validateProfileQueueTenants([]string{"queue-b"}, cfg))
}

func writeProfiles(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "profiles.yaml")
	require.NoError(t, os.WriteFile(path, []byte(contents), 0o600))
	return path
}

func TestDefaultProfilesConfig_MatchesTheBuiltInTopology(t *testing.T) {
	// The e2e suite depends on these queues behaving exactly as they did before
	// profiles became configurable, so this pins the built-in fallback.
	t.Setenv("PHAB_API_ENDPOINT", "")

	cfg := defaultProfilesConfig()

	assert.Equal(t, changeProviderTypeRouting, cfg.Defaults.ChangeProvider.Type)
	assert.Equal(t, buildRunnerTypeFake, cfg.Defaults.BuildRunner.Type)
	assert.Equal(t, analyzerTypeAll, cfg.Defaults.Analyzer.Type)
	assert.False(t, cfg.Defaults.Analyzer.FailAlways)
	assert.Nil(t, cfg.Defaults.ChangeProvider.Phabricator,
		"phabricator joins routing only once an endpoint says where to go")

	byName := make(map[string]namedQueueProfileConfig, len(cfg.Queues))
	for _, q := range cfg.Queues {
		byName[q.Name] = q
	}

	tests := []struct {
		queue      string
		wantType   string
		wantBy     string
		failAlways bool
	}{
		{queue: "e2e-test-queue", wantType: analyzerTypeNone},
		{queue: "e2e-conflict-error-queue", wantType: analyzerTypeAll, failAlways: true},
		{queue: "file-overlap-queue", wantType: analyzerTypePathOverlap, wantBy: pathOverlapByFile},
	}
	for _, tt := range tests {
		t.Run(tt.queue, func(t *testing.T) {
			q, ok := byName[tt.queue]
			require.True(t, ok)
			require.NotNil(t, q.Analyzer)
			assert.Equal(t, tt.wantType, q.Analyzer.Type)
			assert.Equal(t, tt.wantBy, q.Analyzer.By)
			assert.Equal(t, tt.failAlways, q.Analyzer.FailAlways)

			// Only the analyzer differs; everything else stays the baseline.
			assert.Nil(t, q.ChangeProvider)
			assert.Nil(t, q.BuildRunner)
		})
	}
}

func TestDefaultProfilesConfig_AddsPhabricatorWhenPointedAtOne(t *testing.T) {
	t.Setenv("PHAB_API_ENDPOINT", "https://phab.example.com/api")

	cfg := defaultProfilesConfig()
	require.NotNil(t, cfg.Defaults.ChangeProvider.Phabricator)
	assert.Equal(t, "https://phab.example.com/api", cfg.Defaults.ChangeProvider.Phabricator.Endpoint)
}

func TestLoadProfilesConfig_InheritsPerExtension(t *testing.T) {
	// A queue that differs only in its analyzer says only that, and keeps the
	// default change provider and build runner.
	path := writeProfiles(t, `
defaults:
  changeProvider: {type: fake}
  buildRunner: {type: fake}
  analyzer: {type: all}
queues:
  - name: parallel
    analyzer: {type: none}
`)

	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)

	resolved := cfg.resolve(cfg.Queues[0])
	assert.Equal(t, analyzerTypeNone, resolved.Analyzer.Type)
	assert.Equal(t, changeProviderTypeFake, resolved.ChangeProvider.Type)
	assert.Equal(t, validatorTypeFake, resolved.Validator.Type)
	assert.Equal(t, buildRunnerTypeFake, resolved.BuildRunner.Type)
}

func TestLoadProfilesConfig_AppliesForgeDefaults(t *testing.T) {
	path := writeProfiles(t, `
defaults:
  changeProvider: {type: github}
  validator: {type: github}
  buildRunner: {type: githubactions, owner: uber, repo: sq-sandbox, workflow: validate.yml}
`)

	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)

	require.NotNil(t, cfg.Defaults.ChangeProvider.GitHub)
	assert.Equal(t, defaultGitHubTokenEnv, cfg.Defaults.ChangeProvider.GitHub.TokenEnv)
	assert.Equal(t, defaultGitHubBaseURL, cfg.Defaults.ChangeProvider.GitHub.BaseURL)
	assert.Equal(t, defaultGitHubTokenEnv, cfg.Defaults.Validator.TokenEnv)
	assert.Equal(t, defaultGitHubBaseURL, cfg.Defaults.Validator.BaseURL)
	assert.Equal(t, defaultGitHubHost, cfg.Defaults.Validator.Host)
	assert.Equal(t, defaultGitHubTokenEnv, cfg.Defaults.BuildRunner.TokenEnv)
	assert.Equal(t, defaultGitHubBaseURL, cfg.Defaults.BuildRunner.BaseURL)
}

func TestLoadProfilesConfig_EmptyFileIsAllFakes(t *testing.T) {
	cfg, err := loadProfilesConfig(writeProfiles(t, ""))
	require.NoError(t, err)
	assert.Equal(t, changeProviderTypeFake, cfg.Defaults.ChangeProvider.Type)
	assert.Equal(t, validatorTypeFake, cfg.Defaults.Validator.Type)
	assert.Equal(t, buildRunnerTypeFake, cfg.Defaults.BuildRunner.Type)
	assert.Equal(t, analyzerTypeAll, cfg.Defaults.Analyzer.Type)
}

func TestLoadProfilesConfig_PathOverlapDefaultsToFile(t *testing.T) {
	cfg, err := loadProfilesConfig(writeProfiles(t, "defaults:\n  analyzer: {type: pathoverlap}\n"))
	require.NoError(t, err)
	assert.Equal(t, pathOverlapByFile, cfg.Defaults.Analyzer.By,
		"the narrower granularity is the safer default: directory would widen a queue's conflicts")

	cfg, err = loadProfilesConfig(writeProfiles(t, "defaults:\n  analyzer: {type: pathoverlap, by: directory}\n"))
	require.NoError(t, err)
	assert.Equal(t, pathOverlapByDirectory, cfg.Defaults.Analyzer.By)
}

func TestLoadProfilesConfig_Rejects(t *testing.T) {
	tests := []struct {
		name     string
		contents string
	}{
		{
			name:     "unknown change provider",
			contents: "defaults:\n  changeProvider: {type: gitlab}\n",
		},
		{
			name:     "unknown validator",
			contents: "defaults:\n  validator: {type: lint}\n",
		},
		{
			name:     "unknown validator on a queue",
			contents: "queues:\n  - name: a\n    validator: {type: lint}\n",
		},
		{
			name:     "unknown build runner",
			contents: "defaults:\n  buildRunner: {type: jenkins}\n",
		},
		{
			name:     "unknown analyzer",
			contents: "defaults:\n  analyzer: {type: clairvoyant}\n",
		},
		{
			name:     "unknown pathoverlap granularity",
			contents: "defaults:\n  analyzer: {type: pathoverlap, by: repository}\n",
		},
		{
			name:     "phabricator without an endpoint",
			contents: "defaults:\n  changeProvider: {type: phabricator}\n",
		},
		{
			name:     "routing with nothing to route to",
			contents: "defaults:\n  changeProvider: {type: routing}\n",
		},
		{
			name:     "github actions without a workflow",
			contents: "defaults:\n  buildRunner: {type: githubactions, owner: uber, repo: r}\n",
		},
		{
			name:     "buildkite without a pipeline url",
			contents: "defaults:\n  buildRunner: {type: buildkite, tokenEnv: BK}\n",
		},
		{
			name:     "azure devops without a project URL",
			contents: "defaults:\n  buildRunner: {type: azuredevops, pipeline: 1, tokenEnv: AZURE_PAT}\n",
		},
		{
			name:     "azure devops without a pipeline",
			contents: "defaults:\n  buildRunner: {type: azuredevops, baseUrl: https://dev.azure.com/org/project, tokenEnv: AZURE_PAT}\n",
		},
		{
			name:     "azure devops without a positive definition ID",
			contents: "defaults:\n  buildRunner: {type: azuredevops, baseUrl: https://dev.azure.com/org/project, pipeline: -1, tokenEnv: AZURE_PAT}\n",
		},
		{
			name:     "azure devops without a token source",
			contents: "defaults:\n  buildRunner: {type: azuredevops, baseUrl: https://dev.azure.com/org/project, pipeline: 1}\n",
		},
		{
			name:     "queue without a name",
			contents: "queues:\n  - analyzer: {type: none}\n",
		},
		{
			name:     "duplicate queue",
			contents: "queues:\n  - name: a\n  - name: a\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadProfilesConfig(writeProfiles(t, tt.contents))
			require.Error(t, err)
		})
	}
}

func TestNewProfiles_ReusesOneBuildRunnerFactoryAcrossIdenticalQueues(t *testing.T) {
	// Queues configured alike resolve to one factory, which is what keeps a
	// single HTTP client behind several queues pointing at the same repository.
	//
	// It is the factory that is shared, not the runner: implementations are
	// built per resolution so each carries its own queue's Config. Sharing an
	// instance is not required, because the fake runner encodes a build's
	// outcome in the BuildID it returns rather than holding it in memory, so
	// the build and buildsignal controllers can look it up independently.
	path := writeProfiles(t, `
defaults:
  changeProvider: {type: fake}
  buildRunner: {type: fake}
  analyzer: {type: all}
queues:
  - name: a
    analyzer: {type: none}
  - name: b
    analyzer: {type: none}
`)
	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)

	b := &profileBuilder{
		logger: zaptest.NewLogger(t),
		scope:  tally.NoopScope,
		built:  make(map[string]any),
	}

	runnerConfigs := []buildRunnerConfig{cfg.Defaults.BuildRunner}
	for _, q := range cfg.Queues {
		runnerConfigs = append(runnerConfigs, cfg.resolve(q).BuildRunner)
	}
	for _, rc := range runnerConfigs {
		_, err := reuse(b, rc, "profile", b.newBuildRunnerFactory)
		require.NoError(t, err)
	}

	assert.Len(t, b.built, 1,
		"the default profile and both queues are configured alike, so they share one factory")
}

// analyzeOutcome runs an analyzer against one in-flight batch and reduces the
// result to what distinguishes the three kinds from each other.
func analyzeOutcome(t *testing.T, analyzer conflict.Analyzer) (conflicts int, failed bool) {
	t.Helper()
	batch := entity.Batch{ID: "2", Queue: "q"}
	inFlight := []entity.Batch{{ID: "1", Queue: "q"}}

	found, err := analyzer.Analyze(context.Background(), batch, inFlight)
	if err != nil {
		return 0, true
	}
	return len(found), false
}

func TestNewProfiles_ResolvesPerQueueAnalyzers(t *testing.T) {
	// Asserted on behavior rather than instance identity: the analyzers are
	// stateless value types, so what matters is that each queue got the type it
	// asked for.
	profiles, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, defaultProfilesConfig())
	require.NoError(t, err)

	tests := []struct {
		queue         string
		wantConflicts int
		wantFailed    bool
	}{
		// Maximum parallelism: never conflicts with anything in flight.
		{queue: "e2e-test-queue", wantConflicts: 0},
		// Serializes conservatively: conflicts with everything in flight.
		{queue: "unlisted-falls-back-to-default", wantConflicts: 1},
		// Exercises the analyzer error path.
		{queue: "e2e-conflict-error-queue", wantFailed: true},
	}
	for _, tt := range tests {
		t.Run(tt.queue, func(t *testing.T) {
			analyzer, err := profiles.AnalyzerFactory().For(conflict.Config{QueueName: tt.queue})
			require.NoError(t, err)

			conflicts, failed := analyzeOutcome(t, analyzer)
			assert.Equal(t, tt.wantFailed, failed)
			if !tt.wantFailed {
				assert.Equal(t, tt.wantConflicts, conflicts)
			}
		})
	}
}

func TestNewProfiles_FailsWhenAForgeTokenIsMissing(t *testing.T) {
	// Failing at startup beats accepting land requests and discovering the
	// credential gap one API call into the first merge.
	tests := []struct {
		name     string
		contents string
	}{
		{
			name:     "github change provider",
			contents: "defaults:\n  changeProvider:\n    type: github\n    github: {tokenEnv: TEST_GH_TOKEN_UNSET}\n",
		},
		{
			name:     "github validator",
			contents: "queues:\n  - name: gh\n    validator: {type: github, tokenEnv: TEST_GH_TOKEN_UNSET}\n",
		},
		{
			name:     "azure devops build runner",
			contents: "defaults:\n  buildRunner: {type: azuredevops, baseUrl: https://dev.azure.com/org/project, pipeline: 12, tokenEnv: TEST_GH_TOKEN_UNSET}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("TEST_GH_TOKEN_UNSET", "")
			cfg, err := loadProfilesConfig(writeProfiles(t, tt.contents))
			require.NoError(t, err)

			_, err = newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
			require.Error(t, err)
		})
	}
}

func TestNewProfiles_QueuesAzureBuildForConfiguredQueue(t *testing.T) {
	t.Setenv("TEST_AZURE_PAT", "configured-pat")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, token, ok := req.BasicAuth()
		assert.True(t, ok)
		assert.Equal(t, "configured-pat", token)
		if req.Method == http.MethodGet {
			assert.Equal(t, "/org/my%20project/_apis/build/builds/58", req.URL.EscapedPath())
			fmt.Fprint(w, `{"id":58,"status":"completed","result":"succeeded"}`)
			return
		}
		assert.Equal(t, http.MethodPost, req.Method)
		assert.Equal(t, "/org/my%20project/_apis/pipelines/12/runs", req.URL.EscapedPath())
		var body struct {
			Resources struct {
				Repositories map[string]map[string]string `json:"repositories"`
			} `json:"resources"`
			TemplateParameters map[string]string `json:"templateParameters"`
		}
		assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
		assert.Equal(t, "refs/heads/release", body.Resources.Repositories["self"]["refName"])
		assert.Equal(t, "release", body.TemplateParameters["sq_queue"])
		fmt.Fprint(w, `{"id":58}`)
	}))
	t.Cleanup(server.Close)
	cfg, err := loadProfilesConfig(writeProfiles(t, fmt.Sprintf(`
queues:
  - name: release
    buildRunner:
      type: azuredevops
      baseUrl: %s/org/my%%20project
      pipeline: "12"
      ref: refs/heads/release
      tokenEnv: TEST_AZURE_PAT
`, server.URL)))
	require.NoError(t, err)
	profiles, err := newProfiles(t.Context(), zaptest.NewLogger(t), tally.NoopScope, changesetfake.New(), nil, tangoDeps{}, cfg)
	require.NoError(t, err)
	factory := profiles.BuildRunnerFactory()
	for _, queue := range []string{"release", "default"} {
		runner, err := factory.For(buildrunner.Config{QueueName: queue})
		require.NoError(t, err)
		id, err := runner.Trigger(t.Context(), nil, entity.Batch{Queue: queue}, nil)
		require.NoError(t, err)
		if queue == "release" {
			assert.Equal(t, "58", id.ID)
			status, _, err := runner.Status(t.Context(), id)
			require.NoError(t, err)
			assert.Equal(t, entity.BuildStatusSucceeded, status)
		} else {
			assert.NotEqual(t, "58", id.ID)
		}
	}
}

func TestNewProfiles_QueuesBuildkiteBuildWithEitherURLFormat(t *testing.T) {
	t.Setenv("TEST_BUILDKITE_TOKEN", "test-token")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.Equal(t, "Bearer test-token", req.Header.Get("Authorization"))
		assert.Equal(t, http.MethodPost, req.Method)
		assert.Equal(t, "/v2/organizations/org/pipelines/release/builds", req.URL.Path)
		fmt.Fprint(w, `{"number":47}`)
	}))
	t.Cleanup(server.Close)
	organizationURL := server.URL + "/v2/organizations/org"
	cfg, err := loadProfilesConfig(writeProfiles(t, fmt.Sprintf(`
queues:
  - name: separate
    buildRunner:
      type: buildkite
      baseUrl: %s/
      pipeline: release
      tokenEnv: TEST_BUILDKITE_TOKEN
  - name: embedded
    buildRunner:
      type: buildkite
      baseUrl: %s/pipelines/release
      tokenEnv: TEST_BUILDKITE_TOKEN
`, organizationURL, organizationURL)))
	require.NoError(t, err)
	profiles, err := newProfiles(t.Context(), zaptest.NewLogger(t), tally.NoopScope, changesetfake.New(), nil, tangoDeps{}, cfg)
	require.NoError(t, err)
	for _, queue := range []string{"separate", "embedded"} {
		t.Run(queue, func(t *testing.T) {
			runner, err := profiles.BuildRunnerFactory().For(buildrunner.Config{QueueName: queue})
			require.NoError(t, err)
			id, err := runner.Trigger(t.Context(), nil, entity.Batch{Queue: queue}, nil)
			require.NoError(t, err)
			assert.Equal(t, "47", id.ID)
		})
	}
}

func TestNewProfiles_ResolvesPerQueueValidators(t *testing.T) {
	// A change URI on another GitHub host is one the GitHub validator rejects
	// without calling GitHub, so the two types differ observably offline.
	t.Setenv("TEST_GH_TOKEN", "token")
	path := writeProfiles(t, `
queues:
  - name: gh
    validator: {type: github, tokenEnv: TEST_GH_TOKEN}
`)
	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)
	profiles, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
	require.NoError(t, err)

	foreignHost := entity.Request{Change: change.Change{URIs: []string{
		"github://github.example.com/acme/widgets/pull/1/" + strings.Repeat("a", 40),
	}}}

	tests := []struct {
		queue      string
		wantReject bool
	}{
		{queue: "gh", wantReject: true},
		{queue: "unlisted-falls-back-to-fake"},
	}
	for _, tt := range tests {
		t.Run(tt.queue, func(t *testing.T) {
			v, err := profiles.ValidatorFactory().For(validator.Config{QueueName: tt.queue})
			require.NoError(t, err)

			err = v.Validate(context.Background(), foreignHost)
			if tt.wantReject {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestNewProfiles_RoutingFallsBackToFakeWithoutTokens(t *testing.T) {
	// Routing serves a deployment reaching several providers, so a provider whose
	// token is unset drops out rather than failing the whole provider.
	t.Setenv("TEST_GH_TOKEN_UNSET", "")
	path := writeProfiles(t, `
defaults:
  changeProvider:
    type: routing
    github: {tokenEnv: TEST_GH_TOKEN_UNSET}
`)
	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)

	profiles, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
	require.NoError(t, err)
	assert.NotNil(t, profiles.For("anything").ChangeProvider)
}

func TestDefaultProfilesConfig_KeepsPerQueueScorers(t *testing.T) {
	// Speculation ranks candidate paths by score, so a queue silently losing its
	// scoring profile changes which paths get built without failing anything.
	cfg := defaultProfilesConfig()

	byName := make(map[string]namedQueueProfileConfig, len(cfg.Queues))
	for _, q := range cfg.Queues {
		byName[q.Name] = q
	}

	assert.Equal(t, scorerTypeEvidence, cfg.Defaults.Scorer.Type)
	require.NotNil(t, cfg.Defaults.Scorer.Base)
	assert.Equal(t, scorerTypeHeuristic, cfg.Defaults.Scorer.Base.Type)
	assert.Len(t, cfg.Defaults.Scorer.Base.Buckets, 1, "the baseline scores every batch alike")

	bucketed, ok := byName["test-queue"]
	require.True(t, ok)
	require.NotNil(t, bucketed.Scorer)
	require.NotNil(t, bucketed.Scorer.Base)
	assert.Equal(t, scorerTypeHeuristic, bucketed.Scorer.Base.Type)
	assert.Len(t, bucketed.Scorer.Base.Buckets, 4, "smaller batches must rank ahead of larger ones")

	comp, ok := byName["e2e-test-queue"]
	require.True(t, ok)
	require.NotNil(t, comp.Scorer)
	require.NotNil(t, comp.Scorer.Base)
	assert.Equal(t, scorerTypeComposite, comp.Scorer.Base.Type)
	assert.ElementsMatch(t, []string{"size", "flat"}, keysOf(comp.Scorer.Base.Components))
}

func keysOf(m map[string]scorerConfig) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestNewProfiles_ComposesASpeculatorPerQueue(t *testing.T) {
	// Speculation is only "on" if every queue resolves to a real speculator —
	// a nil one leaves the stage inert and nothing ever gets built.
	profiles, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, defaultProfilesConfig())
	require.NoError(t, err)

	for _, queue := range []string{"test-queue", "e2e-test-queue", "file-overlap-queue", "unlisted"} {
		t.Run(queue, func(t *testing.T) {
			p := profiles.For(queue)
			assert.NotNil(t, p.Scorer, "scorer feeds the speculator")
			assert.NotNil(t, p.Speculator)
		})
	}
}

// TestNewProfiles_SpendsTheConfiguredBuildBudget is the assertion that matters
// for the setting: parsing a number proves nothing if it never reaches the
// allocator, so this drives a real speculator and counts what it proposes.
//
// Each batch speculates with no dependencies, so every one is a candidate and
// the only thing capping the proposals is the budget.
func TestNewProfiles_SpendsTheConfiguredBuildBudget(t *testing.T) {
	path := writeProfiles(t, `
defaults:
  speculator: {buildBudget: 2}
queues:
  - name: wide-queue
    speculator: {buildBudget: 5}
  - name: inherits-queue
    analyzer: {type: none}
`)
	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)
	profiles, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
	require.NoError(t, err)

	batches := make([]entity.Batch, 0, 8)
	for i := range 8 {
		batches = append(batches, entity.Batch{
			ID:    fmt.Sprintf("b%d", i),
			State: entity.BatchStateSpeculating,
		})
	}

	for _, tt := range []struct {
		queue string
		want  int
	}{
		{queue: "wide-queue", want: 5},
		{queue: "inherits-queue", want: 2},
		{queue: "unlisted-queue", want: 2},
	} {
		t.Run(tt.queue, func(t *testing.T) {
			spec, err := profiles.SpeculatorFactory().For(speculator.Config{QueueName: tt.queue})
			require.NoError(t, err)

			proposals, err := spec.Speculate(context.Background(), batches, nil)
			require.NoError(t, err)
			assert.Len(t, proposals, tt.want)
		})
	}
}

func TestLoadProfilesConfig_Tango(t *testing.T) {
	const git = `
  changeProvider:
    type: git
    git:
      remoteUrl: file:///srv/git/x.git
      target: main
      repoPath: /var/repos/x
`
	tests := []struct {
		name     string
		contents string
		wantErr  bool
	}{
		{
			name: "accepted with a git change provider and a connection",
			contents: `
tango: {address: "127.0.0.1:8081", signatureCacheBytes: 1048576}
defaults:` + git + `  analyzer: {type: tango, tango: {remote: origin, strategy: unset}}
`,
		},
		{
			name: "rejected without an analyzer block",
			contents: `
tango: {address: "127.0.0.1:8081", signatureCacheBytes: 1048576}
defaults:` + git + `  analyzer: {type: tango}
`,
			wantErr: true,
		},
		{
			name: "rejected without a strategy",
			contents: `
tango: {address: "127.0.0.1:8081", signatureCacheBytes: 1048576}
defaults:` + git + `  analyzer: {type: tango, tango: {remote: origin}}
`,
			wantErr: true,
		},
		{
			name: "rejected with an unknown strategy",
			contents: `
tango: {address: "127.0.0.1:8081", signatureCacheBytes: 1048576}
defaults:` + git + `  analyzer: {type: tango, tango: {remote: origin, strategy: magic}}
`,
			wantErr: true,
		},
		{
			name: "rejected without a connection address",
			contents: `
tango: {signatureCacheBytes: 1048576}
defaults:` + git + `  analyzer: {type: tango, tango: {remote: origin, strategy: unset}}
`,
			wantErr: true,
		},
		{
			name: "rejected without a cache size",
			contents: `
tango: {address: "127.0.0.1:8081"}
defaults:` + git + `  analyzer: {type: tango, tango: {remote: origin, strategy: unset}}
`,
			wantErr: true,
		},
		{
			name: "connection not needed when no queue uses tango",
			contents: `
defaults:
  analyzer: {type: none}
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadProfilesConfig(writeProfiles(t, tt.contents))
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestLoadProfilesConfig_GitChangeProvider(t *testing.T) {
	t.Run("defaults what it can and keeps what is given", func(t *testing.T) {
		path := writeProfiles(t, `
defaults:
  changeProvider:
    type: git
    git:
      remoteUrl: file:///srv/git/sandbox.git
      target: main
      repoPath: /var/submitqueue/changerepos/demo
`)
		cfg, err := loadProfilesConfig(path)
		require.NoError(t, err)

		git := cfg.Defaults.ChangeProvider.Git
		require.NotNil(t, git)
		assert.Equal(t, "file:///srv/git/sandbox.git", git.RemoteURL)
		assert.Equal(t, "main", git.Target)
		assert.Equal(t, defaultGitRemote, git.Remote)
		assert.Equal(t, defaultGitTokenUser, git.TokenUser)
	})

	// Each of the three has no default that could be right: there is no public
	// git remote, no universal trunk name, and nowhere obvious to keep a copy.
	for _, tt := range []struct {
		name    string
		omitted string
		yaml    string
	}{
		{
			name: "remoteUrl", omitted: "remoteUrl",
			yaml: "git:\n      target: main\n      repoPath: /var/repos/x",
		},
		{
			name: "target", omitted: "target",
			yaml: "git:\n      remoteUrl: file:///srv/git/x.git\n      repoPath: /var/repos/x",
		},
		{
			name: "repoPath", omitted: "repoPath",
			yaml: "git:\n      remoteUrl: file:///srv/git/x.git\n      target: main",
		},
	} {
		t.Run("rejects a missing "+tt.name, func(t *testing.T) {
			path := writeProfiles(t, `
defaults:
  changeProvider:
    type: git
    `+tt.yaml+"\n")
			_, err := loadProfilesConfig(path)
			require.Error(t, err)
		})
	}
}

// Two queues on one repository should share a copy — that is how they share its
// lock. Sharing a directory while disagreeing about what is in it is the
// mistake: whichever queue is built first silently decides what the other reads.
func TestLoadProfilesConfig_RejectsQueuesSharingARepoPathWithDifferentRepositories(t *testing.T) {
	shared := `
defaults:
  changeProvider: {type: fake}
queues:
  - name: a
    changeProvider:
      type: git
      git:
        remoteUrl: file:///srv/git/one.git
        target: main
        repoPath: /var/repos/shared
  - name: b
    changeProvider:
      type: git
      git:
        remoteUrl: file:///srv/git/two.git
        target: main
        repoPath: /var/repos/shared
`
	_, err := loadProfilesConfig(writeProfiles(t, shared))
	require.Error(t, err)

	agreeing := `
defaults:
  changeProvider: {type: fake}
queues:
  - name: a
    changeProvider:
      type: git
      git:
        remoteUrl: file:///srv/git/one.git
        target: main
        repoPath: /var/repos/shared
  - name: b
    changeProvider:
      type: git
      git:
        remoteUrl: file:///srv/git/one.git
        target: main
        repoPath: /var/repos/shared
`
	_, err = loadProfilesConfig(writeProfiles(t, agreeing))
	require.NoError(t, err, "queues that agree about the repository may share a copy")
}

// TestNewProfiles_GitChangeProviderReadsARealRepository is the seam test for
// the wiring: configuration in, a provider out that answers from a repository.
// Everything between — provisioning, the injected auth, the factory case — only
// works if all of it lines up.
func TestNewProfiles_GitChangeProviderReadsARealRepository(t *testing.T) {
	git := gitexectest.Git(t)
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	work := filepath.Join(root, "work")

	run := func(dir string, args ...string) string {
		t.Helper()
		cmd := gitexec.Command(context.Background(), git, dir, args...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, out)
		return strings.TrimSpace(string(out))
	}

	run("", "init", "--bare", "-b", "main", remote)
	run("", "clone", remote, work)
	run(work, "config", "user.name", "Test")
	run(work, "config", "user.email", "test@example.invalid")
	require.NoError(t, os.WriteFile(filepath.Join(work, "seed.txt"), []byte("seed\n"), 0o644))
	run(work, "add", ".")
	run(work, "commit", "-m", "seed")
	run(work, "push", "origin", "main")

	run(work, "checkout", "-B", "feature/x", "main")
	require.NoError(t, os.MkdirAll(filepath.Join(work, "pkg/a"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(work, "pkg/a/one.go"), []byte("a\nb\n"), 0o644))
	run(work, "add", "-A")
	run(work, "commit", "-m", "change")
	run(work, "push", "origin", "feature/x")
	head := run(work, "rev-parse", "HEAD")

	path := writeProfiles(t, fmt.Sprintf(`
defaults:
  changeProvider:
    type: git
    git:
      remoteUrl: %s
      target: main
      repoPath: %s
`, remote, filepath.Join(root, "copy.git")))

	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)
	profiles, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
	require.NoError(t, err)

	provider, err := profiles.ChangeProviderFactory().For(changeprovider.Config{QueueName: "q"})
	require.NoError(t, err)

	uri := fmt.Sprintf("git://git.example.com/demo/%s/%s", url.PathEscape("refs/heads/feature/x"), head)
	infos, err := provider.Get(context.Background(), entity.Request{
		Queue:  "q",
		Change: change.Change{URIs: []string{uri}},
	})
	require.NoError(t, err)

	require.Len(t, infos, 1)
	require.Len(t, infos[0].Details.ChangedFiles, 1)
	assert.Equal(t, "pkg/a/one.go", infos[0].Details.ChangedFiles[0].Path,
		"the wired provider must report what the repository actually says")
	assert.Equal(t, 2, infos[0].Details.ChangedFiles[0].LinesAdded)
}

func TestNewProfiles_GitChangeProviderFailsOnAnUnreachableRemote(t *testing.T) {
	// Provisioning happens at wiring time precisely so this is a startup
	// failure, not something discovered inside a queue's retry loop.
	path := writeProfiles(t, fmt.Sprintf(`
defaults:
  changeProvider:
    type: git
    git:
      remoteUrl: %s
      target: main
      repoPath: %s
`, filepath.Join(t.TempDir(), "does-not-exist.git"), filepath.Join(t.TempDir(), "copy.git")))

	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)

	_, err = newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
	require.Error(t, err)
}

func TestLoadProfilesConfig_RejectsBudgets(t *testing.T) {
	// A negative budget leaves sticky with no free slots forever, so a queue
	// would batch and then never build — indistinguishable from a stuck queue.
	path := writeProfiles(t, `
defaults:
  speculator: {buildBudget: -1}
`)
	_, err := loadProfilesConfig(path)
	require.Error(t, err)
}

func TestLoadProfilesConfig_DefaultsAnUnstatedBudget(t *testing.T) {
	path := writeProfiles(t, `
defaults: {}
queues:
  - name: q
    speculator: {buildBudget: 9}
`)
	cfg, err := loadProfilesConfig(path)
	require.NoError(t, err)

	assert.Equal(t, defaultBuildBudget, cfg.Defaults.Speculator.BuildBudget)
	require.NotNil(t, cfg.Queues[0].Speculator)
	assert.Equal(t, 9, cfg.Queues[0].Speculator.BuildBudget)
}

func TestLoadProfilesConfig_RejectsBadScorers(t *testing.T) {
	tests := []struct {
		name     string
		contents string
	}{
		{name: "unknown scorer type", contents: "defaults:\n  scorer: {type: vibes}\n"},
		{name: "top-level heuristic", contents: "defaults:\n  scorer: {type: heuristic}\n"},
		{name: "top-level buckets without type", contents: "defaults:\n  scorer:\n    buckets: [{min: 0, max: 10, score: 0.9}]\n"},
		{name: "buckets next to evidence", contents: "defaults:\n  scorer:\n    type: evidence\n    buckets: [{min: 0, max: 10, score: 0.9}]\n"},
		{name: "top-level combine", contents: "defaults:\n  scorer:\n    combine: avg\n"},
		{name: "queue overlay buckets without type", contents: "defaults: {}\nqueues:\n  - name: q\n    scorer:\n      buckets: [{min: 0, max: 10, score: 0.9}]\n"},
		{name: "composite with no components", contents: "defaults:\n  scorer:\n    base: {type: composite}\n"},
		{name: "unknown combine", contents: "defaults:\n  scorer:\n    base:\n      type: composite\n      combine: median\n      components: {a: {type: heuristic}}\n"},
		{name: "score out of range", contents: "defaults:\n  scorer:\n    base:\n      type: heuristic\n      buckets: [{min: 0, max: 10, score: 2.0}]\n"},
		{name: "inverted bucket", contents: "defaults:\n  scorer:\n    base:\n      type: heuristic\n      buckets: [{min: 10, max: 1, score: 0.5}]\n"},
		{name: "factors under heuristic base", contents: "defaults:\n  scorer:\n    base:\n      type: heuristic\n      factors: {pathPassed: 10}\n"},
		{name: "nested base under heuristic", contents: "defaults:\n  scorer:\n    base:\n      type: heuristic\n      base: {type: heuristic}\n"},
		{name: "factors on a composite component", contents: "defaults:\n  scorer:\n    base:\n      type: composite\n      components:\n        a:\n          type: heuristic\n          factors: {pathPassed: 10}\n"},
		{name: "factors under queue overlay base", contents: "defaults: {}\nqueues:\n  - name: q\n    scorer:\n      base:\n        type: heuristic\n        factors: {pathPassed: 10}\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadProfilesConfig(writeProfiles(t, tt.contents))
			require.Error(t, err)
		})
	}
}

func TestLoadProfilesConfig_RejectsBadScorerFactors(t *testing.T) {
	tests := []struct {
		name     string
		contents string
	}{
		{name: "unknown factor", contents: "defaults:\n  scorer:\n    factors: {pathPased: 2}\n"},
		{name: "zero factor", contents: "defaults:\n  scorer:\n    factors: {landing: 0}\n"},
		{name: "negative factor", contents: "defaults:\n  scorer:\n    factors: {pathFailed: -1}\n"},
		{name: "infinite factor", contents: "defaults:\n  scorer:\n    factors: {pathPassed: .inf}\n"},
		{name: "bad factor on a queue override", contents: "defaults: {}\nqueues:\n  - name: q\n    scorer:\n      factors: {landing: 0}\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadProfilesConfig(writeProfiles(t, tt.contents))
			require.Error(t, err)
		})
	}
}

// An omitted factors map leaves the queue ranking on its base price
// alone, which is what every queue does until someone states a factor.
func TestLoadProfilesConfig_DefaultsTheScorerToEvidence(t *testing.T) {
	cfg, err := loadProfilesConfig(writeProfiles(t, "defaults: {}\nqueues:\n  - name: q\n"))
	require.NoError(t, err)

	assert.Equal(t, scorerTypeEvidence, cfg.Defaults.Scorer.Type)
	require.NotNil(t, cfg.Defaults.Scorer.Base)
	assert.Equal(t, scorerTypeHeuristic, cfg.Defaults.Scorer.Base.Type)

	factors := factorsFrom(cfg.resolve(cfg.Queues[0]).Scorer)
	assert.Equal(t, neutralFactor, factors.PathPassed)
	assert.Equal(t, neutralFactor, factors.PathFailed)
	assert.Equal(t, neutralFactor, factors.Landing)
	assert.Equal(t, neutralFactor, factors.Cancelling)
}

func TestLoadProfilesConfig_ReadsScorerFactors(t *testing.T) {
	cfg, err := loadProfilesConfig(writeProfiles(t,
		"defaults:\n  scorer:\n    factors: {pathPassed: 10, pathFailed: 0.3, landing: 12, cancelling: 0.1}\n"))
	require.NoError(t, err)

	factors := factorsFrom(cfg.Defaults.Scorer)
	assert.Equal(t, 10.0, factors.PathPassed)
	assert.Equal(t, 0.3, factors.PathFailed)
	assert.Equal(t, 12.0, factors.Landing)
	assert.Equal(t, 0.1, factors.Cancelling)
}

func TestLoadProfilesConfig_QueueScorerFactorsOverlayDefaults(t *testing.T) {
	cfg, err := loadProfilesConfig(writeProfiles(t,
		"defaults:\n  scorer:\n    factors: {pathPassed: 10, pathFailed: 0.3, landing: 12, cancelling: 0.1}\nqueues:\n  - name: q\n    scorer:\n      factors: {pathPassed: 4}\n"))
	require.NoError(t, err)

	factors := factorsFrom(cfg.resolve(cfg.Queues[0]).Scorer)
	assert.Equal(t, 4.0, factors.PathPassed)
	assert.Equal(t, 0.3, factors.PathFailed)
	assert.Equal(t, 12.0, factors.Landing)
	assert.Equal(t, 0.1, factors.Cancelling)

	defaults := factorsFrom(cfg.Defaults.Scorer)
	assert.Equal(t, 10.0, defaults.PathPassed)
}

func TestLoadProfilesConfig_QueueScorerBaseReplacesDefaultBase(t *testing.T) {
	cfg, err := loadProfilesConfig(writeProfiles(t, ""+
		"defaults:\n"+
		"  scorer:\n"+
		"    factors: {pathPassed: 10}\n"+
		"    base:\n"+
		"      type: heuristic\n"+
		"      buckets: [{min: 0, max: 1000, score: 0.4}]\n"+
		"queues:\n"+
		"  - name: q\n"+
		"    scorer:\n"+
		"      base:\n"+
		"        type: heuristic\n"+
		"        buckets: [{min: 0, max: 1000, score: 0.9}]\n"))
	require.NoError(t, err)

	resolved := cfg.resolve(cfg.Queues[0]).Scorer
	require.NotNil(t, resolved.Base)
	assert.Equal(t, 0.9, resolved.Base.Buckets[0].Score)
	assert.Equal(t, 10.0, factorsFrom(resolved).PathPassed)

	require.NotNil(t, cfg.Defaults.Scorer.Base)
	assert.Equal(t, 0.4, cfg.Defaults.Scorer.Base.Buckets[0].Score)
}

func TestNewTangoAnalyzerFactory(t *testing.T) {
	key := tangoAnalyzerKey{
		Analyzer: analyzerConfig{Type: analyzerTypeTango, Tango: &tangoAnalyzerConfig{Remote: "origin", Strategy: "unset"}},
		Git:      &gitProviderConfig{RepoPath: "/var/repos/x", Remote: "origin", Target: "main"},
	}
	connection, err := tangoclient.Dial("127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	tests := []struct {
		name    string
		deps    tangoDeps
		wantErr bool
	}{
		{name: "without process-level pieces", wantErr: true},
		{
			name: "with process-level pieces",
			deps: tangoDeps{DB: db, Connection: connection, Cache: tango.NewSignatureCache(1 << 20)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo, err := gitrepo.NewRepo(gitrepo.RepoConfig{Path: key.Git.RepoPath, RemoteURL: "file:///srv/git/x.git", Remote: "origin", Target: "main"})
			require.NoError(t, err)
			b := &profileBuilder{scope: tally.NoopScope, tango: tt.deps, repos: map[string]*gitrepo.Repo{key.Git.RepoPath: repo}}
			factory, err := b.newTangoAnalyzerFactory(key, "defaults")
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			analyzer, err := factory.For(conflict.Config{QueueName: "q"})
			require.NoError(t, err)
			assert.NotNil(t, analyzer)
		})
	}
}

func TestNewTangoAnalyzerFactory_GitHub(t *testing.T) {
	connection, err := tangoclient.Dial("127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	tests := []struct {
		name    string
		branch  *tangoGitHubConfig
		token   string
		wantErr bool
	}{
		{name: "with a branch and a token", branch: &tangoGitHubConfig{Owner: "org", Repo: "repo", Branch: "main"}, token: "secret"},
		{name: "without the branch block", token: "secret", wantErr: true},
		{name: "with an incomplete branch block", branch: &tangoGitHubConfig{Owner: "org", Repo: "repo"}, token: "secret", wantErr: true},
		{name: "without a token", branch: &tangoGitHubConfig{Owner: "org", Repo: "repo", Branch: "main"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("TEST_TANGO_GITHUB_TOKEN", tt.token)
			key := tangoAnalyzerKey{
				Analyzer: analyzerConfig{Type: analyzerTypeTango, Tango: &tangoAnalyzerConfig{Remote: "origin", Strategy: "unset", GitHub: tt.branch}},
				GitHub:   &githubProviderConfig{TokenEnv: "TEST_TANGO_GITHUB_TOKEN", BaseURL: defaultGitHubBaseURL},
			}
			b := &profileBuilder{scope: tally.NoopScope, tango: tangoDeps{DB: db, Connection: connection, Cache: tango.NewSignatureCache(1 << 20)}}

			factory, err := b.newTangoAnalyzerFactory(key, "defaults")

			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			analyzer, err := factory.For(conflict.Config{QueueName: "q"})
			require.NoError(t, err)
			assert.NotNil(t, analyzer)
		})
	}
}

func TestNewProfiles_TangoRequiresTheGitOrGitHubChangeProvider(t *testing.T) {
	cfg, err := loadProfilesConfig(writeProfiles(t, `
tango: {address: "127.0.0.1:0", signatureCacheBytes: 1048576}
defaults:
  changeProvider: {type: fake}
  analyzer: {type: tango, tango: {remote: origin, strategy: unset}}
`))
	require.NoError(t, err)

	_, err = newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, cfg)
	require.Error(t, err)
}

func TestNewProfiles_TangoQueuesShareTheirCloneWithTheGitProvider(t *testing.T) {
	git := gitexectest.Git(t)
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	work := filepath.Join(root, "work")

	run := func(dir string, args ...string) {
		t.Helper()
		cmd := gitexec.Command(context.Background(), git, dir, args...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, out)
	}
	run("", "init", "--bare", "-b", "main", remote)
	run("", "clone", remote, work)
	run(work, "config", "user.name", "Test")
	run(work, "config", "user.email", "test@example.invalid")
	require.NoError(t, os.WriteFile(filepath.Join(work, "seed.txt"), []byte("seed\n"), 0o644))
	run(work, "add", ".")
	run(work, "commit", "-m", "seed")
	run(work, "push", "origin", "main")

	cfg, err := loadProfilesConfig(writeProfiles(t, fmt.Sprintf(`
tango: {address: "127.0.0.1:0", signatureCacheBytes: 1048576}
defaults:
  changeProvider:
    type: git
    git:
      remoteUrl: %s
      target: main
      repoPath: %s
  analyzer: {type: tango, tango: {remote: origin, strategy: unset}}
queues:
  - name: a
  - name: b
`, remote, filepath.Join(root, "copy.git"))))
	require.NoError(t, err)

	connection, err := tangoclient.Dial("127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	deps := tangoDeps{DB: db, Connection: connection, Cache: tango.NewSignatureCache(1 << 20)}

	profiles, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, deps, cfg)
	require.NoError(t, err)

	for _, queue := range []string{"a", "b"} {
		analyzer, err := profiles.For(queue).Analyzer.For(conflict.Config{QueueName: queue})
		require.NoError(t, err)
		assert.NotNil(t, analyzer)
	}
}

func TestDemoTangoProfileLoads(t *testing.T) {
	cfg, err := loadProfilesConfig("../../demo/provider/git/profiles.tango.yaml")
	require.NoError(t, err)
	assert.True(t, cfg.usesTango())
}
