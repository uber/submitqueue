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

package orchestrator

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/submitqueue/core/changeset"
	changesetmock "github.com/uber/submitqueue/submitqueue/core/changeset/mock"
	"github.com/uber/submitqueue/submitqueue/extension/buildrunner"
	runnermock "github.com/uber/submitqueue/submitqueue/extension/buildrunner/mock"
	"github.com/uber/submitqueue/submitqueue/extension/changeprovider"
	"github.com/uber/submitqueue/submitqueue/extension/conflict"
	"github.com/uber/submitqueue/submitqueue/extension/speculation/scorer"
	scorermock "github.com/uber/submitqueue/submitqueue/extension/speculation/scorer/mock"
	"github.com/uber/submitqueue/submitqueue/extension/speculation/speculator"
	"github.com/uber/submitqueue/submitqueue/extension/validator"
	orchstorage "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap/zaptest"
)

// recorder captures the queue name each seam's factory was handed, so a test
// can assert the Config survived the profile lookup instead of stopping at it.
type recorder struct {
	changeProvider string
	validator      string
	buildRunner    string
	analyzer       string
	storage        string
	scorer         string
}

// profileRecording returns a queueProfile whose every factory records the queue name
// it receives into rec and returns a nil implementation. Nil is fine: these
// tests are about what reaches the factory, not what it builds.
func profileRecording(t *testing.T, rec *recorder) queueProfile {
	t.Helper()
	price := scorermock.NewMockScorer(gomock.NewController(t))
	price.EXPECT().Score(gomock.Any(), gomock.Any(), gomock.Any()).Return(0.5, nil).AnyTimes()
	return queueProfile{
		ChangeProvider: changeProviderFunc(func(c changeprovider.Config) (changeprovider.ChangeProvider, error) {
			rec.changeProvider = c.QueueName
			return nil, nil
		}),
		Validator: validatorFunc(func(c validator.Config) (validator.Validator, error) {
			rec.validator = c.QueueName
			return nil, nil
		}),
		BuildRunner: buildRunnerFunc(func(c buildrunner.Config) (buildrunner.BuildRunner, error) {
			rec.buildRunner = c.QueueName
			return nil, nil
		}),
		Analyzer: analyzerFunc(func(c conflict.Config) (conflict.Analyzer, error) {
			rec.analyzer = c.QueueName
			return nil, nil
		}),
		Storage: storageFunc(func(c orchstorage.Config) (orchstorage.Storage, error) {
			rec.storage = c.QueueName
			return nil, nil
		}),
		Scorer: scorerFunc(func(c scorer.Config) (scorer.Scorer, error) {
			rec.scorer = c.QueueName
			return price, nil
		}),
	}
}

// TestProfilesForwardQueueNameToFactories is the regression guard for the seam
// this file exists to fix. Selecting a profile consumes the queue name, but the
// Config must keep travelling into the profile's own factory — otherwise an
// implementation is built without knowing which queue it serves.
//
// The unlisted-queue case is the one that used to be unfixable: defaultProfile
// backs every queue with no explicit entry, so a single shared instance could
// only ever carry one queue name (or none).
func TestProfilesForwardQueueNameToFactories(t *testing.T) {
	tests := []struct {
		name  string
		queue string
	}{
		{name: "queue with an explicit profile", queue: "listed-queue"},
		{name: "queue falling through to the default profile", queue: "unlisted-queue"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var rec recorder
			profile := profileRecording(t, &rec)
			profiles := profiles{
				defaultProfile: profile,
				byQueue:        map[string]queueProfile{"listed-queue": profile},
			}

			_, err := profiles.ChangeProviderFactory().For(changeprovider.Config{QueueName: tt.queue})
			require.NoError(t, err)
			_, err = profiles.ValidatorFactory().For(validator.Config{QueueName: tt.queue})
			require.NoError(t, err)
			_, err = profiles.BuildRunnerFactory().For(buildrunner.Config{QueueName: tt.queue})
			require.NoError(t, err)
			_, err = profiles.AnalyzerFactory().For(conflict.Config{QueueName: tt.queue})
			require.NoError(t, err)
			_, err = profiles.StorageFactory().For(orchstorage.Config{QueueName: tt.queue})
			require.NoError(t, err)
			_, err = profiles.ScorerFactory().For(scorer.Config{QueueName: tt.queue})
			require.NoError(t, err)

			assert.Equal(t, tt.queue, rec.changeProvider)
			assert.Equal(t, tt.queue, rec.validator)
			assert.Equal(t, tt.queue, rec.buildRunner)
			assert.Equal(t, tt.queue, rec.analyzer)
			assert.Equal(t, tt.queue, rec.storage)
			assert.Equal(t, tt.queue, rec.scorer)
		})
	}
}

// The speculator is composed from the profile's scorer. It has to be asked for
// at the queue the speculator was asked for, or an implementation is built for
// the wrong one.
func TestWithSpeculatorResolvesScorerAtSameQueue(t *testing.T) {
	var rec recorder
	profile := withSpeculator(profileRecording(t, &rec), defaultBuildBudget)
	profiles := profiles{defaultProfile: profile}

	spec, err := profiles.SpeculatorFactory().For(speculator.Config{QueueName: "unlisted-queue"})
	require.NoError(t, err)
	assert.NotNil(t, spec)
	assert.Equal(t, "unlisted-queue", rec.scorer)
}

func TestWithSpeculatorPropagatesScorerError(t *testing.T) {
	sentinel := errors.New("scorer unavailable")
	profile := withSpeculator(queueProfile{
		Scorer: scorerFunc(func(scorer.Config) (scorer.Scorer, error) { return nil, sentinel }),
	}, defaultBuildBudget)

	spec, err := profile.Speculator.For(speculator.Config{QueueName: "any-queue"})
	require.ErrorIs(t, err, sentinel)
	assert.Nil(t, spec)
}

func TestCustomDefaultBuildRunner(t *testing.T) {
	cfg, err := loadProfilesConfig(writeProfiles(t, `
queues:
  - name: inherited
  - name: explicit
    buildRunner: {type: fake}
`))
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	resolver := changesetmock.NewMockResolver(ctrl)
	factory := runnermock.NewMockFactory(ctrl)
	runner := runnermock.NewMockBuildRunner(ctrl)
	calls := 0
	profiles, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, resolver, nil, tangoDeps{}, cfg, func(r changeset.Resolver) (buildrunner.Factory, error) {
		require.Same(t, resolver, r)
		calls++
		return factory, nil
	})
	require.NoError(t, err)
	assert.Equal(t, 1, calls)
	for _, queue := range []string{"inherited", "unlisted"} {
		binding := buildrunner.Config{QueueName: queue}
		factory.EXPECT().For(binding).Return(runner, nil)
		got, err := profiles.BuildRunnerFactory().For(binding)
		require.NoError(t, err)
		assert.Same(t, runner, got)
	}
	got, err := profiles.BuildRunnerFactory().For(buildrunner.Config{QueueName: "explicit"})
	require.NoError(t, err)
	require.NotNil(t, got)
}

func TestCustomDefaultBuildRunnerStartupFailure(t *testing.T) {
	cause := errors.New("invalid pipeline configuration")
	_, err := newProfiles(context.Background(), zaptest.NewLogger(t), tally.NoopScope, nil, nil, tangoDeps{}, defaultProfilesConfig(), func(changeset.Resolver) (buildrunner.Factory, error) {
		return nil, cause
	})
	require.ErrorIs(t, err, cause)
}
