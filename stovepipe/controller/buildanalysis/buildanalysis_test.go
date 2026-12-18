// Copyright (c) 2026 Uber Technologies, Inc.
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

package buildanalysis

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/platform/errs"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	"github.com/uber/submitqueue/platform/metrics"
	stovepipemq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/core/queueconfig"
	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/buildissue"
	buildissuemock "github.com/uber/submitqueue/stovepipe/extension/buildissue/mock"
	queueconfigmock "github.com/uber/submitqueue/stovepipe/extension/queueconfig/mock"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	storagemock "github.com/uber/submitqueue/stovepipe/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

const testPollDelayMs int64 = 137

const (
	testQueue   = "validation/main"
	testBuildID = "build/42"
)

type analysisMocks struct {
	history         map[string]entity.RequestLog
	historyFailure  *error
	historyStore    *storagemock.MockRequestLogStore
	historyRead     *gomock.Call
	historyCreate   *gomock.Call
	materializer    requestlog.Materializer
	request         *entity.Request
	ctrl            *gomock.Controller
	stores          *storagemock.MockFactory
	store           *storagemock.MockStorage
	builds          *storagemock.MockBuildStore
	requests        *storagemock.MockRequestStore
	requestRead     *gomock.Call
	issues          *storagemock.MockBuildIssueStore
	detectorFactory *buildissuemock.MockDetectorFactory
	detector        *buildissuemock.MockDetector
	scope           tally.TestScope
	publisher       *queuemock.MockPublisher
	registry        consumer.TopicRegistry
	published       *[]entityqueue.Message
	publishFailure  *error
	onPublish       *func(entityqueue.Message)
}

func newTestController(t *testing.T) (*Controller, analysisMocks) {
	t.Helper()

	ctrl := gomock.NewController(t)
	m := analysisMocks{
		ctrl:            ctrl,
		requests:        storagemock.NewMockRequestStore(ctrl),
		request:         &entity.Request{ID: int64(1), Queue: testQueue, BuildID: testBuildID, State: entity.RequestStateProcessing},
		stores:          storagemock.NewMockFactory(ctrl),
		store:           storagemock.NewMockStorage(ctrl),
		builds:          storagemock.NewMockBuildStore(ctrl),
		issues:          storagemock.NewMockBuildIssueStore(ctrl),
		detectorFactory: buildissuemock.NewMockDetectorFactory(ctrl),
		detector:        buildissuemock.NewMockDetector(ctrl),
		scope:           tally.NewTestScope("test", nil),
	}

	publisher := queuemock.NewMockPublisher(ctrl)
	m.publisher = publisher
	m.published = new([]entityqueue.Message)
	m.publishFailure = new(error)
	m.onPublish = new(func(entityqueue.Message))
	publisher.EXPECT().Publish(gomock.Any(), "projectanalysis", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
		if *m.onPublish != nil {
			(*m.onPublish)(msg)
		}
		*m.published = append(*m.published, msg)
		return *m.publishFailure
	}).AnyTimes()
	queue := queuemock.NewMockQueue(ctrl)
	queue.EXPECT().Publisher().Return(publisher).AnyTimes()
	var err error
	m.registry, err = consumer.NewTopicRegistry([]consumer.TopicConfig{
		{Key: stovepipemq.TopicKeyProjectAnalysis, Name: "projectanalysis", Queue: queue},
		{Key: stovepipemq.TopicKeyRecord, Name: "record", Queue: queue},
	})
	require.NoError(t, err)
	m.store.EXPECT().GetBuildStore().Return(m.builds).AnyTimes()
	m.store.EXPECT().GetRequestStore().Return(m.requests).AnyTimes()
	m.requestRead = m.requests.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, int64) (entity.Request, error) { return *m.request, nil }).AnyTimes()
	m.store.EXPECT().GetBuildIssueStore().Return(m.issues).AnyTimes()

	m.history = map[string]entity.RequestLog{}
	m.historyFailure = new(error)
	m.materializer = requestlog.NewMaterializer(tally.NoopScope)
	history := storagemock.NewMockRequestLogStore(ctrl)
	m.historyStore = history
	m.store.EXPECT().GetRequestLogStore().Return(history).AnyTimes()
	m.historyCreate = history.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, log entity.RequestLog) error {
		if *m.historyFailure != nil {
			return *m.historyFailure
		}
		if _, exists := m.history[log.ID]; exists {
			return storage.ErrAlreadyExists
		}
		m.history[log.ID] = log
		return nil
	}).AnyTimes()
	readHistory := func(_ context.Context, requestID int64, logID string) (entity.RequestLog, error) {
		log, exists := m.history[logID]
		if !exists || log.RequestID != requestID {
			return entity.RequestLog{}, storage.ErrNotFound
		}
		return log, nil
	}
	history.EXPECT().Get(gomock.Any(), gomock.Any(), "event/build_analysis_abandoned/"+testBuildID).DoAndReturn(readHistory).AnyTimes()
	m.historyRead = history.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(readHistory).AnyTimes()

	configs := queueconfigmock.NewMockStore(ctrl)

	cfg := queueconfig.QueueConfig{Name: testQueue, Stages: queueconfig.DefaultStages()}
	cfg.Stages.BuildAnalysis.PollDelayMs = testPollDelayMs
	cfg.Stages.ProjectAnalysis.Enabled = true

	configs.EXPECT().Get(gomock.Any(), testQueue).Return(cfg, nil).AnyTimes()

	c := NewController(
		zap.NewNop().Sugar(),
		m.scope,
		m.stores,
		configs,
		m.materializer,
		m.detectorFactory,
		m.registry,
		stovepipemq.TopicKeyBuildAnalysis,
		"stovepipe-buildanalysis",
	)

	return c, m
}

func analysisMessage(t *testing.T) entityqueue.Message {
	t.Helper()
	payload, err := stovepipemq.Marshal(&stovepipemq.BuildAnalysis{Id: testBuildID, QueueName: testQueue})
	require.NoError(t, err)

	msg := entityqueue.NewMessage(testBuildID, payload, testBuildID, nil)
	msg.Tenant = testQueue

	return msg
}

func (m analysisMocks) delivery(t *testing.T) *consumermock.MockDelivery {
	t.Helper()
	d := consumermock.NewMockDelivery(m.ctrl)
	d.EXPECT().Message().Return(analysisMessage(t))

	return d
}

func (m analysisMocks) expectPass(status entity.BuildStatus, issues []entity.BuildIssue, err error) *gomock.Call {
	if status.IsTerminal() {
		m.request.TerminalBuildID = testBuildID
		switch status {
		case entity.BuildStatusSucceeded:
			m.request.State = entity.RequestStateSucceeded
		case entity.BuildStatusCancelled:
			m.request.State = entity.RequestStateCancelled
		default:
			m.request.State = entity.RequestStateFailed
		}
	}
	resolve := m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil)
	load := m.builds.EXPECT().Get(gomock.Any(), testBuildID).
		Return(entity.Build{ID: testBuildID, RequestID: m.request.ID, Status: status}, nil).After(resolve)
	detector := m.detectorFactory.EXPECT().For(buildissue.DetectorConfig{QueueName: testQueue}).Return(m.detector, nil).After(load)
	return m.detector.EXPECT().Detect(gomock.Any(), entity.BuildID{ID: testBuildID}).Return(buildissue.Detection{Issues: issues, ValidationComplete: status.IsTerminal()}, err).After(detector)
}

func TestProcessPersistsBeforeHoldingOrCompleting(t *testing.T) {
	issue := entity.BuildIssue{TaskID: "validation", UnitID: "unit-a"}

	for _, status := range []entity.BuildStatus{
		entity.BuildStatusAccepted, entity.BuildStatusRunning, entity.BuildStatusUnknown,
		entity.BuildStatusSucceeded, entity.BuildStatusFailed, entity.BuildStatusCancelled,
	} {
		for _, empty := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/empty=%t", status, empty), func(t *testing.T) {
				c, m := newTestController(t)
				var issues []entity.BuildIssue
				if !empty {
					issues = []entity.BuildIssue{issue}
				}

				last := m.expectPass(status, issues, nil)
				if !empty {
					last = m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).Return(nil).After(last)
				}

				d := m.delivery(t)
				if status.IsTerminal() {
					m.historyCreate.After(last)
				} else {
					d.EXPECT().Hold(testPollDelayMs).After(last)
				}

				require.NoError(t, c.Process(context.Background(), d))
				if status.IsTerminal() {
					require.Len(t, m.history, 1)
				} else {
					require.Empty(t, m.history)
				}
			})
		}
	}
}

func TestProcessAcceptsRepeatedAndTaskWideObservations(t *testing.T) {
	c, m := newTestController(t)
	issue := entity.BuildIssue{TaskID: "validation"}

	last := m.expectPass(entity.BuildStatusRunning, []entity.BuildIssue{issue, issue}, nil)
	last = m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).Return(nil).After(last)
	last = m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).
		Return(fmt.Errorf("already recorded: %w", storage.ErrAlreadyExists)).After(last)

	d := m.delivery(t)
	d.EXPECT().Hold(testPollDelayMs).After(last)

	require.NoError(t, c.Process(context.Background(), d))
}

func TestProcessRetriesPartialPersistenceAndReloadsStatus(t *testing.T) {
	c, m := newTestController(t)
	a := entity.BuildIssue{TaskID: "validation", UnitID: "unit-a"}
	b := entity.BuildIssue{TaskID: "validation", UnitID: "unit-b"}
	writeErr := errs.NewRetryableError(assert.AnError)

	for _, pass := range []struct {
		status    entity.BuildStatus
		firstErr  error
		secondErr error
	}{
		{status: entity.BuildStatusRunning, secondErr: writeErr},
		{status: entity.BuildStatusRunning, firstErr: storage.ErrAlreadyExists},
		{status: entity.BuildStatusFailed, firstErr: storage.ErrAlreadyExists, secondErr: storage.ErrAlreadyExists},
	} {

		last := m.expectPass(pass.status, []entity.BuildIssue{a, b}, nil)
		last = m.issues.EXPECT().Create(gomock.Any(), testBuildID, a).Return(pass.firstErr).After(last)
		last = m.issues.EXPECT().Create(gomock.Any(), testBuildID, b).Return(pass.secondErr).After(last)

		d := m.delivery(t)
		if pass.secondErr == writeErr {
			err := c.Process(context.Background(), d)
			require.ErrorIs(t, err, writeErr)
			assert.True(t, errs.IsRetryable(err))
		} else {
			if !pass.status.IsTerminal() {
				d.EXPECT().Hold(testPollDelayMs).After(last)
			}

			require.NoError(t, c.Process(context.Background(), d))
		}
	}
}

func TestProcessRunsAgainWhenBuildCompletesDuringDetection(t *testing.T) {
	c, m := newTestController(t)
	status := entity.BuildStatusRunning

	m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil).Times(2)
	m.builds.EXPECT().Get(gomock.Any(), testBuildID).DoAndReturn(func(context.Context, string) (entity.Build, error) {
		return entity.Build{ID: testBuildID, Status: status}, nil
	}).Times(2)

	m.detectorFactory.EXPECT().For(buildissue.DetectorConfig{QueueName: testQueue}).Return(m.detector, nil).Times(2)
	issue := entity.BuildIssue{TaskID: "validation", UnitID: "final-unit"}
	gomock.InOrder(
		m.detector.EXPECT().Detect(gomock.Any(), entity.BuildID{ID: testBuildID}).DoAndReturn(func(context.Context, entity.BuildID) (buildissue.Detection, error) {
			status = entity.BuildStatusFailed
			return buildissue.Detection{}, nil
		}),
		m.detector.EXPECT().Detect(gomock.Any(), entity.BuildID{ID: testBuildID}).Return(buildissue.Detection{Issues: []entity.BuildIssue{issue}, ValidationComplete: true}, nil),
	)

	first := m.delivery(t)
	first.EXPECT().Hold(testPollDelayMs)

	require.NoError(t, c.Process(context.Background(), first))

	m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).Return(nil)
	m.request.TerminalBuildID = testBuildID

	require.NoError(t, c.Process(context.Background(), m.delivery(t)))
}

func TestProcessDiscardsResultsOnDetectionError(t *testing.T) {
	for _, status := range []entity.BuildStatus{
		entity.BuildStatusAccepted, entity.BuildStatusRunning, entity.BuildStatusUnknown,
		entity.BuildStatusSucceeded, entity.BuildStatusFailed, entity.BuildStatusCancelled,
	} {
		for _, retryable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/retryable=%t", status, retryable), func(t *testing.T) {
				c, m := newTestController(t)
				detectErr := error(assert.AnError)
				if retryable {
					detectErr = errs.NewRetryableError(detectErr)
				}

				m.expectPass(status, []entity.BuildIssue{{TaskID: "validation", UnitID: "unit"}}, detectErr)

				err := c.Process(context.Background(), m.delivery(t))
				require.ErrorIs(t, err, detectErr)
				assert.Equal(t, retryable, errs.IsRetryable(err))
			})
		}
	}
}

func TestProcessPropagatesDependencyErrors(t *testing.T) {
	for _, step := range []string{"resolve storage", "load build", "resolve detector"} {
		t.Run(step, func(t *testing.T) {
			c, m := newTestController(t)
			if step == "resolve storage" {

				m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(nil, assert.AnError)
			} else {

				m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil)
				if step == "load build" {
					m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{}, assert.AnError)
				} else {
					m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{ID: testBuildID}, nil)

					m.detectorFactory.EXPECT().For(buildissue.DetectorConfig{QueueName: testQueue}).Return(nil, assert.AnError)
				}
			}

			require.ErrorIs(t, c.Process(context.Background(), m.delivery(t)), assert.AnError)
		})
	}
}

func TestProcessRejectsInvalidMessagesBeforeResolvingDependencies(t *testing.T) {
	for _, kind := range []string{"malformed payload", "empty queue", "empty build ID", "empty tenant", "tenant mismatch", "metadata mismatch", "partition mismatch"} {
		t.Run(kind, func(t *testing.T) {
			c, m := newTestController(t)
			msg := analysisMessage(t)
			switch kind {
			case "malformed payload":
				msg.Payload = []byte("{")
			case "empty queue":
				msg.Payload = []byte(`{"id":"build/42"}`)
			case "empty build ID":
				msg.Payload = []byte(`{"queue_name":"validation/main"}`)
			case "empty tenant":
				msg.Tenant = ""
			case "tenant mismatch":
				msg.Tenant = "other/main"
			case "metadata mismatch":
				msg.Metadata[entityqueue.MetadataKeyQueueName] = "other/main"
			case "partition mismatch":
				msg.PartitionKey = testQueue
			}

			d := consumermock.NewMockDelivery(m.ctrl)
			d.EXPECT().Message().Return(msg)

			err := c.Process(context.Background(), d)
			require.Error(t, err)
			assert.False(t, errs.IsRetryable(err))
		})
	}
}

func TestProcessDoesNotTreatMissingBuildAsStorageLag(t *testing.T) {
	c, m := newTestController(t)

	m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil)
	m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{}, storage.ErrNotFound)

	err := c.Process(context.Background(), m.delivery(t))
	require.ErrorIs(t, err, storage.ErrNotFound)
	assert.False(t, errs.IsRetryable(err))
}

func TestProcessTagsMetricsWithQueue(t *testing.T) {
	c, m := newTestController(t)

	m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(nil, assert.AnError)
	ctx := metrics.WithContextTags(context.Background(), metrics.NewTag("queue", testQueue))

	require.Error(t, c.Process(ctx, m.delivery(t)))

	counter, ok := m.scope.Snapshot().Counters()["test.buildanalysis_controller.process.start+queue="+testQueue]
	require.True(t, ok)
	assert.EqualValues(t, 1, counter.Value())
}

func TestProcessReturnsPersistenceErrorsWithoutHoldingOrContinuing(t *testing.T) {
	for _, status := range []entity.BuildStatus{entity.BuildStatusRunning, entity.BuildStatusFailed} {
		t.Run(string(status), func(t *testing.T) {
			c, m := newTestController(t)
			first := entity.BuildIssue{TaskID: "validation", UnitID: "first"}
			later := entity.BuildIssue{TaskID: "validation", UnitID: "later"}
			writeErr := errs.NewRetryableError(assert.AnError)

			detected := m.expectPass(status, []entity.BuildIssue{first, later}, nil)
			m.issues.EXPECT().Create(gomock.Any(), testBuildID, first).Return(writeErr).After(detected)

			require.ErrorIs(t, c.Process(context.Background(), m.delivery(t)), writeErr)
		})
	}
}

func TestProcessStopsWhenRequestEndsWithoutTerminalBuildStatus(t *testing.T) {
	for _, state := range []entity.RequestState{entity.RequestStateFailed, entity.RequestStateCancelled, entity.RequestStateSuperseded, entity.RequestStateSucceeded} {
		t.Run(string(state), func(t *testing.T) {
			c, m := newTestController(t)
			m.request.State = state

			m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil)
			m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{ID: testBuildID, RequestID: m.request.ID, Status: entity.BuildStatusRunning}, nil).Times(2)

			require.NoError(t, c.Process(context.Background(), m.delivery(t)))
		})
	}
}

func TestProcessStillAnalyzesTerminalBuildOfTerminalRequest(t *testing.T) {
	c, m := newTestController(t)
	m.request.State = entity.RequestStateFailed
	issue := entity.BuildIssue{TaskID: "validation", UnitID: "unit"}

	detected := m.expectPass(entity.BuildStatusFailed, []entity.BuildIssue{issue}, nil)
	m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).Return(nil).After(detected)

	require.NoError(t, c.Process(context.Background(), m.delivery(t)))
}

func TestProcessRejectsRequestFromDifferentQueue(t *testing.T) {
	c, m := newTestController(t)
	m.request.Queue = "other/main"

	m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil)
	m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{ID: testBuildID, RequestID: m.request.ID}, nil)

	require.Error(t, c.Process(context.Background(), m.delivery(t)))
}

func TestCompletionBetweenBuildAndRequestReadStillAnalyzes(t *testing.T) {
	c, m := newTestController(t)
	m.request.State = entity.RequestStateFailed
	m.request.TerminalBuildID = testBuildID

	m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil)
	gomock.InOrder(
		m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{ID: testBuildID, RequestID: m.request.ID, Status: entity.BuildStatusRunning}, nil),
		m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{ID: testBuildID, RequestID: m.request.ID, Status: entity.BuildStatusFailed}, nil),
	)

	m.detectorFactory.EXPECT().For(buildissue.DetectorConfig{QueueName: testQueue}).Return(m.detector, nil)
	issue := entity.BuildIssue{TaskID: "validation", UnitID: "unit"}
	detected := m.detector.EXPECT().Detect(gomock.Any(), entity.BuildID{ID: testBuildID}).Return(buildissue.Detection{Issues: []entity.BuildIssue{issue}, ValidationComplete: true}, nil)
	m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).Return(nil).After(detected)

	require.NoError(t, c.Process(context.Background(), m.delivery(t)))
}

func TestProcessRetriesErrorsAndReloadsStatus(t *testing.T) {
	c, m := newTestController(t)
	status := entity.BuildStatusRunning

	m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil).Times(3)
	m.builds.EXPECT().Get(gomock.Any(), testBuildID).DoAndReturn(func(context.Context, string) (entity.Build, error) {
		return entity.Build{ID: testBuildID, Status: status}, nil
	}).Times(3)

	m.detectorFactory.EXPECT().For(buildissue.DetectorConfig{QueueName: testQueue}).Return(m.detector, nil).Times(3)
	issue := entity.BuildIssue{TaskID: "validation", UnitID: "final-unit"}
	terminalErr := errs.NewRetryableError(assert.AnError)
	gomock.InOrder(
		m.detector.EXPECT().Detect(gomock.Any(), entity.BuildID{ID: testBuildID}).DoAndReturn(func(context.Context, entity.BuildID) (buildissue.Detection, error) {
			status = entity.BuildStatusFailed
			return buildissue.Detection{}, terminalErr
		}),
		m.detector.EXPECT().Detect(gomock.Any(), entity.BuildID{ID: testBuildID}).Return(buildissue.Detection{}, terminalErr),
		m.detector.EXPECT().Detect(gomock.Any(), entity.BuildID{ID: testBuildID}).Return(buildissue.Detection{Issues: []entity.BuildIssue{issue}, ValidationComplete: true}, nil),
	)

	first := m.delivery(t)

	require.ErrorIs(t, c.Process(context.Background(), first), terminalErr)

	err := c.Process(context.Background(), m.delivery(t))
	require.ErrorIs(t, err, terminalErr)
	assert.True(t, errs.IsRetryable(err))

	m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).Return(nil)
	m.request.TerminalBuildID = testBuildID

	require.NoError(t, c.Process(context.Background(), m.delivery(t)))
}

func TestAnalysisFailureRemainsVisibleInMetrics(t *testing.T) {
	c, m := newTestController(t)
	m.expectPass(entity.BuildStatusRunning, nil, assert.AnError)
	ctx := metrics.WithContextTags(context.Background(), metrics.NewTag("queue", testQueue))

	require.ErrorIs(t, c.Process(ctx, m.delivery(t)), assert.AnError)

	_, ok := m.scope.Snapshot().Histograms()["test.buildanalysis_controller.process.finish+queue="+testQueue+",result=error"]
	assert.True(t, ok)
}

func TestCancelledAnalysisDoesNotHold(t *testing.T) {
	for _, operation := range []string{"detect", "persist"} {
		t.Run(operation, func(t *testing.T) {
			c, m := newTestController(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if operation == "detect" {

				m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil)
				m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{ID: testBuildID, Status: entity.BuildStatusRunning}, nil)

				m.detectorFactory.EXPECT().For(buildissue.DetectorConfig{QueueName: testQueue}).Return(m.detector, nil)
				m.detector.EXPECT().Detect(gomock.Any(), entity.BuildID{ID: testBuildID}).DoAndReturn(func(context.Context, entity.BuildID) (buildissue.Detection, error) {
					cancel()
					return buildissue.Detection{}, context.Canceled
				})
			} else {
				issue := entity.BuildIssue{TaskID: "validation", UnitID: "unit"}

				detected := m.expectPass(entity.BuildStatusRunning, []entity.BuildIssue{issue}, nil)
				m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).DoAndReturn(func(context.Context, string, entity.BuildIssue) error {
					cancel()
					return context.Canceled
				}).After(detected)
			}

			require.ErrorIs(t, c.Process(ctx, m.delivery(t)), context.Canceled)
		})
	}
}

func TestProcessWaitsForWinningBuildBeforeFinalizing(t *testing.T) {
	for _, outcome := range []string{"pending", "recorded during detection", "abandoned", "another build wins"} {
		t.Run(outcome, func(t *testing.T) {
			c, m := newTestController(t)
			detected := m.expectPass(entity.BuildStatusFailed, nil, nil)
			m.request.TerminalBuildID = ""
			m.request.State = entity.RequestStateProcessing
			if outcome == "abandoned" {
				m.request.State = entity.RequestStateFailed
			}
			detected.Do(func(context.Context, entity.BuildID) {
				switch outcome {
				case "recorded during detection":
					m.request.TerminalBuildID = testBuildID
					m.request.State = entity.RequestStateFailed
				case "another build wins":
					m.request.TerminalBuildID = "other-build"
					m.request.State = entity.RequestStateFailed
				}
			})

			d := m.delivery(t)
			if outcome != "another build wins" {
				if outcome == "pending" {
					d.EXPECT().Hold(testPollDelayMs).After(detected)
				}
			}

			require.NoError(t, c.Process(context.Background(), d))

			if outcome == "recorded during detection" || outcome == "abandoned" {
				require.Len(t, m.history, 1)
			} else {
				require.Empty(t, m.history)
			}
			if outcome == "pending" {
				m.expectPass(entity.BuildStatusFailed, nil, nil)
				m.request.State = entity.RequestStateFailed

				require.NoError(t, c.Process(context.Background(), m.delivery(t)))
			}
		})
	}
}

func TestProcessIgnoresKnownLosingBuildBeforeDetection(t *testing.T) {
	c, m := newTestController(t)
	m.request.TerminalBuildID = "other-build"
	m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil)
	m.builds.EXPECT().Get(gomock.Any(), testBuildID).
		Return(entity.Build{ID: testBuildID, RequestID: m.request.ID, Status: entity.BuildStatusFailed}, nil)

	require.NoError(t, c.Process(context.Background(), m.delivery(t)))
}

func TestProcessReturnsOutcomeReloadErrorsWithoutPublishing(t *testing.T) {
	c, m := newTestController(t)
	m.requestRead.Times(1)
	detected := m.expectPass(entity.BuildStatusFailed, nil, nil)
	m.requests.EXPECT().Get(gomock.Any(), m.request.ID).Return(entity.Request{}, assert.AnError).After(detected)

	require.ErrorIs(t, c.Process(context.Background(), m.delivery(t)), assert.AnError)
}

func TestProcessRejectsQueueMismatchOnOutcomeReload(t *testing.T) {
	c, m := newTestController(t)
	detected := m.expectPass(entity.BuildStatusFailed, nil, nil)
	detected.Do(func(context.Context, entity.BuildID) {
		m.request.Queue = "other/main"
	})

	require.Error(t, c.Process(context.Background(), m.delivery(t)))
}

func TestProjectAnalysisHandoffRequiresDurableCompletion(t *testing.T) {
	for _, status := range []entity.BuildStatus{entity.BuildStatusSucceeded, entity.BuildStatusFailed, entity.BuildStatusCancelled} {
		t.Run(string(status), func(t *testing.T) {
			c, m := newTestController(t)
			issue := entity.BuildIssue{TaskID: "task", UnitID: "unit"}
			m.expectPass(status, []entity.BuildIssue{issue}, nil)
			saved := false
			m.issues.EXPECT().Create(gomock.Any(), testBuildID, issue).DoAndReturn(func(context.Context, string, entity.BuildIssue) error { saved = true; return nil })
			*m.onPublish = func(msg entityqueue.Message) {
				require.True(t, saved)
				log := requestlog.NewRequestEventLog(*m.request, entity.RequestEventBuildAnalysisCompleted, testBuildID, nil)
				require.Contains(t, m.history, log.ID)
				payload := &stovepipemq.ProjectAnalysis{}
				require.NoError(t, stovepipemq.Unmarshal(msg.Payload, payload))
				require.Equal(t, m.request.ID, payload.GetId())
				require.Equal(t, entity.FormatRequestID(m.request.ID), msg.PartitionKey)
				require.Equal(t, testQueue, msg.Tenant)
			}
			require.NoError(t, c.Process(context.Background(), m.delivery(t)))
			if status == entity.BuildStatusCancelled {
				require.Empty(t, *m.published)
			} else {
				require.Len(t, *m.published, 1)
			}
		})
	}
}

func TestProjectAnalysisPublicationRetries(t *testing.T) {
	c, m := newTestController(t)
	*m.publishFailure = assert.AnError
	m.expectPass(entity.BuildStatusFailed, nil, nil)

	require.ErrorIs(t, c.Process(context.Background(), m.delivery(t)), assert.AnError)
	require.Len(t, m.history, 1)
	*m.publishFailure = nil
	m.expectPass(entity.BuildStatusFailed, nil, nil)
	require.NoError(t, c.Process(context.Background(), m.delivery(t)))
	require.Len(t, *m.published, 2)
	require.Equal(t, (*m.published)[0].ID, (*m.published)[1].ID)
	require.Equal(t, (*m.published)[0].Payload, (*m.published)[1].Payload)
}

func TestProjectAnalysisDisabledByDefaultRecordsRepositoryOutcome(t *testing.T) {
	for _, status := range []entity.BuildStatus{entity.BuildStatusSucceeded, entity.BuildStatusFailed} {
		for _, failFirstPublish := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/retry=%t", status, failFirstPublish), func(t *testing.T) {
				c, m := newTestController(t)
				configs := queueconfigmock.NewMockStore(m.ctrl)
				cfg := queueconfig.QueueConfig{Name: testQueue, Stages: queueconfig.DefaultStages()}
				configs.EXPECT().Get(gomock.Any(), testQueue).Return(cfg, nil).AnyTimes()
				c.queueConfigs = configs

				var published []entityqueue.Message
				m.publisher.EXPECT().Publish(gomock.Any(), "record", gomock.Any()).
					DoAndReturn(func(_ context.Context, _ string, message entityqueue.Message) error {
						completion := requestlog.NewRequestEventLog(*m.request, entity.RequestEventBuildAnalysisCompleted, testBuildID, nil)
						require.Contains(t, m.history, completion.ID)
						record := &stovepipemq.Record{}
						require.NoError(t, stovepipemq.Unmarshal(message.Payload, record))
						require.Equal(t, m.request.ID, record.Id)
						require.Equal(t, testQueue, record.QueueName)
						require.Equal(t, testQueue, message.Tenant)
						require.Equal(t, entity.FormatRequestID(m.request.ID), message.PartitionKey)
						published = append(published, message)
						if failFirstPublish && len(published) == 1 {
							return assert.AnError
						}
						return nil
					}).AnyTimes()

				m.expectPass(status, nil, nil)
				if failFirstPublish {
					require.ErrorIs(t, c.Process(context.Background(), m.delivery(t)), assert.AnError)
					m.expectPass(status, nil, nil)
				}
				require.NoError(t, c.Process(context.Background(), m.delivery(t)))
				require.Empty(t, *m.published)
				require.NotEmpty(t, published)
				if failFirstPublish {
					require.Len(t, published, 2)
					require.Equal(t, published[0].ID, published[1].ID)
					require.Equal(t, published[0].Payload, published[1].Payload)
				}
			})
		}
	}
}

func TestAbandonedAnalysisDoesNotResumeAfterOutcome(t *testing.T) {
	c, m := newTestController(t)
	log := requestlog.NewRequestEventLog(*m.request, entity.RequestEventBuildAnalysisAbandoned, testBuildID, nil)
	m.history[log.ID] = log
	m.stores.EXPECT().For(storage.Config{QueueName: testQueue}).Return(m.store, nil).Times(2)
	m.builds.EXPECT().Get(gomock.Any(), testBuildID).Return(entity.Build{ID: testBuildID, RequestID: m.request.ID, Status: entity.BuildStatusRunning}, nil).Times(2)
	require.NoError(t, c.Process(context.Background(), m.delivery(t)))
	require.Empty(t, *m.published)
	m.request.State = entity.RequestStateFailed
	m.request.TerminalBuildID = testBuildID
	require.NoError(t, c.Process(context.Background(), m.delivery(t)))
	require.Empty(t, *m.published)
}

func TestProcessReturnsConfigurationError(t *testing.T) {
	c, m := newTestController(t)

	configs := queueconfigmock.NewMockStore(m.ctrl)

	configs.EXPECT().Get(gomock.Any(), testQueue).Return(queueconfig.QueueConfig{}, assert.AnError)

	c.queueConfigs = configs

	require.ErrorIs(t, c.Process(context.Background(), m.delivery(t)), assert.AnError)
}

func TestCompletedBuildUsesRetainedProjectAnalysisSetting(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, status := range []entity.BuildStatus{entity.BuildStatusSucceeded, entity.BuildStatusFailed} {
			t.Run(fmt.Sprintf("enabled=%t/%s", enabled, status), func(t *testing.T) {
				c, m := newTestController(t)
				configs := queueconfigmock.NewMockStore(m.ctrl)
				cfg := queueconfig.QueueConfig{Name: testQueue, Stages: queueconfig.DefaultStages()}
				cfg.Stages.ProjectAnalysis.Enabled = !enabled
				configs.EXPECT().Get(gomock.Any(), testQueue).Return(cfg, nil).AnyTimes()
				c.queueConfigs = configs
				m.request.ProjectAnalysisEnabled = &enabled
				var recorded []entityqueue.Message
				m.publisher.EXPECT().Publish(gomock.Any(), "record", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
					var job stovepipemq.Record
					require.NoError(t, stovepipemq.Unmarshal(msg.Payload, &job))
					require.Equal(t, m.request.ID, job.Id)
					require.Equal(t, testQueue, job.QueueName)
					recorded = append(recorded, msg)
					return nil
				}).AnyTimes()
				for range 2 {
					m.expectPass(status, nil, nil)
					require.NoError(t, c.Process(context.Background(), m.delivery(t)))
				}
				if enabled {
					require.Len(t, *m.published, 2)
					require.Empty(t, recorded)
				} else {
					require.Empty(t, *m.published)
					require.Len(t, recorded, 2)
				}
			})
		}
	}
}
