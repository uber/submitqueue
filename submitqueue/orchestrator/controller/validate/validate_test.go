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

package validate

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	strategypb "github.com/uber/submitqueue/api/base/mergestrategy/protopb"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/platform/base/mergestrategy"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/consumer"
	consumermock "github.com/uber/submitqueue/platform/consumer/mock"
	"github.com/uber/submitqueue/platform/errs"
	queuemock "github.com/uber/submitqueue/platform/extension/messagequeue/mock"
	phttp "github.com/uber/submitqueue/platform/http"
	sqmq "github.com/uber/submitqueue/submitqueue/core/messagequeue"
	"github.com/uber/submitqueue/submitqueue/core/topickey"
	"github.com/uber/submitqueue/submitqueue/entity"
	changeprovidermock "github.com/uber/submitqueue/submitqueue/extension/changeprovider/mock"
	storage "github.com/uber/submitqueue/submitqueue/extension/storage"
	storagemock "github.com/uber/submitqueue/submitqueue/extension/storage/mock"
	"github.com/uber/submitqueue/submitqueue/extension/validator"
	validatormock "github.com/uber/submitqueue/submitqueue/extension/validator/mock"
	orchstoragemock "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage/mock"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap/zaptest"
)

func TestToProtoStrategy(t *testing.T) {
	tests := []struct {
		name string
		in   mergestrategy.MergeStrategy
		want strategypb.Strategy
	}{
		{name: "default", in: mergestrategy.MergeStrategyUnknown, want: strategypb.Strategy_DEFAULT},
		{name: "rebase", in: mergestrategy.MergeStrategyRebase, want: strategypb.Strategy_REBASE},
		{name: "squash rebase", in: mergestrategy.MergeStrategySquashRebase, want: strategypb.Strategy_SQUASH_REBASE},
		{name: "merge", in: mergestrategy.MergeStrategyMerge, want: strategypb.Strategy_MERGE},
		{name: "promote", in: mergestrategy.MergeStrategyPromote, want: strategypb.Strategy_PROMOTE},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, toProtoStrategy(tt.in))
		})
	}
}

func requestWithState(request entity.Request, state entity.RequestState) entity.Request {
	request.State = state
	return request
}

// requestIDPayload serializes a RequestID to JSON bytes for test message payloads.
func requestIDPayload(t *testing.T, id string) []byte {
	payload, err := sqmq.MarshalID(sqmq.TopicKeyValidate, id, "test-queue")
	require.NoError(t, err)
	return payload
}

// newMockStorage creates a MockStorage with a MockRequestStore that returns the given request on Get.
// The returned MockRequestStore is exposed so individual tests can layer additional Get expectations.
func newMockStorage(ctrl *gomock.Controller, request entity.Request) (*orchstoragemock.MockStorage, *storagemock.MockRequestStore) {
	mockReqStore := storagemock.NewMockRequestStore(ctrl)
	mockReqStore.EXPECT().Get(gomock.Any(), request.ID).Return(request, nil).AnyTimes()

	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetRequestStore().Return(mockReqStore).AnyTimes()
	return store, mockReqStore
}

// newMockChangeStore creates a MockChangeStore with default no-overlap behavior
// (GetByURI returns nothing) and accepts the claim Create. Tests that need to
// simulate overlap or assert the claim override these with their own EXPECTs.
func newMockChangeStore(ctrl *gomock.Controller) *storagemock.MockChangeStore {
	cs := storagemock.NewMockChangeStore(ctrl)
	cs.EXPECT().GetByURI(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	cs.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	return cs
}

// newTestController creates a controller with test dependencies.
func newTestController(
	t *testing.T,
	ctrl *gomock.Controller,
	store *orchstoragemock.MockStorage,
	cs *storagemock.MockChangeStore,
	publishErr error,
) *Controller {
	controller, _ := newTestControllerWithLogs(t, ctrl, store, cs, publishErr)
	return controller
}

// newTestControllerWithLogs is newTestController that also records every request
// log the controller publishes.
func newTestControllerWithLogs(
	t *testing.T,
	ctrl *gomock.Controller,
	store *orchstoragemock.MockStorage,
	cs *storagemock.MockChangeStore,
	publishErr error,
) (*Controller, *[]entity.RequestLog) {
	logger := zaptest.NewLogger(t).Sugar()
	scope := tally.NoopScope
	var logs []entity.RequestLog

	store.EXPECT().GetChangeStore().Return(cs).AnyTimes()

	mockPub := queuemock.NewMockPublisher(ctrl)
	mockPub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, topic string, msg entityqueue.Message) error {
			if topic == "log" {
				log, err := sqmq.UnmarshalRequestLog(msg.Payload)
				require.NoError(t, err)
				logs = append(logs, log)
			}
			return publishErr
		},
	).AnyTimes()

	mockQ := queuemock.NewMockQueue(ctrl)
	mockQ.EXPECT().Publisher().Return(mockPub).AnyTimes()

	registry, err := consumer.NewTopicRegistry(
		[]consumer.TopicConfig{
			{Key: runwaymq.TopicKeyMergeConflictCheck, Name: "merge-conflict-check", Queue: mockQ},
			{Key: topickey.TopicKeyLog, Name: "log", Queue: mockQ},
		},
	)
	require.NoError(t, err)

	cp := changeprovidermock.NewMockChangeProvider(ctrl)
	cp.EXPECT().Get(gomock.Any(), gomock.Any()).Return([]entity.ChangeInfo{
		{
			URI: "github://github.example.com/org/repo/pull/123/abcdef0123456789abcdef0123456789abcdef01",
			Details: entity.ChangeDetails{
				Author: entity.Author{
					Name:  "Test User",
					Email: "test@example.com",
				},
				ChangedFiles: []entity.ChangedFile{
					{Path: "main.go"},
				},
			},
		},
	}, nil).AnyTimes()
	cpFactory := changeprovidermock.NewMockFactory(ctrl)
	cpFactory.EXPECT().For(gomock.Any()).Return(cp, nil).AnyTimes()

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	return NewController(logger, scope, storageFactory, registry, cpFactory, nil, runwaymq.TopicKeyMergeConflictCheck, topickey.TopicKeyValidate, "orchestrator-validate"), &logs
}

func TestNewController(t *testing.T) {
	ctrl := gomock.NewController(t)
	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{"github://github.example.com/uber/service/pull/456/abcdef0123456789abcdef0123456789abcdef01"}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, _ := newMockStorage(ctrl, request)
	controller := newTestController(t, ctrl, store, newMockChangeStore(ctrl), nil)

	require.NotNil(t, controller)
	assert.Equal(t, topickey.TopicKeyValidate, controller.TopicKey())
	assert.Equal(t, "orchestrator-validate", controller.ConsumerGroup())
	assert.Equal(t, "validate", controller.Name())
}

func TestController_Process_Success(t *testing.T) {
	ctrl := gomock.NewController(t)

	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{"github://github.example.com/uber/service/pull/456/abcdef0123456789abcdef0123456789abcdef01"}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, _ := newMockStorage(ctrl, request)
	controller := newTestController(t, ctrl, store, newMockChangeStore(ctrl), nil)

	msg := entityqueue.NewMessage("123", requestIDPayload(t, request.ID), "test-queue", nil)
	msg.Tenant = "test-queue"
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	require.NoError(t, controller.Process(context.Background(), delivery))
}

func TestController_Process_RejectsTenantPayloadQueueMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	store := orchstoragemock.NewMockStorage(ctrl)
	controller := newTestController(t, ctrl, store, storagemock.NewMockChangeStore(ctrl), nil)
	msg := entityqueue.NewMessage("123", requestIDPayload(t, "123"), "test-queue", nil)
	msg.Tenant = "other-queue"
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()

	require.Error(t, controller.Process(context.Background(), delivery))
}

// TestController_Process_PublishesCheckToRunway verifies the full land-conflict
// check request is published to runway's merge-conflict-check queue (keyed by
// the request id, the client-owned correlation id) on the happy path.
func TestController_Process_PublishesCheckToRunway(t *testing.T) {
	ctrl := gomock.NewController(t)

	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{"github://github.example.com/uber/service/pull/456/abcdef0123456789abcdef0123456789abcdef01"}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, _ := newMockStorage(ctrl, request)
	store.EXPECT().GetChangeStore().Return(newMockChangeStore(ctrl)).AnyTimes()

	logger := zaptest.NewLogger(t).Sugar()

	var gotTopic string
	var gotPayload []byte
	var gotTenant string
	mockPub := queuemock.NewMockPublisher(ctrl)
	mockPub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, topic string, msg entityqueue.Message) error {
			if topic != "merge-conflict-check" {
				return nil
			}
			gotTopic = topic
			gotPayload = msg.Payload
			gotTenant = msg.Tenant
			return nil
		},
	).AnyTimes()
	mockQ := queuemock.NewMockQueue(ctrl)
	mockQ.EXPECT().Publisher().Return(mockPub).AnyTimes()
	registry, err := consumer.NewTopicRegistry(
		[]consumer.TopicConfig{
			{Key: runwaymq.TopicKeyMergeConflictCheck, Name: "merge-conflict-check", Queue: mockQ},
			{Key: topickey.TopicKeyLog, Name: "log", Queue: mockQ},
		},
	)
	require.NoError(t, err)
	cpFactory := changeprovidermock.NewMockFactory(ctrl)
	cp := changeprovidermock.NewMockChangeProvider(ctrl)
	cp.EXPECT().Get(gomock.Any(), gomock.Any()).Return([]entity.ChangeInfo{
		{
			URI: "github://github.example.com/org/repo/pull/123/abcdef0123456789abcdef0123456789abcdef01",
			Details: entity.ChangeDetails{
				Author: entity.Author{
					Name:  "Test User",
					Email: "test@example.com",
				},
				ChangedFiles: []entity.ChangedFile{
					{Path: "main.go"},
				},
			},
		},
	}, nil).AnyTimes()

	cpFactory.EXPECT().For(gomock.Any()).Return(cp, nil).AnyTimes()

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	controller := NewController(logger, tally.NoopScope, storageFactory, registry, cpFactory, nil, runwaymq.TopicKeyMergeConflictCheck, topickey.TopicKeyValidate, "orchestrator-validate")

	msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
	msg.Tenant = request.Queue
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	require.NoError(t, controller.Process(context.Background(), delivery))

	// Full payload published to runway, keyed by the request id (the correlation id).
	assert.Equal(t, "merge-conflict-check", gotTopic)
	assert.Equal(t, request.Queue, gotTenant)
	got := &runwaymq.MergeRequest{}
	require.NoError(t, runwaymq.Unmarshal(gotPayload, got))
	assert.Equal(t, request.ID, got.Id)
	assert.Equal(t, request.Queue, got.QueueName)
	require.Len(t, got.Steps, 1)
	assert.Equal(t, request.ID, got.Steps[0].StepId)
	require.NotNil(t, got.Steps[0].Change)
	assert.Equal(t, request.Change.URIs, got.Steps[0].Change.Uris)
	assert.Equal(t, strategypb.Strategy_REBASE, got.Steps[0].Strategy)
}

// TestController_Process_ClaimsChangeRecordsWithDetails verifies that, on the happy
// path, validate creates a change record per fetched change, capturing the provider
// details in a single immutable Create.
func TestController_Process_ClaimsChangeRecordsWithDetails(t *testing.T) {
	ctrl := gomock.NewController(t)

	// The request's URI matches the URI the mock change provider returns, so the
	// claim carries that change's details.
	const uri = "github://github.example.com/org/repo/pull/123/abcdef0123456789abcdef0123456789abcdef01"
	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{uri}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, _ := newMockStorage(ctrl, request)

	wantDetails := entity.ChangeDetails{
		Author:       entity.Author{Name: "Test User", Email: "test@example.com"},
		ChangedFiles: []entity.ChangedFile{{Path: "main.go"}},
	}
	cs := storagemock.NewMockChangeStore(ctrl)
	// Duplicate-detection read finds no overlap.
	cs.EXPECT().GetByURI(gomock.Any(), uri).Return(nil, nil).AnyTimes()
	// Capture the record passed to Create; assert identity + details.
	cs.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, rec entity.ChangeRecord) error {
			assert.Equal(t, uri, rec.URI)
			assert.Equal(t, request.ID, rec.RequestID)
			assert.Equal(t, request.Queue, rec.Queue)
			assert.Equal(t, wantDetails, rec.Details)
			return nil
		},
	)

	controller := newTestController(t, ctrl, store, cs, nil)

	msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
	msg.Tenant = request.Queue
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	require.NoError(t, controller.Process(context.Background(), delivery))
}

func TestController_Process_StorageFailure(t *testing.T) {
	ctrl := gomock.NewController(t)

	mockReqStore := storagemock.NewMockRequestStore(ctrl)
	mockReqStore.EXPECT().Get(gomock.Any(), "123").Return(entity.Request{}, fmt.Errorf("db connection lost"))
	store := orchstoragemock.NewMockStorage(ctrl)
	store.EXPECT().GetRequestStore().Return(mockReqStore).AnyTimes()

	controller := newTestController(t, ctrl, store, newMockChangeStore(ctrl), nil)

	msg := entityqueue.NewMessage("123", requestIDPayload(t, "123"), "test-queue", nil)
	msg.Tenant = "test-queue"
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	err := controller.Process(context.Background(), delivery)
	require.Error(t, err)
	assert.False(t, errs.IsRetryable(err))
}

func TestController_Process_PublishFailure(t *testing.T) {
	ctrl := gomock.NewController(t)

	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{"github://github.example.com/uber/service/pull/1/789abc1234567890abcdef1234567890abcdef12"}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, _ := newMockStorage(ctrl, request)

	controller := newTestController(t, ctrl, store, newMockChangeStore(ctrl), fmt.Errorf("publish failed"))

	msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
	msg.Tenant = request.Queue
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	err := controller.Process(context.Background(), delivery)
	require.Error(t, err)
}

func TestController_InterfaceImplementation(t *testing.T) {
	ctrl := gomock.NewController(t)
	request := entity.Request{ID: "123", Queue: "test-queue"}
	store, _ := newMockStorage(ctrl, request)
	controller := newTestController(t, ctrl, store, newMockChangeStore(ctrl), nil)

	var _ consumer.Controller = controller
}

func TestController_Process_DuplicateDetection(t *testing.T) {
	const (
		queueName     = "test-queue"
		newRequestID  = queueName + "/123"
		dupRequestID  = queueName + "/100"
		uriA          = "github://github.example.com/uber/service/pull/1/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		uriB          = "github://github.example.com/uber/service/pull/2/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		anotherReqID  = queueName + "/050"
		orphanReqID   = queueName + "/999"
		terminalReqID = queueName + "/200"
	)

	tests := []struct {
		name            string
		requestURIs     []string                         // URIs on the new request; defaults to [uriA]
		byURI           map[string][]entity.ChangeRecord // GetByURI mock returns
		ownerLookup     map[string]entity.Request
		ownerNotFound   map[string]bool
		ownerErr        map[string]error
		wantDuplicateOf string // the in-flight request the new one duplicates; empty when it proceeds
		wantUnexpected  bool
	}{
		{
			name:  "no overlap proceeds",
			byURI: map[string][]entity.ChangeRecord{uriA: nil},
		},
		{
			name: "overlap with live in-flight request rejects the request",
			byURI: map[string][]entity.ChangeRecord{
				uriA: {{URI: uriA, RequestID: dupRequestID, Queue: queueName}},
			},
			ownerLookup: map[string]entity.Request{
				dupRequestID: {ID: dupRequestID, Queue: queueName, State: entity.RequestStateStarted, Version: 1},
			},
			wantDuplicateOf: dupRequestID,
		},
		{
			name: "overlap with terminal owner is skipped",
			byURI: map[string][]entity.ChangeRecord{
				uriA: {{URI: uriA, RequestID: terminalReqID, Queue: queueName}},
			},
			ownerLookup: map[string]entity.Request{
				terminalReqID: {ID: terminalReqID, Queue: queueName, State: entity.RequestStateLanded, Version: 5},
			},
		},
		{
			name: "overlap with orphan owner (ErrNotFound) is skipped",
			byURI: map[string][]entity.ChangeRecord{
				uriA: {{URI: uriA, RequestID: orphanReqID, Queue: queueName}},
			},
			ownerNotFound: map[string]bool{orphanReqID: true},
		},
		{
			name:        "multi-URI same owner deduped to single Get call",
			requestURIs: []string{uriA, uriB},
			byURI: map[string][]entity.ChangeRecord{
				uriA: {{URI: uriA, RequestID: dupRequestID, Queue: queueName}},
				uriB: {{URI: uriB, RequestID: dupRequestID, Queue: queueName}},
			},
			ownerLookup: map[string]entity.Request{
				dupRequestID: {ID: dupRequestID, Queue: queueName, State: entity.RequestStateValidated, Version: 2},
			},
			wantDuplicateOf: dupRequestID,
		},
		{
			name:        "first URI's owner is terminal, second URI's owner is live",
			requestURIs: []string{uriA, uriB},
			byURI: map[string][]entity.ChangeRecord{
				uriA: {{URI: uriA, RequestID: terminalReqID, Queue: queueName}},
				uriB: {{URI: uriB, RequestID: anotherReqID, Queue: queueName}},
			},
			ownerLookup: map[string]entity.Request{
				terminalReqID: {ID: terminalReqID, State: entity.RequestStateError, Version: 3},
				anotherReqID:  {ID: anotherReqID, State: entity.RequestStateProcessing, Version: 4},
			},
			wantDuplicateOf: anotherReqID,
		},
		{
			// Store doesn't exclude self; controller filters by RequestID and must not look up its own row.
			name: "self row in result is filtered (no Get call)",
			byURI: map[string][]entity.ChangeRecord{
				uriA: {{URI: uriA, RequestID: newRequestID, Queue: queueName}},
			},
		},
		{
			name: "self row mixed with live other returns the other",
			byURI: map[string][]entity.ChangeRecord{
				uriA: {
					{URI: uriA, RequestID: newRequestID, Queue: queueName},
					{URI: uriA, RequestID: dupRequestID, Queue: queueName},
				},
			},
			ownerLookup: map[string]entity.Request{
				dupRequestID: {ID: dupRequestID, Queue: queueName, State: entity.RequestStateStarted, Version: 1},
			},
			wantDuplicateOf: dupRequestID,
		},
		{
			name: "owner lookup unexpected error propagates",
			byURI: map[string][]entity.ChangeRecord{
				uriA: {{URI: uriA, RequestID: dupRequestID, Queue: queueName}},
			},
			ownerErr: map[string]error{
				dupRequestID: fmt.Errorf("db down"),
			},
			wantUnexpected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)

			uris := tt.requestURIs
			if uris == nil {
				uris = []string{uriA}
			}

			request := entity.Request{
				ID:           newRequestID,
				Queue:        queueName,
				Change:       change.Change{URIs: uris},
				LandStrategy: mergestrategy.MergeStrategyRebase,
				State:        entity.RequestStateStarted,
				Version:      1,
			}

			mockReqStore := storagemock.NewMockRequestStore(ctrl)
			// Get is called once for the initial load and, on a duplicate, once more
			// inside TerminateRequest before the terminal CAS.
			mockReqStore.EXPECT().Get(gomock.Any(), request.ID).Return(request, nil).AnyTimes()
			for id, req := range tt.ownerLookup {
				mockReqStore.EXPECT().Get(gomock.Any(), id).Return(req, nil)
			}
			for id := range tt.ownerNotFound {
				mockReqStore.EXPECT().Get(gomock.Any(), id).Return(entity.Request{}, storage.WrapNotFound(fmt.Errorf("missing")))
			}
			for id, e := range tt.ownerErr {
				mockReqStore.EXPECT().Get(gomock.Any(), id).Return(entity.Request{}, e)
			}
			if tt.wantDuplicateOf != "" {
				// A detected duplicate is terminated (Started → Error) rather than
				// dead-lettered, then the delivery is acked.
				mockReqStore.EXPECT().Update(gomock.Any(), requestWithState(request, entity.RequestStateError), int32(1), int32(2)).Return(nil)
			}
			store := orchstoragemock.NewMockStorage(ctrl)
			store.EXPECT().GetRequestStore().Return(mockReqStore).AnyTimes()

			cs := storagemock.NewMockChangeStore(ctrl)
			// One GetByURI per URI on the request, in order. Controller short-circuits on first
			// live duplicate, so .AnyTimes() lets unmatched URIs go un-queried.
			for _, u := range uris {
				cs.EXPECT().GetByURI(gomock.Any(), u).Return(tt.byURI[u], nil).MaxTimes(1)
			}
			// When no duplicate is found, the controller continues to fetch change info
			// and claims each fetched change via Create. Accept any Create.
			cs.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

			controller, logs := newTestControllerWithLogs(t, ctrl, store, cs, nil)

			msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
			msg.Tenant = request.Queue
			delivery := consumermock.NewMockDelivery(ctrl)
			delivery.EXPECT().Message().Return(msg).AnyTimes()
			delivery.EXPECT().Attempt().Return(1).AnyTimes()

			err := controller.Process(context.Background(), delivery)

			switch {
			case tt.wantUnexpected:
				require.Error(t, err)
				assert.False(t, errs.IsUserError(err), "owner lookup failure should not be a user error")
			case tt.wantDuplicateOf != "":
				// If we get an expected failure, the request is terminated, and the delivery acked (no error, no DLQ).
				// The terminal CAS is asserted via the UpdateState expectation above.
				require.NoError(t, err)
				require.NotEmpty(t, *logs)
				terminal := (*logs)[len(*logs)-1]
				assert.Equal(t, entity.RequestStatusError, terminal.Status)
				assert.Equal(t, tt.wantDuplicateOf, terminal.Metadata[entity.RequestLogMetadataKeyDuplicateOf])
			default:
				require.NoError(t, err)
			}
		})
	}
}

func TestController_Process_ChangeStoreQueryFailure(t *testing.T) {
	ctrl := gomock.NewController(t)

	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{"github://github.example.com/uber/service/pull/1/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, _ := newMockStorage(ctrl, request)

	cs := storagemock.NewMockChangeStore(ctrl)
	cs.EXPECT().GetByURI(gomock.Any(), gomock.Any()).Return(nil, fmt.Errorf("change store down"))

	controller := newTestController(t, ctrl, store, cs, nil)

	msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
	msg.Tenant = request.Queue
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	err := controller.Process(context.Background(), delivery)
	require.Error(t, err)
	assert.False(t, errs.IsUserError(err), "infra error should not be classified as user error")
}

// A request already in a terminal state (e.g. cancelled while the validate
// message was in flight) must be short-circuited before any extension is
// touched and before any publish happens. We verify this by registering a
// change store with NO expectations — gomock fails the test if it is called —
// and a publisher that returns an error if invoked.
func TestController_Process_TerminalShortCircuit(t *testing.T) {
	for _, state := range []entity.RequestState{
		entity.RequestStateCancelled,
		entity.RequestStateLanded,
		entity.RequestStateCancelling,
	} {
		t.Run(string(state), func(t *testing.T) {
			ctrl := gomock.NewController(t)

			request := entity.Request{
				ID:      "123",
				Queue:   "test-queue",
				State:   state,
				Version: 5,
			}
			store, _ := newMockStorage(ctrl, request)

			// No EXPECTs on change store: gomock will fail if it is called.
			cs := storagemock.NewMockChangeStore(ctrl)

			// Sentinel publish error: if Process publishes, it returns a non-nil err,
			// which the require.NoError below will catch.
			controller := newTestController(t, ctrl, store, cs, fmt.Errorf("should not publish"))

			msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
			msg.Tenant = request.Queue
			delivery := consumermock.NewMockDelivery(ctrl)
			delivery.EXPECT().Message().Return(msg).AnyTimes()
			delivery.EXPECT().Attempt().Return(1).AnyTimes()

			require.NoError(t, controller.Process(context.Background(), delivery))
		})
	}
}

func TestController_Process_CustomValidatorPasses(t *testing.T) {
	ctrl := gomock.NewController(t)

	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{"github://uber/service/pull/456/abcdef0123456789abcdef0123456789abcdef01"}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, _ := newMockStorage(ctrl, request)
	store.EXPECT().GetChangeStore().Return(newMockChangeStore(ctrl)).AnyTimes()

	logger := zaptest.NewLogger(t).Sugar()

	mockPub := queuemock.NewMockPublisher(ctrl)
	mockPub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockQ := queuemock.NewMockQueue(ctrl)
	mockQ.EXPECT().Publisher().Return(mockPub).AnyTimes()
	registry, err := consumer.NewTopicRegistry(
		[]consumer.TopicConfig{
			{Key: runwaymq.TopicKeyMergeConflictCheck, Name: "merge-conflict-check", Queue: mockQ},
			{Key: topickey.TopicKeyLog, Name: "log", Queue: mockQ},
		},
	)
	require.NoError(t, err)

	cpFactory := changeprovidermock.NewMockFactory(ctrl)
	cp := changeprovidermock.NewMockChangeProvider(ctrl)
	cp.EXPECT().Get(gomock.Any(), gomock.Any()).Return([]entity.ChangeInfo{
		{
			URI: "github://github.example.com/org/repo/pull/123/abcdef0123456789abcdef0123456789abcdef01",
			Details: entity.ChangeDetails{
				Author: entity.Author{
					Name:  "Test User",
					Email: "test@example.com",
				},
				ChangedFiles: []entity.ChangedFile{
					{Path: "main.go"},
				},
			},
		},
	}, nil).AnyTimes()

	cpFactory.EXPECT().For(gomock.Any()).Return(cp, nil).AnyTimes()

	mockValidator := validatormock.NewMockValidator(ctrl)
	// mockValidator returns nil - validation succeeded
	mockValidator.EXPECT().Validate(gomock.Any(), gomock.Any()).Return(nil)
	mockValidatorFactory := validatormock.NewMockFactory(ctrl)
	mockValidatorFactory.EXPECT().For(validator.Config{
		QueueName: request.Queue,
	}).Return(mockValidator, nil)

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	controller := NewController(logger, tally.NoopScope, storageFactory, registry, cpFactory, mockValidatorFactory, runwaymq.TopicKeyMergeConflictCheck, topickey.TopicKeyValidate, "orchestrator-validate")

	msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
	msg.Tenant = request.Queue
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	require.NoError(t, controller.Process(context.Background(), delivery))
}

func TestController_Process_CustomValidatorFails(t *testing.T) {
	ctrl := gomock.NewController(t)

	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{"github://uber/service/pull/456/abcdef0123456789abcdef0123456789abcdef01"}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, mockReqStore := newMockStorage(ctrl, request)
	store.EXPECT().GetChangeStore().Return(newMockChangeStore(ctrl)).AnyTimes()
	// A validator rejection terminates the request (Started → Error) rather than dead-lettering it.
	mockReqStore.EXPECT().Update(gomock.Any(), requestWithState(request, entity.RequestStateError), int32(1), int32(2)).Return(nil)

	logger := zaptest.NewLogger(t).Sugar()

	var gotLog entity.RequestLog
	mockPub := queuemock.NewMockPublisher(ctrl)
	mockPub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, msg entityqueue.Message) error {
			log, err := sqmq.UnmarshalRequestLog(msg.Payload)
			require.NoError(t, err)
			gotLog = log
			return nil
		},
	).AnyTimes()
	mockQ := queuemock.NewMockQueue(ctrl)
	mockQ.EXPECT().Publisher().Return(mockPub).AnyTimes()
	registry, err := consumer.NewTopicRegistry(
		[]consumer.TopicConfig{
			{Key: runwaymq.TopicKeyMergeConflictCheck, Name: "merge-conflict-check", Queue: mockQ},
			{Key: topickey.TopicKeyLog, Name: "log", Queue: mockQ},
		},
	)
	require.NoError(t, err)

	cpFactory := changeprovidermock.NewMockFactory(ctrl)
	cp := changeprovidermock.NewMockChangeProvider(ctrl)
	cp.EXPECT().Get(gomock.Any(), gomock.Any()).Return([]entity.ChangeInfo{
		{
			URI: "github://github.example.com/org/repo/pull/123/abcdef0123456789abcdef0123456789abcdef01",
			Details: entity.ChangeDetails{
				Author: entity.Author{
					Name:  "Test User",
					Email: "test@example.com",
				},
				ChangedFiles: []entity.ChangedFile{
					{Path: "main.go"},
				},
			},
		},
	}, nil).AnyTimes()

	cpFactory.EXPECT().For(gomock.Any()).Return(cp, nil).AnyTimes()

	mockValidator := validatormock.NewMockValidator(ctrl)
	mockValidator.EXPECT().Validate(gomock.Any(), gomock.Any()).Return(fmt.Errorf("%w: some validation error", validator.ErrRejected))
	mockValidatorFactory := validatormock.NewMockFactory(ctrl)
	mockValidatorFactory.EXPECT().For(validator.Config{
		QueueName: request.Queue,
	}).Return(mockValidator, nil)

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	controller := NewController(logger, tally.NoopScope, storageFactory, registry, cpFactory, mockValidatorFactory, runwaymq.TopicKeyMergeConflictCheck, topickey.TopicKeyValidate, "orchestrator-validate")

	msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
	msg.Tenant = request.Queue
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	// The delivery is acked (no error): an invalid request is an expected terminal
	// outcome, not a dead-letter, and the reason is preserved on the terminal log.
	require.NoError(t, controller.Process(context.Background(), delivery))
	assert.Equal(t, entity.RequestStatusError, gotLog.Status)
	assert.Equal(t, int32(2), gotLog.RequestVersion)
	assert.Contains(t, gotLog.LastError, "some validation error")
	assert.Equal(t, string(entity.FailureCategoryValidationRejected), gotLog.Metadata[entity.RequestLogMetadataKeyFailureCategory])
}

// A validator that could not validate has said nothing about the request, so
// the failure goes to the consumer's classifiers instead of terminating it.
func TestController_Process_CustomValidatorCannotValidate(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "plain failure", err: errors.New("policy service unreachable")},
		{name: "HTTP status", err: fmt.Errorf("read pull request: %w", phttp.NewStatusError(502, nil))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)

			request := entity.Request{
				ID:           "123",
				Queue:        "test-queue",
				Change:       change.Change{URIs: []string{"github://uber/service/pull/456/abcdef0123456789abcdef0123456789abcdef01"}},
				LandStrategy: mergestrategy.MergeStrategyRebase,
				State:        entity.RequestStateStarted,
				Version:      1,
			}
			// No Update and no claim Create are expected: the request must stay
			// live and unclaimed for the redelivery to validate it again.
			store, _ := newMockStorage(ctrl, request)
			cs := storagemock.NewMockChangeStore(ctrl)
			cs.EXPECT().GetByURI(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
			store.EXPECT().GetChangeStore().Return(cs).AnyTimes()

			var statuses []entity.RequestStatus
			mockPub := queuemock.NewMockPublisher(ctrl)
			mockPub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, _ string, msg entityqueue.Message) error {
					if log, err := sqmq.UnmarshalRequestLog(msg.Payload); err == nil {
						statuses = append(statuses, log.Status)
					}
					return nil
				},
			).AnyTimes()
			mockQ := queuemock.NewMockQueue(ctrl)
			mockQ.EXPECT().Publisher().Return(mockPub).AnyTimes()
			registry, err := consumer.NewTopicRegistry(
				[]consumer.TopicConfig{
					{Key: runwaymq.TopicKeyMergeConflictCheck, Name: "merge-conflict-check", Queue: mockQ},
					{Key: topickey.TopicKeyLog, Name: "log", Queue: mockQ},
				},
			)
			require.NoError(t, err)

			cpFactory := changeprovidermock.NewMockFactory(ctrl)
			cp := changeprovidermock.NewMockChangeProvider(ctrl)
			cp.EXPECT().Get(gomock.Any(), gomock.Any()).Return([]entity.ChangeInfo{
				{
					URI: "github://github.example.com/org/repo/pull/123/abcdef0123456789abcdef0123456789abcdef01",
					Details: entity.ChangeDetails{
						Author: entity.Author{
							Name:  "Test User",
							Email: "test@example.com",
						},
						ChangedFiles: []entity.ChangedFile{
							{Path: "main.go"},
						},
					},
				},
			}, nil).AnyTimes()

			cpFactory.EXPECT().For(gomock.Any()).Return(cp, nil).AnyTimes()
			mockValidator := validatormock.NewMockValidator(ctrl)
			mockValidator.EXPECT().Validate(gomock.Any(), gomock.Any()).Return(tt.err)
			mockValidatorFactory := validatormock.NewMockFactory(ctrl)
			mockValidatorFactory.EXPECT().For(validator.Config{QueueName: request.Queue}).Return(mockValidator, nil)

			storageFactory := orchstoragemock.NewMockFactory(ctrl)
			storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

			controller := NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory, registry, cpFactory, mockValidatorFactory, runwaymq.TopicKeyMergeConflictCheck, topickey.TopicKeyValidate, "orchestrator-validate")
			msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
			msg.Tenant = request.Queue
			delivery := consumermock.NewMockDelivery(ctrl)
			delivery.EXPECT().Message().Return(msg).AnyTimes()
			delivery.EXPECT().Attempt().Return(1).AnyTimes()

			err = controller.Process(context.Background(), delivery)

			require.ErrorIs(t, err, tt.err)
			assert.NotErrorIs(t, err, validator.ErrRejected)
			assert.NotContains(t, statuses, entity.RequestStatusError, "the request must not be terminated")
		})
	}
}

func TestController_Process_CustomValidatorFailure_TerminationPublishFails(t *testing.T) {
	ctrl := gomock.NewController(t)

	request := entity.Request{
		ID:           "123",
		Queue:        "test-queue",
		Change:       change.Change{URIs: []string{"github://uber/service/pull/456/abcdef0123456789abcdef0123456789abcdef01"}},
		LandStrategy: mergestrategy.MergeStrategyRebase,
		State:        entity.RequestStateStarted,
		Version:      1,
	}
	store, mockReqStore := newMockStorage(ctrl, request)
	store.EXPECT().GetChangeStore().Return(newMockChangeStore(ctrl)).AnyTimes()
	mockReqStore.EXPECT().Update(gomock.Any(), requestWithState(request, entity.RequestStateError), int32(1), int32(2)).Return(nil)

	mockPub := queuemock.NewMockPublisher(ctrl)
	// Fail only the terminal log. The "validating" entry this stage now emits on
	// the way in goes to the same topic, so failing every publish would abort
	// before validation ever ran and this test would stop covering termination.
	mockPub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, msg entityqueue.Message) error {
			entry, err := sqmq.UnmarshalRequestLog(msg.Payload)
			if err == nil && entry.Status == entity.RequestStatusError {
				return fmt.Errorf("publish boom")
			}
			return nil
		},
	).AnyTimes()
	mockQ := queuemock.NewMockQueue(ctrl)
	mockQ.EXPECT().Publisher().Return(mockPub).AnyTimes()
	registry, err := consumer.NewTopicRegistry(
		[]consumer.TopicConfig{
			{Key: runwaymq.TopicKeyMergeConflictCheck, Name: "merge-conflict-check", Queue: mockQ},
			{Key: topickey.TopicKeyLog, Name: "log", Queue: mockQ},
		},
	)
	require.NoError(t, err)

	cpFactory := changeprovidermock.NewMockFactory(ctrl)
	cp := changeprovidermock.NewMockChangeProvider(ctrl)
	cp.EXPECT().Get(gomock.Any(), gomock.Any()).Return([]entity.ChangeInfo{
		{
			URI: "github://github.example.com/org/repo/pull/123/abcdef0123456789abcdef0123456789abcdef01",
			Details: entity.ChangeDetails{
				Author: entity.Author{
					Name:  "Test User",
					Email: "test@example.com",
				},
				ChangedFiles: []entity.ChangedFile{
					{Path: "main.go"},
				},
			},
		},
	}, nil).AnyTimes()

	cpFactory.EXPECT().For(gomock.Any()).Return(cp, nil).AnyTimes()

	mockValidator := validatormock.NewMockValidator(ctrl)
	mockValidator.EXPECT().Validate(gomock.Any(), gomock.Any()).Return(fmt.Errorf("%w: some validation error", validator.ErrRejected))
	mockValidatorFactory := validatormock.NewMockFactory(ctrl)
	mockValidatorFactory.EXPECT().For(validator.Config{
		QueueName: request.Queue,
	}).Return(mockValidator, nil)

	storageFactory := orchstoragemock.NewMockFactory(ctrl)
	storageFactory.EXPECT().For(gomock.Any()).Return(store, nil).AnyTimes()

	controller := NewController(zaptest.NewLogger(t).Sugar(), tally.NoopScope, storageFactory, registry, cpFactory, mockValidatorFactory, runwaymq.TopicKeyMergeConflictCheck, topickey.TopicKeyValidate, "orchestrator-validate")
	msg := entityqueue.NewMessage(request.ID, requestIDPayload(t, request.ID), request.Queue, nil)
	msg.Tenant = request.Queue
	delivery := consumermock.NewMockDelivery(ctrl)
	delivery.EXPECT().Message().Return(msg).AnyTimes()
	delivery.EXPECT().Attempt().Return(1).AnyTimes()

	err = controller.Process(context.Background(), delivery)
	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to terminate rejected request")
}

func TestController_Reject_RecordsFailureCategory(t *testing.T) {
	tests := []struct {
		name     string
		category entity.FailureCategory
		metadata map[string]string
	}{
		{name: "duplicate", category: entity.FailureCategoryDuplicate, metadata: map[string]string{entity.RequestLogMetadataKeyDuplicateOf: "6"}},
		{name: "validation rejected", category: entity.FailureCategoryValidationRejected},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			request := entity.Request{ID: "7", Queue: "q", State: entity.RequestStateStarted, Version: 1}
			requests := storagemock.NewMockRequestStore(ctrl)
			requests.EXPECT().Get(gomock.Any(), request.ID).Return(request, nil)
			requests.EXPECT().Update(gomock.Any(), requestWithState(request, entity.RequestStateError), int32(1), int32(2)).Return(nil)
			store := orchstoragemock.NewMockStorage(ctrl)
			store.EXPECT().GetRequestStore().Return(requests).AnyTimes()
			var gotLog entity.RequestLog
			pub := queuemock.NewMockPublisher(ctrl)
			pub.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, msg entityqueue.Message) error {
				log, err := sqmq.UnmarshalRequestLog(msg.Payload)
				require.NoError(t, err)
				gotLog = log
				return nil
			})
			q := queuemock.NewMockQueue(ctrl)
			q.EXPECT().Publisher().Return(pub).AnyTimes()
			registry, err := consumer.NewTopicRegistry([]consumer.TopicConfig{{Key: topickey.TopicKeyLog, Name: "log", Queue: q}})
			require.NoError(t, err)
			controller := &Controller{registry: registry, metricsScope: tally.NoopScope}

			require.NoError(t, controller.reject(context.Background(), store, request.ID, "rejected", tt.category, tt.metadata))

			assert.Equal(t, "rejected", gotLog.LastError)
			assert.Equal(t, entity.StageMetadata(entity.FailureCategoryMetadata(tt.metadata, tt.category), entity.RequestStatusValidating), gotLog.Metadata)
		})
	}
}
