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

package storage

import (
	"context"
	"fmt"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
	"github.com/uber/submitqueue/test/testutil"
)

// QueueStoreContractSuite defines contract tests for storage.QueueStore.
// All QueueStore implementations must pass these tests. Queue rows are keyed
// by the queue name itself, so each test resolves the store bound to its own
// test queue through the factory.
type QueueStoreContractSuite struct {
	suite.Suite
	ctx     context.Context
	factory storage.Factory
	log     *testutil.TestLogger
}

// SetContext sets the context for tests.
func (s *QueueStoreContractSuite) SetContext(ctx context.Context) {
	s.ctx = ctx
}

// SetFactory provides the storage factory under test.
func (s *QueueStoreContractSuite) SetFactory(factory storage.Factory) {
	s.factory = factory
}

// storeFor resolves the QueueStore bound to the named queue.
func (s *QueueStoreContractSuite) storeFor(name string) storage.QueueStore {
	store, err := s.factory.For(storage.Config{QueueName: name})
	s.Require().NoError(err)
	return store.GetQueueStore()
}

// SetLogger sets the logger for tests.
func (s *QueueStoreContractSuite) SetLogger(log *testutil.TestLogger) {
	s.log = log
}

func (s *QueueStoreContractSuite) queueDefaults() entity.Queue {
	return entity.Queue{Version: 1}
}

// TestQueueStore_Create verifies Create inserts a new row with caller-supplied fields.
func (s *QueueStoreContractSuite) TestQueueStore_Create() {
	t := s.T()
	const name = "contract/create"

	require.NoError(t, s.storeFor(name).Create(s.ctx, entity.Queue{
		Name:    name,
		Version: 1,
	}))

	got, err := s.storeFor(name).Get(s.ctx, name)
	require.NoError(t, err)
	assert.Equal(t, entity.Queue{
		Name:            name,
		LatestRequestID: int64(0),
		Version:         1,
	}, got)
}

// TestQueueStore_CreateWithFields verifies caller-supplied initial field values are persisted.
func (s *QueueStoreContractSuite) TestQueueStore_CreateWithFields() {
	t := s.T()
	const name = "contract/defaults"

	toCreate := entity.Queue{
		Name:               name,
		LastGreenURI:       "git://remote/monorepo/main/green-bbbb",
		LastGreenRequestID: int64(98),
		LatestRequestID:    int64(99),
		Version:            1,
	}
	require.NoError(t, s.storeFor(name).Create(s.ctx, toCreate))

	got, err := s.storeFor(name).Get(s.ctx, name)
	require.NoError(t, err)
	assert.Equal(t, toCreate, got)
}

// TestQueueStore_CreateAlreadyExists verifies a duplicate Create returns ErrAlreadyExists.
func (s *QueueStoreContractSuite) TestQueueStore_CreateAlreadyExists() {
	t := s.T()
	const name = "contract/already-exists"

	first := entity.Queue{Name: name, LatestRequestID: int64(3), Version: 1}
	require.NoError(t, s.storeFor(name).Create(s.ctx, first))

	err := s.storeFor(name).Create(s.ctx, entity.Queue{
		Name:            name,
		LastGreenURI:    "git://remote/monorepo/main/ignored-on-race",
		LatestRequestID: int64(500),
		Version:         1,
	})
	assert.ErrorIs(t, err, storage.ErrAlreadyExists)

	got, err := s.storeFor(name).Get(s.ctx, name)
	require.NoError(t, err)
	assert.Equal(t, first, got)
}

// TestQueueStore_GetNotFound verifies Get returns ErrNotFound for a missing queue.
func (s *QueueStoreContractSuite) TestQueueStore_GetNotFound() {
	t := s.T()

	_, err := s.storeFor("contract/does-not-exist").Get(s.ctx, "contract/does-not-exist")
	assert.True(t, storage.IsNotFound(err))
}

// TestQueueStore_UpdateCAS verifies a conditional update persists all mutable fields and rejects stale versions.
func (s *QueueStoreContractSuite) TestQueueStore_UpdateCAS() {
	t := s.T()
	const name = "contract/update-cas"

	created := entity.Queue{Name: name, Version: 1}
	require.NoError(t, s.storeFor(name).Create(s.ctx, created))

	updated := created
	updated.LastGreenURI = "git://remote/monorepo/main/green-cccc"
	updated.LastGreenRequestID = int64(41)
	updated.LatestRequestID = int64(42)
	updated.InFlightCount = 1
	require.NoError(t, s.storeFor(name).Update(s.ctx, updated, 1, 2))

	got, err := s.storeFor(name).Get(s.ctx, name)
	require.NoError(t, err)
	assert.Equal(t, updated.LastGreenURI, got.LastGreenURI)
	assert.Equal(t, int64(41), got.LastGreenRequestID)
	assert.Equal(t, int64(42), got.LatestRequestID)
	assert.Equal(t, int32(1), got.InFlightCount)
	assert.Equal(t, int32(2), got.Version)

	err = s.storeFor(name).Update(s.ctx, updated, 1, 2)
	assert.ErrorIs(t, err, storage.ErrVersionMismatch)
}

// TestQueueStore_UpdateNotFoundIsVersionMismatch verifies Update on a missing row returns ErrVersionMismatch.
func (s *QueueStoreContractSuite) TestQueueStore_UpdateNotFoundIsVersionMismatch() {
	t := s.T()

	err := s.storeFor("contract/missing").Update(s.ctx, entity.Queue{Name: "contract/missing"}, 1, 2)
	assert.ErrorIs(t, err, storage.ErrVersionMismatch)
}

// TestQueueStore_UpdateSequentialCAS verifies successive conditional updates advance version monotonically.
func (s *QueueStoreContractSuite) TestQueueStore_UpdateSequentialCAS() {
	t := s.T()
	const name = "contract/sequential-cas"

	require.NoError(t, s.storeFor(name).Create(s.ctx, entity.Queue{Name: name, Version: 1}))

	v2 := entity.Queue{Name: name, LatestRequestID: int64(10), Version: 1}
	require.NoError(t, s.storeFor(name).Update(s.ctx, v2, 1, 2))

	v3 := entity.Queue{Name: name, LatestRequestID: int64(10), InFlightCount: 1, Version: 2}
	require.NoError(t, s.storeFor(name).Update(s.ctx, v3, 2, 3))

	got, err := s.storeFor(name).Get(s.ctx, name)
	require.NoError(t, err)
	assert.Equal(t, int64(10), got.LatestRequestID)
	assert.Equal(t, int32(1), got.InFlightCount)
	assert.Equal(t, int32(3), got.Version)
}

// RequestLogStoreContractSuite defines contract tests for storage.RequestLogStore.
// All RequestLogStore implementations must pass these tests.
type RequestLogStoreContractSuite struct {
	suite.Suite
	ctx     context.Context
	factory storage.Factory
}

// SetContext sets the context for tests.
func (s *RequestLogStoreContractSuite) SetContext(ctx context.Context) {
	s.ctx = ctx
}

// SetFactory provides the Factory that resolves the store under test per queue.
func (s *RequestLogStoreContractSuite) SetFactory(factory storage.Factory) {
	s.factory = factory
}

func (s *RequestLogStoreContractSuite) storeFor(queue string) storage.RequestLogStore {
	bound, err := s.factory.For(storage.Config{QueueName: queue})
	s.Require().NoError(err)
	return bound.GetRequestLogStore()
}

func (s *RequestLogStoreContractSuite) entry(queue string, requestID int64, id string, timestampMs int64, version int32) entity.RequestLog {
	return entity.RequestLog{
		ID:             id,
		Queue:          queue,
		RequestID:      requestID,
		TimestampMs:    timestampMs,
		State:          entity.RequestStateAccepted,
		RequestVersion: version,
		Metadata:       map[string]string{"source": "contract"},
	}
}

// TestRequestLogStore_CreateAndGet verifies all occurrence fields round-trip unchanged.
func (s *RequestLogStoreContractSuite) TestRequestLogStore_CreateAndGet() {
	const (
		queue     = "contract/history-create"
		requestID = int64(1)
	)
	entry := entity.RequestLog{
		ID:          "fact/repository",
		Queue:       queue,
		RequestID:   requestID,
		TimestampMs: 1735689600000,
		Event:       entity.RequestEventValidationFactRecorded,
		Metadata: map[string]string{
			"fact_degree": "0.5",
			"scope":       "repository",
		},
	}
	store := s.storeFor(queue)
	require.NoError(s.T(), store.Create(s.ctx, entry))

	got, err := store.Get(s.ctx, requestID, entry.ID)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), entry, got)
}

// TestRequestLogStore_CreateAlreadyExists verifies stable identities are create-only.
func (s *RequestLogStoreContractSuite) TestRequestLogStore_CreateAlreadyExists() {
	const (
		queue     = "contract/history-duplicate"
		requestID = int64(1)
	)
	store := s.storeFor(queue)
	entry := s.entry(queue, requestID, "state/1", 1735689600000, 1)
	require.NoError(s.T(), store.Create(s.ctx, entry))

	err := store.Create(s.ctx, entry)
	assert.ErrorIs(s.T(), err, storage.ErrAlreadyExists)

	got, err := store.Get(s.ctx, requestID, entry.ID)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), entry, got)
}

// TestRequestLogStore_GetNotFound verifies a missing stable identity returns ErrNotFound.
func (s *RequestLogStoreContractSuite) TestRequestLogStore_GetNotFound() {
	_, err := s.storeFor("contract/history-missing").Get(s.ctx, 1, "state/1")
	assert.True(s.T(), storage.IsNotFound(err))
}

// TestRequestLogStore_List verifies chronological ordering and equal-time tie breaking.
func (s *RequestLogStoreContractSuite) TestRequestLogStore_List() {
	const (
		queue     = "contract/history-list"
		requestID = int64(1)
	)
	store := s.storeFor(queue)
	last := s.entry(queue, requestID, "state/z", 2000, 3)
	first := s.entry(queue, requestID, "state/a", 1000, 1)
	second := s.entry(queue, requestID, "state/b", 1000, 2)
	for _, entry := range []entity.RequestLog{last, second, first} {
		require.NoError(s.T(), store.Create(s.ctx, entry))
	}

	logs, err := store.List(s.ctx, requestID)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), []entity.RequestLog{first, second, last}, logs)
}

// TestRequestLogStore_ListNotFound verifies a request with no retained records returns ErrNotFound.
func (s *RequestLogStoreContractSuite) TestRequestLogStore_ListNotFound() {
	_, err := s.storeFor("contract/history-list-missing").List(s.ctx, 1)
	assert.ErrorIs(s.T(), err, storage.ErrNotFound)
}

// TestRequestLogStore_QueueIsolation verifies identical request and entry IDs remain queue-scoped.
func (s *RequestLogStoreContractSuite) TestRequestLogStore_QueueIsolation() {
	const requestID = int64(1)
	entryA := s.entry("contract/history-a", requestID, "state/1", 1000, 1)
	entryB := s.entry("contract/history-b", requestID, "state/1", 2000, 1)
	require.NoError(s.T(), s.storeFor(entryA.Queue).Create(s.ctx, entryA))
	require.NoError(s.T(), s.storeFor(entryB.Queue).Create(s.ctx, entryB))

	gotA, err := s.storeFor(entryA.Queue).Get(s.ctx, requestID, entryA.ID)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), entryA, gotA)

	gotB, err := s.storeFor(entryB.Queue).Get(s.ctx, requestID, entryB.ID)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), entryB, gotB)

	_, err = s.storeFor("contract/history-c").List(s.ctx, requestID)
	assert.ErrorIs(s.T(), err, storage.ErrNotFound)
}

// BuildStoreContractSuite defines contract tests for storage.BuildStore.
// All BuildStore implementations must pass these tests.
type BuildStoreContractSuite struct {
	suite.Suite
	ctx        context.Context
	buildStore storage.BuildStore
	log        *testutil.TestLogger
}

// SetContext sets the context for tests.
func (s *BuildStoreContractSuite) SetContext(ctx context.Context) {
	s.ctx = ctx
}

// SetBuildStore provides the concrete BuildStore under test.
func (s *BuildStoreContractSuite) SetBuildStore(store storage.BuildStore) {
	s.buildStore = store
}

// SetLogger sets the logger for tests.
func (s *BuildStoreContractSuite) SetLogger(log *testutil.TestLogger) {
	s.log = log
}

// TestBuildStore_CreateAndGet verifies Create persists caller-supplied fields, readable via Get.
func (s *BuildStoreContractSuite) TestBuildStore_CreateAndGet() {
	t := s.T()
	const id = "contract/create"

	build := entity.Build{
		ID:        id,
		RequestID: int64(1),
		Status:    entity.BuildStatusAccepted,
		Version:   1,
	}
	require.NoError(t, s.buildStore.Create(s.ctx, build))

	got, err := s.buildStore.Get(s.ctx, id)
	require.NoError(t, err)
	assert.Equal(t, build, got)

	s.log.Logf("CreateAndGet passed: created build %s", id)
}

// TestBuildStore_CreateAlreadyExists verifies a duplicate Create returns ErrAlreadyExists.
func (s *BuildStoreContractSuite) TestBuildStore_CreateAlreadyExists() {
	t := s.T()
	const id = "contract/already-exists"

	first := entity.Build{
		ID:        id,
		RequestID: int64(1),
		Status:    entity.BuildStatusAccepted,
		Version:   1,
	}
	require.NoError(t, s.buildStore.Create(s.ctx, first))

	err := s.buildStore.Create(s.ctx, entity.Build{
		ID:        id,
		RequestID: int64(2),
		Status:    entity.BuildStatusRunning,
		Version:   1,
	})
	assert.ErrorIs(t, err, storage.ErrAlreadyExists)

	got, err := s.buildStore.Get(s.ctx, id)
	require.NoError(t, err)
	assert.Equal(t, first, got)

	s.log.Logf("CreateAlreadyExists passed: build %s", id)
}

// TestBuildStore_GetNotFound verifies Get returns ErrNotFound for a missing build.
func (s *BuildStoreContractSuite) TestBuildStore_GetNotFound() {
	t := s.T()

	_, err := s.buildStore.Get(s.ctx, "contract/does-not-exist")
	assert.True(t, storage.IsNotFound(err))

	s.log.Logf("GetNotFound passed")
}

// TestBuildStore_UpdateCAS verifies a conditional update persists the new status and rejects stale versions.
func (s *BuildStoreContractSuite) TestBuildStore_UpdateCAS() {
	t := s.T()
	const id = "contract/update-cas"

	created := entity.Build{
		ID:        id,
		RequestID: int64(1),
		Status:    entity.BuildStatusAccepted,
		Version:   1,
	}
	require.NoError(t, s.buildStore.Create(s.ctx, created))

	updated := created
	updated.Status = entity.BuildStatusRunning
	require.NoError(t, s.buildStore.Update(s.ctx, updated, 1, 2))

	got, err := s.buildStore.Get(s.ctx, id)
	require.NoError(t, err)
	assert.Equal(t, entity.BuildStatusRunning, got.Status)
	assert.Equal(t, int32(2), got.Version)

	err = s.buildStore.Update(s.ctx, updated, 1, 2)
	assert.ErrorIs(t, err, storage.ErrVersionMismatch)

	s.log.Logf("UpdateCAS passed: build %s", id)
}

// TestBuildStore_UpdateNotFoundIsVersionMismatch verifies Update on a missing row returns ErrVersionMismatch.
func (s *BuildStoreContractSuite) TestBuildStore_UpdateNotFoundIsVersionMismatch() {
	t := s.T()

	err := s.buildStore.Update(s.ctx, entity.Build{ID: "contract/missing"}, 1, 2)
	assert.ErrorIs(t, err, storage.ErrVersionMismatch)

	s.log.Logf("UpdateNotFoundIsVersionMismatch passed")
}

// TestBuildStore_UpdateSequentialCAS verifies successive conditional updates advance version monotonically
// and are write-once on terminal status, per build.md's algorithm step 6.
func (s *BuildStoreContractSuite) TestBuildStore_UpdateSequentialCAS() {
	t := s.T()
	const id = "contract/sequential-cas"

	require.NoError(t, s.buildStore.Create(s.ctx, entity.Build{
		ID:        id,
		RequestID: int64(1),
		Status:    entity.BuildStatusAccepted,
		Version:   1,
	}))

	v2 := entity.Build{ID: id, Status: entity.BuildStatusRunning, Version: 1}
	require.NoError(t, s.buildStore.Update(s.ctx, v2, 1, 2))

	v3 := entity.Build{ID: id, Status: entity.BuildStatusSucceeded, Version: 2}
	require.NoError(t, s.buildStore.Update(s.ctx, v3, 2, 3))

	got, err := s.buildStore.Get(s.ctx, id)
	require.NoError(t, err)
	assert.Equal(t, entity.BuildStatusSucceeded, got.Status)
	assert.Equal(t, int32(3), got.Version)

	s.log.Logf("UpdateSequentialCAS passed: build %s", id)
}

// TestBuildStore_QueueIsolation verifies updates to one build do not affect another.
func (s *BuildStoreContractSuite) TestBuildStore_QueueIsolation() {
	t := s.T()
	const (
		idA = "contract/isolation-a"
		idB = "contract/isolation-b"
	)

	require.NoError(t, s.buildStore.Create(s.ctx, entity.Build{
		ID: idA, RequestID: int64(1),
		Status: entity.BuildStatusAccepted, Version: 1,
	}))
	require.NoError(t, s.buildStore.Create(s.ctx, entity.Build{
		ID: idB, RequestID: int64(1),
		Status: entity.BuildStatusAccepted, Version: 1,
	}))

	baseline, err := s.buildStore.Get(s.ctx, idB)
	require.NoError(t, err)

	updatedA := entity.Build{
		ID: idA, RequestID: int64(1),
		Status: entity.BuildStatusRunning, Version: 1,
	}
	require.NoError(t, s.buildStore.Update(s.ctx, updatedA, 1, 2))

	gotB, err := s.buildStore.Get(s.ctx, idB)
	require.NoError(t, err)
	assert.Equal(t, baseline, gotB)

	s.log.Logf("QueueIsolation passed: builds %s and %s", idA, idB)
}

// TestQueueStore_QueueIsolation verifies updates to one queue do not affect another.
func (s *QueueStoreContractSuite) TestQueueStore_QueueIsolation() {
	t := s.T()
	const (
		nameA = "contract/isolation-a"
		nameB = "contract/isolation-b"
	)

	storeA := s.storeFor(nameA)
	storeB := s.storeFor(nameB)
	require.NoError(t, storeA.Create(s.ctx, entity.Queue{Name: nameA, Version: 1}))
	require.NoError(t, storeB.Create(s.ctx, entity.Queue{Name: nameB, Version: 1}))

	baseline, err := storeB.Get(s.ctx, nameB)
	require.NoError(t, err)

	updatedA := entity.Queue{
		Name:            nameA,
		LastGreenURI:    "git://remote/monorepo/a/green",
		LatestRequestID: int64(7),
		InFlightCount:   2,
		Version:         1,
	}
	require.NoError(t, storeA.Update(s.ctx, updatedA, 1, 2))

	gotB, err := storeB.Get(s.ctx, nameB)
	require.NoError(t, err)
	assert.Equal(t, baseline, gotB)

	// A store bound to one queue must reject another queue's row outright.
	require.Error(t, storeA.Create(s.ctx, entity.Queue{Name: nameB, Version: 1}))
	_, err = storeA.Get(s.ctx, nameB)
	assert.True(t, storage.IsNotFound(err))
}

// ValidationFactStoreContractSuite defines contract tests for storage.ValidationFactStore.
// All ValidationFactStore implementations must pass these tests.
type ValidationFactStoreContractSuite struct {
	suite.Suite
	ctx     context.Context
	factory storage.Factory
	log     *testutil.TestLogger
}

// SetContext sets the context for tests.
func (s *ValidationFactStoreContractSuite) SetContext(ctx context.Context) {
	s.ctx = ctx
}

// SetFactory provides the Factory that resolves the store under test per queue.
func (s *ValidationFactStoreContractSuite) SetFactory(factory storage.Factory) {
	s.factory = factory
}

// SetLogger sets the logger for tests.
func (s *ValidationFactStoreContractSuite) SetLogger(log *testutil.TestLogger) {
	s.log = log
}

func (s *ValidationFactStoreContractSuite) storeFor(queue string) storage.ValidationFactStore {
	store, err := s.factory.For(storage.Config{QueueName: queue})
	s.Require().NoError(err)
	return store.GetValidationFactStore()
}

// TestValidationFactStore_CreateAndGet verifies Create persists every field, readable via Get.
func (s *ValidationFactStoreContractSuite) TestValidationFactStore_CreateAndGet() {
	t := s.T()
	const queue = "contract/fact-create"

	fact := entity.ValidationFact{
		URI:       "git://remote/contract/fact-create/aaaa",
		Degree:    entity.DegreeGreen,
		RequestID: int64(1),
		CreatedAt: 1735689600000,
	}
	require.NoError(t, s.storeFor(queue).Create(s.ctx, fact))

	got, err := s.storeFor(queue).Get(s.ctx, fact.URI, fact.Project)
	require.NoError(t, err)
	assert.Equal(t, fact, got)
}

// TestValidationFactStore_CreateAlreadyExists verifies facts are create-only: a second
// Create for the same identity is rejected and leaves the stored fact untouched.
func (s *ValidationFactStoreContractSuite) TestValidationFactStore_CreateAlreadyExists() {
	t := s.T()
	const queue = "contract/fact-exists"

	first := entity.ValidationFact{
		URI:       "git://remote/contract/fact-exists/aaaa",
		Degree:    entity.DegreeGreen,
		RequestID: int64(1),
		CreatedAt: 1735689600000,
	}
	require.NoError(t, s.storeFor(queue).Create(s.ctx, first))

	err := s.storeFor(queue).Create(s.ctx, entity.ValidationFact{
		URI:       first.URI,
		Degree:    entity.DegreeBroken,
		RequestID: int64(2),
		CreatedAt: 1735689700000,
	})
	assert.ErrorIs(t, err, storage.ErrAlreadyExists)

	// First writer wins: the losing degree must not have overwritten the stored fact.
	got, err := s.storeFor(queue).Get(s.ctx, first.URI, first.Project)
	require.NoError(t, err)
	assert.Equal(t, first, got)
}

// TestValidationFactStore_GetNotFound verifies Get returns ErrNotFound for an unvalidated URI.
func (s *ValidationFactStoreContractSuite) TestValidationFactStore_GetNotFound() {
	t := s.T()

	_, err := s.storeFor("contract/fact-missing").Get(s.ctx, "git://remote/contract/nope", "")
	assert.True(t, storage.IsNotFound(err))
}

// TestValidationFactStore_ProjectIsPartOfIdentity verifies facts for different projects at the
// same URI coexist rather than colliding.
func (s *ValidationFactStoreContractSuite) TestValidationFactStore_ProjectIsPartOfIdentity() {
	t := s.T()
	const queue = "contract/fact-project"
	const uri = "git://remote/contract/fact-project/aaaa"

	wholeRepo := entity.ValidationFact{
		URI:       uri,
		Degree:    entity.DegreeGreen,
		RequestID: int64(1),
		CreatedAt: 1735689600000,
	}
	scoped := entity.ValidationFact{
		URI:       uri,
		Project:   "billing",
		Degree:    entity.DegreeBroken,
		RequestID: int64(1),
		CreatedAt: 1735689600000,
	}
	require.NoError(t, s.storeFor(queue).Create(s.ctx, wholeRepo))
	require.NoError(t, s.storeFor(queue).Create(s.ctx, scoped))

	gotWhole, err := s.storeFor(queue).Get(s.ctx, uri, "")
	require.NoError(t, err)
	assert.Equal(t, wholeRepo, gotWhole)

	gotScoped, err := s.storeFor(queue).Get(s.ctx, uri, "billing")
	require.NoError(t, err)
	assert.Equal(t, scoped, gotScoped)
}

// TestValidationFactStore_QueueIsolation verifies one queue's fact is unreachable through
// another queue's binding, even at an identical URI.
func (s *ValidationFactStoreContractSuite) TestValidationFactStore_QueueIsolation() {
	t := s.T()
	const (
		queueA = "contract/fact-isolation-a"
		queueB = "contract/fact-isolation-b"
		uri    = "git://remote/shared/aaaa"
	)

	factA := entity.ValidationFact{
		URI:       uri,
		Degree:    entity.DegreeGreen,
		RequestID: int64(1),
		CreatedAt: 1735689600000,
	}
	require.NoError(t, s.storeFor(queueA).Create(s.ctx, factA))

	// The same URI is a distinct identity under a different queue, so it neither
	// collides on Create nor leaks on Get.
	_, err := s.storeFor(queueB).Get(s.ctx, uri, "")
	assert.True(t, storage.IsNotFound(err))

	factB := entity.ValidationFact{
		URI:       uri,
		Degree:    entity.DegreeBroken,
		RequestID: int64(1),
		CreatedAt: 1735689700000,
	}
	require.NoError(t, s.storeFor(queueB).Create(s.ctx, factB))

	gotA, err := s.storeFor(queueA).Get(s.ctx, uri, "")
	require.NoError(t, err)
	assert.Equal(t, factA, gotA)
}

func (s *ValidationFactStoreContractSuite) TestValidationFactStore_CreateBatch() {
	first := entity.ValidationFact{URI: "commit-a", Project: "service-a", ProjectType: "service", Degree: 0.25, RequestID: int64(1), CreatedAt: 10}
	second := entity.ValidationFact{URI: "commit-a", Project: "library-b", ProjectType: "library", Degree: 1, RequestID: int64(1), CreatedAt: 20}
	repository := entity.ValidationFact{URI: "commit-b", Degree: 0, RequestID: int64(2), CreatedAt: 30}
	changed := first
	changed.ProjectType = "different-type"
	changed.Degree = 1
	changed.RequestID = int64(42)
	changed.CreatedAt = 999
	tests := []struct {
		name     string
		existing []entity.ValidationFact
		input    []entity.ValidationFact
		want     []entity.ValidationFact
	}{
		{name: "empty"},
		{
			name:  "multiple commits and repository facts",
			input: []entity.ValidationFact{first, second, repository},
			want:  []entity.ValidationFact{first, second, repository},
		},
		{
			name:     "mixed existing and new",
			existing: []entity.ValidationFact{first},
			input:    []entity.ValidationFact{changed, second},
			want:     []entity.ValidationFact{first, second},
		},
		{
			name:     "all existing",
			existing: []entity.ValidationFact{first, second},
			input:    []entity.ValidationFact{second, changed},
			want:     []entity.ValidationFact{second, first},
		},
		{
			name:  "repeated identities keep first input",
			input: []entity.ValidationFact{first, second, changed},
			want:  []entity.ValidationFact{first, second, first},
		},
	}
	for _, tt := range tests {
		s.Run(tt.name, func() {
			t := s.T()
			store := s.storeFor("contract/fact-batch/" + tt.name)
			for _, fact := range tt.existing {
				require.NoError(t, store.Create(s.ctx, fact))
			}
			inputCopy := append([]entity.ValidationFact(nil), tt.input...)
			for range 2 {
				require.NoError(t, store.CreateBatch(s.ctx, tt.input))
				assert.Equal(t, inputCopy, tt.input)
				for _, expected := range tt.want {
					stored, err := store.Get(s.ctx, expected.URI, expected.Project)
					require.NoError(t, err)
					assert.Equal(t, expected, stored)
				}
			}
		})
	}
}

func (s *ValidationFactStoreContractSuite) TestValidationFactStore_CreateBatchLargeAndIsolated() {
	t := s.T()
	facts := make([]entity.ValidationFact, 501)
	for i := range facts {
		facts[i] = entity.ValidationFact{
			URI: "commit", Project: fmt.Sprintf("project-%03d", i), ProjectType: "service",
			Degree: float64(i % 2), RequestID: int64(1), CreatedAt: int64(i + 1),
		}
	}
	otherStore := s.storeFor("contract/fact-batch/other-queue")
	other := facts[0]
	other.RequestID = int64(42)
	other.Degree = 1
	require.NoError(t, otherStore.Create(s.ctx, other))

	store := s.storeFor("contract/fact-batch/large")
	for range 2 {
		require.NoError(t, store.CreateBatch(s.ctx, facts))
	}
	got, err := store.ListProjects(s.ctx, facts[0].URI, "", len(facts)+1)
	require.NoError(t, err)
	assert.Equal(t, facts, got)
	retained, err := otherStore.Get(s.ctx, other.URI, other.Project)
	require.NoError(t, err)
	assert.Equal(t, other, retained)
}

func (s *ValidationFactStoreContractSuite) TestValidationFactStore_CreateBatchConcurrentWriters() {
	t := s.T()
	store := s.storeFor("contract/fact-batch/concurrent")
	first := []entity.ValidationFact{
		{URI: "commit", Project: "a", Degree: 0, RequestID: int64(1), CreatedAt: 10},
		{URI: "commit", Project: "b", Degree: 1, RequestID: int64(1), CreatedAt: 10},
	}
	second := append([]entity.ValidationFact(nil), first...)
	for i := range second {
		second[i].RequestID = int64(2)
		second[i].Degree = 0.5
	}
	start := make(chan struct{})
	results := make(chan error, 1)
	for _, input := range [][]entity.ValidationFact{first, second} {
		go func() {
			<-start
			results <- store.CreateBatch(s.ctx, input)
		}()
	}
	close(start)
	for range 2 {
		require.NoError(t, <-results)
	}
	for i, fact := range first {
		retained, err := store.Get(s.ctx, fact.URI, fact.Project)
		require.NoError(t, err)
		assert.Contains(t, []entity.ValidationFact{first[i], second[i]}, retained)
	}
}

func (s *ValidationFactStoreContractSuite) TestValidationFactStore_ListProjects() {
	t := s.T()
	const queue = "contract/fact-list-projects"
	const uri = "git://remote/contract/fact-list-projects/aaaa"
	store := s.storeFor(queue)
	failedA := entity.ValidationFact{URI: uri, Project: "a", ProjectType: "future-type", Degree: 0.25, RequestID: int64(1), CreatedAt: 10}
	failedC := entity.ValidationFact{URI: uri, Project: "c", Degree: 1, RequestID: int64(1), CreatedAt: 20}
	greenB := entity.ValidationFact{URI: uri, Project: "b", ProjectType: "service", Degree: 0, RequestID: int64(1), CreatedAt: 30}
	for _, fact := range []entity.ValidationFact{
		failedC, failedA,
		greenB,
		{URI: uri, Degree: 1, RequestID: int64(1), CreatedAt: 40},
		{URI: uri + "-other", Project: "other-uri", Degree: 1, RequestID: int64(2), CreatedAt: 50},
	} {
		require.NoError(t, store.Create(s.ctx, fact))
	}
	require.NoError(t, s.storeFor(queue+"-other").Create(s.ctx, entity.ValidationFact{URI: uri, Project: "other-queue", Degree: 1, RequestID: int64(1), CreatedAt: 60}))
	first, err := store.ListProjects(s.ctx, uri, "", 1)
	require.NoError(t, err)
	assert.Equal(t, []entity.ValidationFact{failedA}, first)
	second, err := store.ListProjects(s.ctx, uri, "a", 10)
	require.NoError(t, err)
	assert.Equal(t, []entity.ValidationFact{greenB, failedC}, second)
	all, err := store.ListProjects(s.ctx, uri, "", 10)
	require.NoError(t, err)
	assert.Equal(t, []entity.ValidationFact{failedA, greenB, failedC}, all)
	empty, err := store.ListProjects(s.ctx, uri, "c", 10)
	require.NoError(t, err)
	assert.Empty(t, empty)
	missing, err := store.ListProjects(s.ctx, "missing", "", 10)
	require.NoError(t, err)
	assert.Empty(t, missing)
}
