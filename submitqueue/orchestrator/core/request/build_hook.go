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

package request

import (
	"context"
	"fmt"
	"time"

	basehook "github.com/uber/submitqueue/api/base/hook"
	"github.com/uber/submitqueue/platform/consumer"
	platformhook "github.com/uber/submitqueue/platform/hook"
	"github.com/uber/submitqueue/submitqueue/core/hookevent"
	"github.com/uber/submitqueue/submitqueue/entity"
	orchstorage "github.com/uber/submitqueue/submitqueue/orchestrator/extension/storage"
)

// BuildAnnouncement is what AnnounceBuild reports beyond the build and its batch.
type BuildAnnouncement struct {
	Event hookevent.BuildEvent
	// URL is the build's web address, when the runner reported one.
	URL string
	// CancelledBy is set on a cancelled build SubmitQueue stopped.
	CancelledBy string
}

// PublishesBuildHooks reports whether registry has the hook topic AnnounceBuild
// publishes to, so a caller can skip the reads an announcement needs.
func PublishesBuildHooks(registry consumer.TopicRegistry) bool {
	_, ok := registry.Queue(basehook.TopicKeyHook)
	return ok
}

// AnnounceBuild publishes the request.build event for build, naming every
// request it applies with its changes: those of the batches path assumes land,
// in queue order, then batch's own. It is partitioned by build so one build's
// events keep their order. Registering the hook topic in registry is how a host opts
// in; without it nothing is published. The event id names the build and the
// event, so a caller republishing after a failure dedups into the first copy.
func AnnounceBuild(
	ctx context.Context,
	registry consumer.TopicRegistry,
	store orchstorage.Storage,
	batch entity.Batch,
	path entity.SpeculationPath,
	build entity.Build,
	announcement BuildAnnouncement,
) error {
	if !PublishesBuildHooks(registry) {
		return nil
	}
	var requestIDs []string
	for _, baseID := range path.Base() {
		base, err := store.GetBatchStore().Get(ctx, baseID)
		if err != nil {
			return fmt.Errorf("failed to get batch %s under build %s: %w", baseID, build.ID, err)
		}
		requestIDs = append(requestIDs, base.Contains...)
	}
	requestIDs = append(requestIDs, batch.Contains...)
	requests := make([]hookevent.BuildRequest, 0, len(requestIDs))
	for _, requestID := range requestIDs {
		request, err := store.GetRequestStore().Get(ctx, requestID)
		if err != nil {
			return fmt.Errorf("failed to get request %s of build %s: %w", requestID, build.ID, err)
		}
		requests = append(requests, hookevent.BuildRequest{ID: request.ID, ChangeURIs: request.Change.URIs})
	}
	event := hookevent.NewBuild(hookevent.Build{
		Queue:       batch.Queue,
		BatchID:     batch.ID,
		ID:          build.ID,
		PathID:      build.PathID,
		Attempt:     build.Attempt,
		URL:         announcement.URL,
		CancelledBy: announcement.CancelledBy,
		Requests:    requests,
	}, announcement.Event, time.Now().UnixMilli())
	return platformhook.Publish(ctx, registry, batch.Queue, event, build.ID)
}
