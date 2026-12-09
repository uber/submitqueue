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

// Package fixhistory joins accepted requests and verified changes into immutable history occurrences.
package fixhistory

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/uber/submitqueue/stovepipe/core/requestlog"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const requestPageSize = 100

// AssociateAcceptedFix retains fix-level acceptance and any changes already observed for the request.
func AssociateAcceptedFix(ctx context.Context, store storage.Storage, logs requestlog.Materializer, request entity.Request, executorID, fixID string) error {
	results := store.GetFixReportStore()
	if err := results.AssociateRequest(ctx, executorID, fixID, request.ID); err != nil {
		return err
	}
	identity, err := json.Marshal([]string{executorID, fixID})
	if err != nil {
		return err
	}
	dispatched := requestlog.NewRequestEventLog(request, entity.RequestEventFixDispatched, fmt.Sprintf("%x", sha256.Sum256(identity)), map[string]string{
		requestlog.MetadataKeyExecutorID: executorID,
		requestlog.MetadataKeyFixID:      fixID,
	})
	if err := logs.PersistLog(ctx, store, dispatched); err != nil {
		return err
	}
	current, err := results.GetTrackingState(ctx, executorID, fixID)
	if storage.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return appendAvailability(ctx, store, logs, request, executorID, fixID, current.Availability)
}

// ProjectAvailability is replayable after a successful CAS or a partially written page. Late associations backfill themselves.
func ProjectAvailability(ctx context.Context, store storage.Storage, logs requestlog.Materializer, queue, executorID, fixID string, available map[string]entity.FixAvailability) error {
	if len(available) == 0 {
		return nil
	}
	results := store.GetFixReportStore()
	after := ""
	for {
		ids, err := results.ListRequests(ctx, executorID, fixID, after, requestPageSize)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := appendAvailability(ctx, store, logs, entity.Request{Queue: queue, ID: id}, executorID, fixID, available); err != nil {
				return err
			}
		}
		if len(ids) < requestPageSize {
			return nil
		}
		after = ids[len(ids)-1]
	}
}

func appendAvailability(ctx context.Context, store storage.Storage, logs requestlog.Materializer, request entity.Request, executorID, fixID string, available map[string]entity.FixAvailability) error {
	for url, first := range available {
		identity, err := json.Marshal([]string{executorID, fixID, url})
		if err != nil {
			return err
		}
		occurrence := requestlog.NewRequestEventLog(request, entity.RequestEventFixAvailable, fmt.Sprintf("%x", sha256.Sum256(identity)), map[string]string{
			requestlog.MetadataKeyExecutorID:   executorID,
			requestlog.MetadataKeyFixID:        fixID,
			requestlog.MetadataKeyChangeURL:    url,
			requestlog.MetadataKeyChangeReused: strconv.FormatBool(first.Reused),
		})
		if err := logs.PersistLog(ctx, store, occurrence); err != nil {
			return err
		}
	}
	return nil
}
