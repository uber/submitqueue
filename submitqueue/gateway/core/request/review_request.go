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

package request

import (
	"context"
	"errors"
	"fmt"

	"github.com/uber/submitqueue/platform/base/change"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
)

func ensureReviewRequestMappings(ctx context.Context, store storage.ReviewRequestStore, parser change.ReviewURIParser, summary entity.RequestSummary) error {
	seen := make(map[string]struct{})
	for _, uri := range summary.ChangeURIs {
		reviewURI, err := parser.ParseReviewURI(uri)
		if err != nil {
			continue
		}
		for _, exactURI := range []string{"", uri} {
			key := string(reviewURI) + "\x00" + exactURI
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			mapping := entity.ReviewRequest{Queue: summary.Queue, ReviewURI: reviewURI, ChangeURI: exactURI, ReceivedAtMs: summary.ReceivedAtMs, RequestID: summary.RequestID}
			if err := store.Create(ctx, mapping); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
				return fmt.Errorf("failed to ensure review mapping request_id=%q: %w", summary.RequestID, err)
			}
		}
	}
	return nil
}
