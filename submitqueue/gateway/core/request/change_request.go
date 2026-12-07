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

	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
	"github.com/uber/submitqueue/submitqueue/gateway/core/changeidentity"
)

func ensureChangeRequestMappings(ctx context.Context, store storage.ChangeRequestStore, summary entity.RequestSummary) error {
	seen := make(map[string]struct{})
	for _, uri := range summary.ChangeURIs {
		logical, version, err := changeidentity.ParsePinned(uri)
		if err != nil {
			continue
		}
		for _, scopeVersion := range []string{"", version} {
			key := logical + "\x00" + scopeVersion
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			mapping := entity.ChangeRequest{Queue: summary.Queue, ChangeURI: logical, ChangeVersion: scopeVersion, ReceivedAtMs: summary.ReceivedAtMs, RequestID: summary.RequestID}
			if err := store.Create(ctx, mapping); err != nil && !errors.Is(err, storage.ErrAlreadyExists) {
				return fmt.Errorf("failed to ensure logical-change mapping request_id=%q: %w", summary.RequestID, err)
			}
		}
	}
	return nil
}
