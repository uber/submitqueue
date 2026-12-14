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

// Package greenproject maintains the ordered projection of explicit project greens.
package greenproject

import (
	"context"
	"errors"
	"fmt"

	"github.com/uber/submitqueue/stovepipe/extension/sourcecontrol"
)

// ErrInvalidTrunkPosition indicates a provider violated the position contract.
var ErrInvalidTrunkPosition = errors.New("invalid trunk position")

// LocateTrunkCommit resolves and checks the ordering metadata returned by a provider.
func LocateTrunkCommit(ctx context.Context, source sourcecontrol.SourceControl, uri string) (sourcecontrol.TrunkPosition, error) {
	position, err := source.TrunkPosition(ctx, uri)
	if err != nil {
		return sourcecontrol.TrunkPosition{}, fmt.Errorf("locate trunk commit %q: %w", uri, err)
	}
	if len(position.Lineage) == 0 || len(position.Lineage) > sourcecontrol.MaxTrunkLineageBytes || position.Position <= 0 {
		return sourcecontrol.TrunkPosition{}, fmt.Errorf("source control position for %q: %w", uri, ErrInvalidTrunkPosition)
	}
	return position, nil
}
