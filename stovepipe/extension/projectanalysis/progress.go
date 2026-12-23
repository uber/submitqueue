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

// Package projectanalysis defines the shared contracts for project analysis.
package projectanalysis

//go:generate mockgen -source=progress.go -destination=mock/progress_mock.go -package=mock

import (
	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/progress"
)

// AnalysisProgress supports checkpoints and blocking work for one delivery.
type AnalysisProgress interface {
	progress.Reporter
	progress.Waiter
}

// AnalysisProgressFactory creates independent progress for each delivery and supports concurrent calls.
type AnalysisProgressFactory interface {
	For(delivery consumer.Delivery) (AnalysisProgress, error)
}
