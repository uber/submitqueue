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

package entity

// QueueStatus is an observation of one configured queue's pause switches.
type QueueStatus struct {
	// Queue is the configured queue name.
	Queue string
	// RejectLands is true while new land requests are refused.
	RejectLands bool
	// FreezeProcessing is true while accepted requests are not advanced.
	FreezeProcessing bool
	// ObservedAtMs is the successful read time in Unix milliseconds, not the time the switches changed.
	ObservedAtMs int64
	// Reason is the optional operator-supplied pause message, visible to authorized queue viewers.
	Reason string
}
