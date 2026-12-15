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

package entity

import (
	"fmt"

	"github.com/uber/submitqueue/platform/base/change"
)

// RequestURI maps one exact original Change URI in its review to one received request.
type RequestURI struct {
	// ReviewURI is the fully scoped review of the pinned change.
	ReviewURI change.ReviewURI
	// ChangeURI is the byte-exact original pinned Change URI.
	ChangeURI string
	// Queue is the name of the queue the request was received into.
	Queue string
	// ReceivedAtMs is the immutable receipt timestamp in Unix milliseconds.
	ReceivedAtMs int64
	// RequestID is the canonical decimal request identifier, unique within Queue.
	RequestID string
}

// ValidateRequestURILengths checks the gateway's byte bounds without interpreting either URI.
func ValidateRequestURILengths(reviewURI change.ReviewURI, changeURI string) error {
	if len(reviewURI) < 1 || len(reviewURI) > 255 || len(changeURI) < 1 || len(changeURI) > 255 {
		return fmt.Errorf("Review URI and Change URI each require 1..255 bytes")
	}
	return nil
}
