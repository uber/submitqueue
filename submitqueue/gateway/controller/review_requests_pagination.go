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

package controller

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"

	"github.com/uber/submitqueue/platform/base/change"

	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/storage"
)

type reviewRequestToken struct {
	Version          int              `json:"version"`
	Queue            string           `json:"queue"`
	ReviewURI        change.ReviewURI `json:"review_uri"`
	ChangeURI        string           `json:"change_uri"`
	ReceivedBeforeMs int64            `json:"received_before_ms"`
	LastReceivedAtMs int64            `json:"last_received_at_ms"`
	LastRequestID    string           `json:"last_request_id"`
}

func resolveReviewRequestRange(req entity.ListReviewRequestsRequest, receivedBeforeMs int64) (storage.ReviewRequestRange, error) {
	bounds := storage.ReviewRequestRange{ReviewURI: req.ReviewURI, ChangeURI: req.ChangeURI, ReceivedBeforeMs: receivedBeforeMs}
	if req.PageToken == "" {
		return bounds, nil
	}
	if len(req.PageToken) > 4096 {
		return bounds, fmt.Errorf("invalid review page token: %w", ErrInvalidRequest)
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(req.PageToken)
	if err != nil {
		return bounds, fmt.Errorf("invalid review page token: %w", ErrInvalidRequest)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var token reviewRequestToken
	if err := decoder.Decode(&token); err != nil {
		return bounds, fmt.Errorf("invalid review page token: %w", ErrInvalidRequest)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return bounds, fmt.Errorf("invalid review page token: %w", ErrInvalidRequest)
	}
	if token.Version != 2 || token.Queue != req.Queue || token.ReviewURI != req.ReviewURI || token.ChangeURI != req.ChangeURI || token.ReceivedBeforeMs <= 0 || token.LastReceivedAtMs <= 0 || token.LastReceivedAtMs >= token.ReceivedBeforeMs || token.LastRequestID == "" || len(token.LastRequestID) > maxStorageIdentifierBytes {
		return bounds, fmt.Errorf("page token does not match the review range: %w", ErrInvalidRequest)
	}
	bounds.ReceivedBeforeMs = token.ReceivedBeforeMs
	bounds.Before = storage.RequestReceiptCursor{ReceivedAtMs: token.LastReceivedAtMs, RequestID: token.LastRequestID}
	return bounds, nil
}

func encodeReviewRequestToken(token reviewRequestToken) (string, error) {
	raw, err := json.Marshal(token)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}
