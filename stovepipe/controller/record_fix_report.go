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

//go:generate mockgen -source=record_fix_report.go -destination=mock/record_fix_report_mock.go -package=mock

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/platform/publish"
	mq "github.com/uber/submitqueue/stovepipe/core/messagequeue"
	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

const maxFixReportBytes = 256 * 1024

// RecordFixReportController records a report independently of submission persistence.
type RecordFixReportController interface {
	RecordFixReport(context.Context, entity.FixReport) error
}

type recordFixReportController struct {
	stores   storage.Factory
	registry consumer.TopicRegistry
	queues   map[string]struct{}
}

// NewRecordFixReportController restricts report writes to configured queues.
func NewRecordFixReportController(stores storage.Factory, configuredQueues []string, registry consumer.TopicRegistry) RecordFixReportController {
	queues := make(map[string]struct{}, len(configuredQueues))
	for _, queue := range configuredQueues {
		queues[queue] = struct{}{}
	}
	return &recordFixReportController{stores: stores, queues: queues, registry: registry}
}

func (c *recordFixReportController) RecordFixReport(ctx context.Context, report entity.FixReport) error {
	if report.Queue == "" || len(report.Queue) > 255 {
		return fmt.Errorf("queue must be nonempty and at most 255 bytes: %w", ErrInvalidRequest)
	}
	if _, ok := c.queues[report.Queue]; !ok {
		return fmt.Errorf("queue %q is not configured: %w", report.Queue, ErrInvalidRequest)
	}
	if report.ExecutorID == "" || len(report.ExecutorID) > 128 || report.FixID == "" || len(report.FixID) > 255 {
		return fmt.Errorf("executor and fix IDs must be nonempty and at most 128 and 255 bytes respectively: %w", ErrInvalidRequest)
	}
	if len(report.ReportID) > 255 || !utf8.ValidString(report.ReportID) {
		return fmt.Errorf("report ID must be valid UTF-8 and at most 255 bytes: %w", ErrInvalidRequest)
	}
	if len(report.Payload) > maxFixReportBytes {
		return fmt.Errorf("report payload exceeds %d bytes: %w", maxFixReportBytes, ErrInvalidRequest)
	}
	payload := bytes.TrimSpace(report.Payload)
	var compact bytes.Buffer
	if len(payload) == 0 || payload[0] != '{' || !utf8.Valid(payload) || json.Compact(&compact, report.Payload) != nil {
		return fmt.Errorf("report payload must be a JSON object: %w", ErrInvalidRequest)
	}
	report.Payload = compact.Bytes()
	queueStore, err := c.stores.For(storage.Config{QueueName: report.Queue})
	if err != nil {
		return fmt.Errorf("resolve fix report storage: %w", err)
	}
	store := queueStore.GetFixReportStore()
	if err := store.Create(ctx, report); err != nil {
		if !errors.Is(err, storage.ErrAlreadyExists) {
			return err
		}
		current, err := store.Get(ctx, report.ExecutorID, report.FixID, report.ReportID)
		if err != nil {
			return err
		}
		if !bytes.Equal(current.Payload, report.Payload) {
			return fmt.Errorf("different report already recorded for executor %q fix %q: %w", report.ExecutorID, report.FixID, storage.ErrAlreadyExists)
		}
	}
	if err := c.publishFixTracking(ctx, report); err != nil {
		return fmt.Errorf("enqueue fix tracking: %w", err)
	}
	return nil
}

func (c *recordFixReportController) publishFixTracking(ctx context.Context, report entity.FixReport) error {
	payload, err := mq.Marshal(&mq.FixTrack{QueueName: report.Queue, ExecutorId: report.ExecutorID, FixId: report.FixID, ReportId: report.ReportID})
	if err != nil {
		return fmt.Errorf("marshal fix identity: %w", err)
	}
	// A held report blocks its partition. Key work by occurrence so sibling jobs can progress independently.
	encodedID := fmt.Appendf(nil, "%q/%q", report.ExecutorID, report.FixID)
	if report.ReportID != "" {
		encodedID = fmt.Appendf(encodedID, "/%q", report.ReportID)
	}
	identity := fmt.Sprintf("%x", sha256.Sum256(encodedID))
	return publish.Message(ctx, c.registry, mq.TopicKeyFixTrack, publish.MessageParams{Tenant: report.Queue, PartitionKey: identity, ID: publish.IntentID(identity, "report-recorded"), Payload: payload})
}
