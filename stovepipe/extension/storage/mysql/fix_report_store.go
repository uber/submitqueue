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

package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/uber/submitqueue/stovepipe/entity"
	"github.com/uber/submitqueue/stovepipe/extension/storage"
)

type fixReportStore struct {
	db    *sql.DB
	queue string
}

func (s *fixReportStore) Create(ctx context.Context, report entity.FixReport) error {
	if report.Queue != s.queue {
		return fmt.Errorf("fix report queue %q does not match store queue %q", report.Queue, s.queue)
	}
	if report.ReportID != "" {
		_, reportErr := s.db.ExecContext(ctx, `INSERT INTO fix_named_report (queue, executor_id, fix_id, report_id, payload_json) VALUES (?, ?, ?, ?, ?)`, s.queue, report.ExecutorID, report.FixID, report.ReportID, []byte(report.Payload))
		if reportErr != nil && !isDuplicateEntry(reportErr) {
			return fmt.Errorf("create named fix report: %w", reportErr)
		}
		// Repeat the progress-row insert on replay in case the first delivery stopped after storing the report.
		_, err := s.db.ExecContext(ctx, `INSERT INTO fix_report (queue, executor_id, fix_id) VALUES (?, ?, ?)`, s.queue, report.ExecutorID, report.FixID)
		if err != nil && !isDuplicateEntry(err) {
			return fmt.Errorf("initialize fix progress: %w", err)
		}
		if isDuplicateEntry(reportErr) {
			return storage.ErrAlreadyExists
		}
		return nil
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO fix_report (queue, executor_id, fix_id, payload_json) VALUES (?, ?, ?, ?)`,
		s.queue, report.ExecutorID, report.FixID, []byte(report.Payload))
	if isDuplicateEntry(err) {
		inserted, err := s.db.ExecContext(ctx, `UPDATE fix_report SET payload_json=? WHERE queue=? AND executor_id=? AND fix_id=? AND payload_json IS NULL`, []byte(report.Payload), s.queue, report.ExecutorID, report.FixID)
		if err != nil {
			return fmt.Errorf("record unnamed fix report: %w", err)
		}
		n, err := inserted.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return storage.ErrAlreadyExists
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("create fix report: %w", err)
	}
	return nil
}

func (s *fixReportStore) Get(ctx context.Context, executorID, fixID, reportID string) (entity.FixReport, error) {
	report := entity.FixReport{Queue: s.queue, ExecutorID: executorID, FixID: fixID, ReportID: reportID}
	var payload []byte
	var row *sql.Row
	if reportID == "" {
		row = s.db.QueryRowContext(ctx, `SELECT payload_json FROM fix_report WHERE queue=? AND executor_id=? AND fix_id=? AND payload_json IS NOT NULL`, s.queue, executorID, fixID)
	} else {
		row = s.db.QueryRowContext(ctx, `SELECT payload_json FROM fix_named_report WHERE queue=? AND executor_id=? AND fix_id=? AND report_id=?`, s.queue, executorID, fixID, reportID)
	}
	err := row.Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.FixReport{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.FixReport{}, fmt.Errorf("read fix report: %w", err)
	}
	report.Payload = payload
	return report, nil
}

func (s *fixReportStore) GetTrackingState(ctx context.Context, executorID, fixID string) (entity.FixTrackingState, error) {
	var snapshot entity.FixTrackingState
	var encoded []byte
	err := s.db.QueryRowContext(ctx, `SELECT tracking_state, tracking_version FROM fix_report WHERE queue=? AND executor_id=? AND fix_id=?`,
		s.queue, executorID, fixID).Scan(&encoded, &snapshot.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return entity.FixTrackingState{}, storage.WrapNotFound(err)
	}
	if err != nil {
		return entity.FixTrackingState{}, fmt.Errorf("read fix progress: %w", err)
	}
	if len(encoded) > 0 {
		if err := json.Unmarshal(encoded, &snapshot); err != nil {
			return entity.FixTrackingState{}, fmt.Errorf("decode fix progress: %w", err)
		}
	}
	return snapshot, nil
}

func (s *fixReportStore) UpdateTrackingState(ctx context.Context, executorID, fixID string, snapshot entity.FixTrackingState, oldVersion, newVersion int32) error {
	encoded, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("encode fix progress: %w", err)
	}
	result, err := s.db.ExecContext(ctx, `UPDATE fix_report SET tracking_state=?, tracking_version=?
		WHERE queue=? AND executor_id=? AND fix_id=? AND tracking_version=?`,
		encoded, newVersion, s.queue, executorID, fixID, oldVersion)
	if err != nil {
		return fmt.Errorf("update fix progress: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read updated fix progress count: %w", err)
	}
	if affected == 0 {
		return storage.ErrVersionMismatch
	}
	return nil
}

func (s *fixReportStore) AssociateRequest(ctx context.Context, executorID, fixID, requestID string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO fix_request (queue,executor_id,fix_id,request_id) VALUES (?,?,?,?)`, s.queue, executorID, fixID, requestID)
	if err != nil && !isDuplicateEntry(err) {
		return fmt.Errorf("associate request with fix: %w", err)
	}
	return nil
}

func (s *fixReportStore) ListRequests(ctx context.Context, executorID, fixID, afterID string, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("fix request page size must be positive")
	}
	rows, err := s.db.QueryContext(ctx, `SELECT request_id FROM fix_request WHERE queue=? AND executor_id=? AND fix_id=? AND request_id>? ORDER BY request_id LIMIT ?`, s.queue, executorID, fixID, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list requests for fix: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
