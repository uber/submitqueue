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

package request

import (
	"context"
	"fmt"
	"maps"

	"github.com/uber/submitqueue/platform/consumer"
	"github.com/uber/submitqueue/submitqueue/entity"
)

// resentTerminalLogMetadata copies metadata and marks the copy resent.
func resentTerminalLogMetadata(metadata map[string]string) map[string]string {
	resent := make(map[string]string, len(metadata)+1)
	maps.Copy(resent, metadata)
	resent[entity.RequestLogMetadataKeyResent] = "true"
	return resent
}

// ResendTerminalRequestLog resends the request's terminal status without another state write, marked resent.
// lastError and metadata are what the caller knows of the finish, empty when it knows nothing. The gateway
// keeps the details that reached it first and only fills those it lacks, so a resend never rewrites them.
func ResendTerminalRequestLog(ctx context.Context, registry consumer.TopicRegistry, request entity.Request, lastError string, metadata map[string]string) error {
	status, err := terminalStateToStatus(request.State)
	if err != nil {
		return err
	}
	logEntry := entity.NewRequestStatusLog(request.Queue, request.ID, status, request.Version, lastError, resentTerminalLogMetadata(metadata))
	if err := PublishLog(ctx, registry, logEntry, request.ID, ""); err != nil {
		return fmt.Errorf("failed to publish request log for %s: %w", request.ID, err)
	}
	return nil
}
