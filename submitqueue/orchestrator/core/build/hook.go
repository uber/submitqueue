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

// Package build holds orchestrator logic shared by the controllers that start
// and follow builds.
package build

import (
	"context"
	"time"

	basehook "github.com/uber/submitqueue/api/base/hook"
	"github.com/uber/submitqueue/platform/consumer"
	platformhook "github.com/uber/submitqueue/platform/hook"
	"github.com/uber/submitqueue/submitqueue/core/hookevent"
	"github.com/uber/submitqueue/submitqueue/entity"
)

// AnnounceBuildStatus publishes build.status_changed for build's current status,
// partitioned by build so one build's events keep their order. url is the
// build's web address, or empty before the runner reports one. Registering the
// hook topic in registry is how a host opts in; without it nothing is published.
// Callers treat a failure as best effort: hook events never hold up a build.
func AnnounceBuildStatus(ctx context.Context, registry consumer.TopicRegistry, queue string, build entity.Build, url string) error {
	if _, ok := registry.Queue(basehook.TopicKeyHook); !ok {
		return nil
	}
	event := hookevent.NewBuildStatusChanged(queue, build, url, time.Now().UnixMilli())
	return platformhook.Publish(ctx, registry, queue, event, build.ID)
}
