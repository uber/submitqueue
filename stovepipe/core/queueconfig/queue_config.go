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

package queueconfig

import (
	"fmt"

	"github.com/uber/submitqueue/platform/base/identifier"
)

// QueueConfig is an immutable, resolved configuration for a validation queue.
type QueueConfig struct {
	// Name is the unique queue slug (1–64 ASCII characters from [a-z0-9_-]).
	Name string `json:"name" yaml:"name"`

	// Stages contains configuration grouped by pipeline stage.
	Stages Stages `json:"stages" yaml:"stages"`
}

// Validate checks queue identity and stage configuration constraints.
func (c QueueConfig) Validate() error {
	if err := identifier.ValidateQueueName(c.Name); err != nil {
		return fmt.Errorf("invalid queue name: %w", err)
	}

	if err := c.Stages.Validate(); err != nil {
		return fmt.Errorf("queue %q: %w", c.Name, err)
	}

	return nil
}
