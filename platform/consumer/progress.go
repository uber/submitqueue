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

package consumer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/uber/submitqueue/platform/errs"
	"github.com/uber/submitqueue/platform/progress"
)

const maxProgressTimeoutMs = int64((1<<63 - 1) / time.Millisecond)

type visibilityProgress struct {
	mu             sync.Mutex
	extend         func(context.Context, int64) error
	windowMs       int64
	renewalTimeout time.Duration
	visibleUntil   time.Time
	failure        error
	now            func() time.Time
}

// NewVisibilityProgressReporter returns synchronous visibility checkpoints for one delivery.
// extend is supplied by the owner, receives milliseconds, and must honor ctx.
// Checkpoints refresh the window after roughly one third has elapsed.
// BeforeBlocking can reserve a longer window; neither method starts a goroutine.
// Reporting is not an ownership check or a replacement for processing deadlines.
func NewVisibilityProgressReporter(extend func(context.Context, int64) error, visibilityTimeoutMs int64) (progress.Reporter, error) {
	if extend == nil || visibilityTimeoutMs <= 0 || visibilityTimeoutMs > maxProgressTimeoutMs {
		return nil, fmt.Errorf("progress reporter requires an extension callback and a positive visibility timeout")
	}
	return &visibilityProgress{
		extend:         extend,
		windowMs:       visibilityTimeoutMs,
		renewalTimeout: time.Duration(visibilityTimeoutMs) * time.Millisecond / 3,
		now:            time.Now,
	}, nil
}

func (p *visibilityProgress) Checkpoint(ctx context.Context) error {
	window := time.Duration(p.windowMs) * time.Millisecond
	return p.reserve(ctx, window-p.renewalTimeout, p.windowMs)
}

func (p *visibilityProgress) BeforeBlocking(ctx context.Context, timeoutMs int64) error {
	if timeoutMs <= 0 || timeoutMs > maxProgressTimeoutMs-p.windowMs {
		return fmt.Errorf("blocking timeout must be positive and leave room for the visibility window")
	}
	required := time.Duration(timeoutMs)*time.Millisecond + p.renewalTimeout
	return p.reserve(ctx, required, timeoutMs+p.windowMs)
}

func (p *visibilityProgress) reserve(ctx context.Context, required time.Duration, extensionMs int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.failure != nil {
		return p.failure
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	now := p.now()
	if !p.visibleUntil.IsZero() && !now.Before(p.visibleUntil) {
		p.failure = errs.NewRetryableError(fmt.Errorf("visibility expired before the next progress checkpoint"))
		return p.failure
	}
	if !p.visibleUntil.IsZero() && now.Add(required).Before(p.visibleUntil) {
		return nil
	}

	renewalTimeout := p.renewalTimeout
	if !p.visibleUntil.IsZero() {
		renewalTimeout = min(renewalTimeout, p.visibleUntil.Sub(now))
	}
	renewCtx, cancel := context.WithTimeout(ctx, renewalTimeout)
	defer cancel()
	if err := p.extend(renewCtx, extensionMs); err != nil {
		p.failure = fmt.Errorf("extend visibility at progress checkpoint: %w", err)
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			p.failure = errs.NewRetryableError(p.failure)
		}
		return p.failure
	}
	// The database may apply the extension before the call returns.
	p.visibleUntil = now.Add(time.Duration(extensionMs) * time.Millisecond)
	return nil
}
