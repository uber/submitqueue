// Copyright (c) 2027 Uber Technologies, Inc.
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

package git

import (
	"context"
	"fmt"
	"strings"

	mergestrategypb "github.com/uber/submitqueue/api/base/mergestrategy/protopb"
	runwaymq "github.com/uber/submitqueue/api/runway/messagequeue"
	"github.com/uber/submitqueue/platform/extension/gitworkspace"
	coremetrics "github.com/uber/submitqueue/platform/metrics"
)

// HasLanded implements merger.Merger. It waits for a Merge that is running in
// this merger. README.md explains why a dry run cannot answer this.
func (m *gitMerger) HasLanded(ctx context.Context, req *runwaymq.MergeRequest) (landed bool, retErr error) {
	op := coremetrics.Begin(m.metricsScope, "has_landed", coremetrics.LongLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	steps, err := m.resolveAndValidate(req)
	if err != nil {
		return false, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	closeWorkspace, err := m.openWorkspace(ctx)
	if err != nil {
		return false, err
	}
	defer closeWorkspace()

	tip, err := m.refetchTipSHA(ctx)
	if err != nil {
		return false, err
	}
	refs := stepChangeRefs(steps)
	if err := m.ensureObjects(ctx, refs); err != nil {
		return false, err
	}

	i := 0
	for _, step := range steps {
		for _, ref := range step.refs {
			i++
			held, err := m.targetHoldsChange(ctx, step.strategy, ref, tip)
			if err == nil && !held {
				held, err = m.isAncestorOfAny(ctx, ref, refs[i:])
			}
			if err != nil || !held {
				return false, err
			}
		}
	}
	return true, nil
}

func (m *gitMerger) targetHoldsChange(ctx context.Context, strategy mergestrategypb.Strategy, ref changeRef, tip string) (bool, error) {
	contained, err := m.isAncestor(ctx, ref.SHA, tip)
	if err != nil || contained || strategy == mergestrategypb.Strategy_MERGE || strategy == mergestrategypb.Strategy_PROMOTE {
		return contained, err
	}

	cmd, out, err := m.execGit("merge-tree", "--write-tree", "--allow-unrelated-histories", tip, ref.SHA)
	if err != nil {
		return false, err
	}
	switch out.ExitCode {
	case 0:
		tree, err := m.commitTreeSHA(ctx, tip)
		return strings.TrimSpace(out.Stdout) == tree, err
	case 1:
		return false, nil
	}
	return false, fmt.Errorf("git merge-tree %s %s: %w", tip, ref.SHA, gitworkspace.CommandFailure(ctx, cmd, out))
}

// isAncestorOfAny reports whether a later change was built on ref. The target
// then need not hold ref itself: the later change replaced it.
func (m *gitMerger) isAncestorOfAny(ctx context.Context, ref changeRef, later []changeRef) (bool, error) {
	for _, other := range later {
		contained, err := m.isAncestor(ctx, ref.SHA, other.SHA)
		if err != nil || contained {
			return contained, err
		}
	}
	return false, nil
}
