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

// Package tangoclient implements tango.ChangedTargetsClient over the Tango
// service's YARPC client. It is the only production package that imports
// Tango's generated types.
package tangoclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"

	"github.com/uber-go/tally"
	"github.com/uber/tango/tangopb"

	coremetrics "github.com/uber/submitqueue/platform/metrics"
	"github.com/uber/submitqueue/submitqueue/extension/conflict/tango"
)

// Config holds what Tango needs that a changed-targets request does not carry.
type Config struct {
	// Remote identifies the repository to Tango, in the form Tango is
	// configured with.
	Remote string

	// Strategy is how Tango computes the target graph of the base revision.
	Strategy tangopb.ComputationStrategy

	// IncludeNewDependencyTargets includes newly added direct dependencies if
	// the producer supplies both revisions' lists for changed existing targets.
	IncludeNewDependencyTargets bool

	// MetricsScope receives the client's metrics. Nil discards them.
	MetricsScope tally.Scope
}

type client struct {
	tangoClient  tangopb.TangoYARPCClient
	config       Config
	metricsScope tally.Scope
	metricsTags  []coremetrics.Tag
}

// New returns a ChangedTargetsClient that asks the Tango service behind
// tangoClient. It serves one repository, the one named by config.Remote.
// The server must map each response-local target ID to a consistent label
// across all metadata frames.
func New(tangoClient tangopb.TangoYARPCClient, config Config) tango.ChangedTargetsClient {
	scope := config.MetricsScope
	if scope == nil {
		scope = tally.NoopScope
	}
	return &client{
		tangoClient:  tangoClient,
		config:       config,
		metricsScope: scope.SubScope("tango_client"),
		metricsTags:  []coremetrics.Tag{coremetrics.NewTag("remote", config.Remote)},
	}
}

type changedTarget struct {
	localID  int32
	distance int32
}

func (c *client) ChangedTargets(ctx context.Context, request tango.ChangedTargetsRequest) (targets []tango.LabelDistance, retErr error) {
	op := coremetrics.Begin(c.metricsScope, "changed_targets", coremetrics.LongLatencyBuckets, c.metricsTags...)
	defer func() { op.Complete(retErr) }()

	stream, err := c.tangoClient.GetChangedTargets(ctx, &tangopb.GetChangedTargetsRequest{
		FirstRevision:  c.description(request.BaseRevision, nil),
		SecondRevision: c.description(request.BaseRevision, request.ChangeURIs),
		// max_distance defaults to 0, which would keep only the seeds.
		OutputConfig: &tangopb.OutputConfig{MaxDistance: -1},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to request changed targets: %w", err)
	}
	defer func() { _ = stream.CloseSend() }()

	// Only each target's local ID and distance are kept, so a response with
	// millions of targets is not buffered whole.
	var changed []changedTarget
	var addedDependencyIDs map[int32]struct{}
	if c.config.IncludeNewDependencyTargets {
		addedDependencyIDs = make(map[int32]struct{})
	}
	labels := map[int32]string{}
	sawMetadata := false
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("failed to receive changed targets: %w", err)
		}
		for _, target := range response.GetChangedTargets().GetChangedTargets() {
			var node *tangopb.OptimizedTarget
			changeType := target.GetChangeType()
			switch changeType {
			case tangopb.CHANGE_TYPE_NEW, tangopb.CHANGE_TYPE_CHANGED:
				node = target.GetNewTarget()
			case tangopb.CHANGE_TYPE_DELETED:
				node = target.GetOldTarget()
			default:
				return nil, fmt.Errorf("unsupported changed target type %s", changeType)
			}
			if node == nil {
				return nil, fmt.Errorf("changed target of type %s has no target", changeType)
			}
			changed = append(changed, changedTarget{localID: node.GetId(), distance: target.GetDistance()})
			if addedDependencyIDs != nil && changeType != tangopb.CHANGE_TYPE_DELETED {
				var before []int32 // A new target has no old dependencies.
				if changeType == tangopb.CHANGE_TYPE_CHANGED {
					old := target.GetOldTarget()
					if old == nil {
						return nil, fmt.Errorf("changed target %d has no old target for dependency comparison", node.GetId())
					}
					before = old.GetDirectDependencies()
				}
				collectAddedDependencyIDs(addedDependencyIDs, before, node.GetDirectDependencies())
			}
		}
		if metadata := response.GetMetadata(); metadata != nil {
			sawMetadata = true
			maps.Copy(labels, metadata.GetTargetIdMapping())
		}
	}

	if !sawMetadata {
		return nil, errors.New("changed targets response has no metadata")
	}
	addedDependencyLabels, err := resolveAddedDependencyLabels(addedDependencyIDs, labels)
	if err != nil {
		return nil, err
	}
	targets = make([]tango.LabelDistance, 0, len(changed)+len(addedDependencyLabels))
	for _, target := range changed {
		label := labels[target.localID]
		if label == "" {
			return nil, fmt.Errorf("no label for changed target %d", target.localID)
		}
		targets = append(targets, tango.LabelDistance{Label: label, Distance: target.distance})
		delete(addedDependencyLabels, label)
	}
	for label := range addedDependencyLabels {
		targets = append(targets, tango.LabelDistance{Label: label, Distance: 0})
	}
	return targets, nil
}

func collectAddedDependencyIDs(added map[int32]struct{}, before, after []int32) {
	if len(after) == 0 || slices.Equal(before, after) {
		return
	}
	previous := make(map[int32]struct{}, len(before))
	for _, id := range before {
		previous[id] = struct{}{}
	}
	for _, id := range after {
		if _, present := previous[id]; !present {
			added[id] = struct{}{}
		}
	}
}

func resolveAddedDependencyLabels(ids map[int32]struct{}, labels map[int32]string) (map[string]struct{}, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	resolved := make(map[string]struct{}, len(ids))
	for id := range ids {
		label := labels[id]
		if label == "" {
			return nil, fmt.Errorf("no label for added dependency %d", id)
		}
		resolved[label] = struct{}{}
	}
	return resolved, nil
}

func (c *client) description(baseRevision string, changeURIs []string) *tangopb.BuildDescription {
	requests := make([]*tangopb.Request, len(changeURIs))
	for i, uri := range changeURIs {
		requests[i] = &tangopb.Request{Url: uri}
	}
	return &tangopb.BuildDescription{
		Remote:   c.config.Remote,
		BaseSha:  baseRevision,
		Requests: requests,
		Strategy: c.config.Strategy,
	}
}
