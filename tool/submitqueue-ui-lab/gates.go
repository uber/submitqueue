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

package main

import (
	"context"
	"errors"
	"path/filepath"
	"regexp"
	"time"

	basemq "github.com/uber/submitqueue/platform/base/messagequeue"
	"github.com/uber/submitqueue/platform/extension/consumergate"
	gatefile "github.com/uber/submitqueue/platform/extension/consumergate/file"
)

var (
	gateGroups  = []string{"runway-mergeconflictcheck", "runway-merge"}
	holdPattern = regexp.MustCompile(`^hold-[0-9a-f]{24}$`)
)

// gateScope identifies one Runway gate for a tenant-scoped partition.
type gateScope struct {
	// Group is the stable consumer group of the gated Runway stage.
	Group string `json:"group"`
	// Tenant is the sandbox queue tenant.
	Tenant string `json:"tenant"`
	// Partition is the exact partition key within Tenant.
	Partition string `json:"partition"`
}

// gateObservation separates configured gate state from a snapshot of parked deliveries.
type gateObservation struct {
	// gateScope identifies the partition to which both observations apply.
	gateScope
	// State is open, closed at this scope, or blocked by a broader closure.
	State string `json:"configured_state"`
	// HoldID identifies the exact lab-owned closure required to reopen this gate.
	HoldID string `json:"hold_id,omitempty"`
	// HeldAtMs is the closure time in Unix milliseconds, absent for a broader closure.
	HeldAtMs int64 `json:"held_at_ms,omitempty"`
	// Parcels contains observed deliveries, not a guarantee they still wait.
	Parcels []parkObservation `json:"observed_parked"`
	// ObservationUnavailable means the parked records could not be read.
	ObservationUnavailable bool `json:"park_observation_unavailable,omitempty"`
	// Truncated means the scoped parked records exceeded the response limit.
	Truncated bool `json:"observations_truncated,omitempty"`
}

// parkObservation identifies a parked delivery without disclosing its payload.
type parkObservation struct {
	// Topic is the queue topic key.
	Topic string `json:"topic"`
	// MessageID is the message identifier on that topic.
	MessageID string `json:"message_id"`
	// ParkedAtMs is the most recent observed park time in Unix milliseconds.
	ParkedAtMs int64 `json:"parked_at_ms"`
}

func labGateKey(scope gateScope) (consumergate.Key, error) {
	if (scope.Group != gateGroups[0] && scope.Group != gateGroups[1]) || scope.Tenant != labQueue || scope.Partition != labQueue {
		return consumergate.Key{}, errors.New("scope must name a supported Runway group and this lab's exact tenant and partition")
	}
	return consumergate.Key{ConsumerGroup: scope.Group, Partition: basemq.PartitionIdentity{Tenant: scope.Tenant, PartitionKey: scope.Partition}}, nil
}

func changeLabGate(ctx context.Context, store *gatefile.Store, scope gateScope, action, hold string) (gateObservation, error) {
	key, err := labGateKey(scope)
	if err != nil {
		return gateObservation{}, err
	}
	meta, closed, err := store.ReadClosure(key)
	if err != nil {
		return gateObservation{}, err
	}
	switch action {
	case "close":
		if closed {
			return gateObservation{}, errors.New("gate already held; an existing hold is not replaced")
		}
		allowed, err := store.Enter(ctx, key)
		if err != nil {
			return gateObservation{}, err
		}
		if allowed.Blocked() {
			return gateObservation{}, errors.New("a broader hold already blocks this scope")
		}
		meta = consumergate.Metadata{CreatedBy: "hold-" + randomHex(12), CreatedAtMs: time.Now().UnixMilli(), Reason: "Submitqueue UI Lab"}
		if err := store.Close(ctx, key, meta); err != nil {
			return gateObservation{}, err
		}
		return observeLabGate(ctx, store, gateObservation{gateScope: scope, State: "closed", HeldAtMs: meta.CreatedAtMs, HoldID: meta.CreatedBy}), nil
	case "open":
		if !holdPattern.MatchString(hold) || !closed || meta.CreatedBy != hold {
			return gateObservation{}, errors.New("open requires the exact active hold ID and matching scope")
		}
		if err := store.Open(ctx, key); err != nil {
			return gateObservation{}, err
		}
		return observeLabGate(ctx, store, gateObservation{gateScope: scope, State: "open"}), nil
	default:
		return gateObservation{}, errors.New("gate action must be list, close, or open")
	}
}

func gateState(ctx context.Context, store *gatefile.Store, scope gateScope) (gateObservation, error) {
	out := gateObservation{gateScope: scope, State: "open", Parcels: []parkObservation{}}
	key, err := labGateKey(scope)
	if err != nil {
		return out, err
	}
	meta, closed, err := store.ReadClosure(key)
	if err != nil {
		return out, err
	}
	if closed {
		out.State, out.HeldAtMs = "closed", meta.CreatedAtMs
		if holdPattern.MatchString(meta.CreatedBy) {
			out.HoldID = meta.CreatedBy
		}
	} else {
		entry, err := store.Enter(ctx, key)
		if err != nil {
			return out, err
		}
		if entry.Blocked() {
			out.State = "blocked_by_broader_gate"
		}
	}
	return observeLabGate(ctx, store, out), nil
}

func observeLabGate(ctx context.Context, store *gatefile.Store, out gateObservation) gateObservation {
	out.Parcels = []parkObservation{}
	parked, err := store.ListParked(ctx, out.Group)
	if err != nil {
		out.ObservationUnavailable = true
		return out
	}
	for _, p := range parked {
		if p.Tenant != out.Tenant || p.PartitionKey != out.Partition {
			continue
		}
		if len(out.Parcels) == maxObservation {
			out.Truncated = true
			break
		}
		out.Parcels = append(out.Parcels, parkObservation{Topic: p.Topic, MessageID: p.MessageID, ParkedAtMs: p.ParkedAtMs})
	}
	return out
}

func listLabGates(ctx context.Context, dir string) ([]gateObservation, error) {
	store := gatefile.New(filepath.Join(dir, "gates"))
	out := make([]gateObservation, 0, len(gateGroups))
	for _, group := range gateGroups {
		snapshot, err := gateState(ctx, store, gateScope{Group: group, Tenant: labQueue, Partition: labQueue})
		if err != nil {
			return nil, err
		}
		out = append(out, snapshot)
	}
	return out, nil
}
