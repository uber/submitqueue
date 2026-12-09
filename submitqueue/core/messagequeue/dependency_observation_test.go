// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package messagequeue

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber/submitqueue/submitqueue/entity"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

func TestPrivateObservationRoundTripAndLegacyConsumer(t *testing.T) {
	observation := entity.BatchDependencies{
		Queue: "q", BatchID: "100", HeadState: entity.BatchStateSpeculating, HeadVersion: 3, PathSetVersion: 7,
		DependencyVersions: []entity.BatchDependencyVersion{{BatchID: "99", Version: 2}},
		State:              entity.DependencyObservationWaiting, ObservedAtMs: 1000, PathID: "private-passed-path",
		Dependencies: []entity.RequestDependency{{RequestID: "77007", BatchID: "99", BatchState: entity.BatchStateLanding}},
	}
	wire := &Log{RequestId: "9001", Queue: "q", Type: "event", Event: DependencyObservationEvent,
		DependencyObservation: BatchDependenciesToProto(observation)}
	payload, err := Marshal(wire)
	require.NoError(t, err)
	current := &Log{}
	require.NoError(t, Unmarshal(payload, current))
	assert.Equal(t, observation, BatchDependenciesFromProto(current.DependencyObservation))
	assert.Empty(t, LogToEntity(current).Metadata, "private evidence never becomes public history metadata")

	// Freeze the exact pre-change Log shape: fields 1..9, no observation types.
	// This exercises an old protobuf descriptor, not today's struct pretending
	// to ignore a field it actually understands.
	file := protodesc.ToFileDescriptorProto(wire.ProtoReflect().Descriptor().ParentFile())
	file.MessageType = file.MessageType[:1]
	file.MessageType[0].Field = file.MessageType[0].Field[:9]
	// The imported topic-routing option is not part of the nine-field payload
	// shape. Remove only that option/import from this standalone old descriptor.
	file.Dependency = nil
	file.MessageType[0].Options = nil
	legacyFile, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	require.NoError(t, err)
	legacy := dynamicpb.NewMessage(legacyFile.Messages().ByName("Log"))
	require.NoError(t, (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(payload, legacy))
	legacyBytes, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(legacy)
	require.NoError(t, err)
	assert.NotContains(t, string(legacyBytes), "77007")
	assert.NotContains(t, string(legacyBytes), "private-passed-path")
	assert.NotContains(t, string(legacyBytes), "dependency_versions")
	legacyLog, err := UnmarshalRequestLog(legacyBytes)
	require.NoError(t, err)
	assert.Equal(t, "9001", legacyLog.RequestID)
	assert.Equal(t, entity.RequestLogTypeEvent, legacyLog.Type)
	assert.Empty(t, legacyLog.Status)
	assert.Empty(t, legacyLog.Metadata)
	assert.Equal(t, entity.RequestEvent(DependencyObservationEvent), legacyLog.Event)
}
