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

package composite

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/speculation/scorer"
	scorermock "github.com/uber/submitqueue/submitqueue/extension/speculation/scorer/mock"
	"go.uber.org/mock/gomock"
)

// testCfg is the per-queue identity used by every case in this file.
var testCfg = scorer.Config{QueueName: "test-queue"}

func TestScorer_Score(t *testing.T) {
	tests := []struct {
		name    string
		scorers map[string]float64
		reduce  ReduceFunc
		want    float64
	}{
		{
			name: "min of two scorers",
			scorers: map[string]float64{
				"files": 0.9,
				"deps":  0.6,
			},
			reduce: Min,
			want:   0.6,
		},
		{
			name: "max of two scorers",
			scorers: map[string]float64{
				"files": 0.9,
				"deps":  0.6,
			},
			reduce: Max,
			want:   0.9,
		},
		{
			name: "avg of two scorers",
			scorers: map[string]float64{
				"files": 0.9,
				"deps":  0.6,
			},
			reduce: Avg,
			want:   0.75,
		},
		{
			name: "single scorer passthrough",
			scorers: map[string]float64{
				"files": 0.9,
			},
			reduce: Avg,
			want:   0.9,
		},
		{
			name: "avg of three scorers",
			scorers: map[string]float64{
				"files": 0.9,
				"deps":  0.95,
				"lines": 0.85,
			},
			reduce: Avg,
			want:   0.9,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			children := make(map[string]scorer.Scorer, len(tt.scorers))
			for name, score := range tt.scorers {
				child := scorermock.NewMockScorer(ctrl)
				child.EXPECT().Score(gomock.Any(), gomock.Any(), gomock.Any()).Return(score, nil).AnyTimes()
				children[name] = child
			}
			s := New(testCfg, children, tt.reduce, tally.NoopScope)
			got, err := s.Score(context.Background(), entity.Batch{}, entity.SpeculationPathSet{})
			require.NoError(t, err)
			assert.InDelta(t, tt.want, got, 1e-9)
		})
	}
}

func TestScorer_Score_ChildError(t *testing.T) {
	price := scorermock.NewMockScorer(gomock.NewController(t))
	price.EXPECT().Score(gomock.Any(), gomock.Any(), gomock.Any()).Return(0.9, nil).AnyTimes()

	failingPrice := scorermock.NewMockScorer(gomock.NewController(t))
	failingPrice.EXPECT().Score(gomock.Any(), gomock.Any(), gomock.Any()).Return(0.0, fmt.Errorf("scorer failed")).AnyTimes()

	s := New(testCfg, map[string]scorer.Scorer{
		"error": failingPrice,
		"files": price,
	}, Min, tally.NoopScope)
	_, err := s.Score(context.Background(), entity.Batch{}, entity.SpeculationPathSet{})
	require.Error(t, err)
}

func TestNew_EmptyScorers(t *testing.T) {
	assert.Panics(t, func() {
		New(testCfg, map[string]scorer.Scorer{}, Min, tally.NoopScope)
	})
}

func TestNew_NilReduce(t *testing.T) {
	price := scorermock.NewMockScorer(gomock.NewController(t))
	price.EXPECT().Score(gomock.Any(), gomock.Any(), gomock.Any()).Return(0.9, nil).AnyTimes()

	assert.Panics(t, func() {
		New(testCfg, map[string]scorer.Scorer{"files": price}, nil, tally.NoopScope)
	})
}

func TestReduceFunc_ReceivesNames(t *testing.T) {
	var receivedNames []string
	custom := func(scores map[string]float64) float64 {
		for name := range scores {
			receivedNames = append(receivedNames, name)
		}
		return scores["files"]
	}

	dependencies := scorermock.NewMockScorer(gomock.NewController(t))
	dependencies.EXPECT().Score(gomock.Any(), gomock.Any(), gomock.Any()).Return(0.95, nil).AnyTimes()

	files := scorermock.NewMockScorer(gomock.NewController(t))
	files.EXPECT().Score(gomock.Any(), gomock.Any(), gomock.Any()).Return(0.9, nil).AnyTimes()

	s := New(testCfg, map[string]scorer.Scorer{
		"files": files,
		"deps":  dependencies,
	}, custom, tally.NoopScope)
	got, err := s.Score(context.Background(), entity.Batch{}, entity.SpeculationPathSet{})
	require.NoError(t, err)
	assert.Equal(t, 0.9, got)
	assert.ElementsMatch(t, []string{"files", "deps"}, receivedNames)
}
