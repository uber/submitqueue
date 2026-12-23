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

package speculate

import "sync"

// landDispatchMemoryCap bounds landDispatches. Forgetting is safe: a forgotten
// batch is re-dispatched under the same stable IDs, as after a restart.
const landDispatchMemoryCap = 10000

// runCoverage remembers, per queue, when this process last began a run that
// changed nothing. The package doc has why such a run covers earlier signals.
type runCoverage struct {
	mu          sync.Mutex
	readStartMs map[string]int64
}

// covers takes when this process received a signal, not when it was published:
// the publisher's clock may lag, and a new signal would then look old.
func (r *runCoverage) covers(queue string, receivedAtMs int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	readStartMs, ok := r.readStartMs[queue]
	return ok && receivedAtMs < readStartMs
}

func (r *runCoverage) recordUnchangedRun(queue string, readStartMs int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readStartMs == nil {
		r.readStartMs = make(map[string]int64)
	}
	r.readStartMs[queue] = readStartMs
}

// landDispatches remembers the Landing batches this process handed to the land
// stage, which records nothing on receipt that could tell a lost hand-off.
type landDispatches struct {
	mu  sync.Mutex
	ids map[string]struct{}
}

func (l *landDispatches) add(batchID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ids == nil || len(l.ids) >= landDispatchMemoryCap {
		l.ids = make(map[string]struct{})
	}
	l.ids[batchID] = struct{}{}
}

func (l *landDispatches) contains(batchID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.ids[batchID]
	return ok
}

func (l *landDispatches) remove(batchID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.ids, batchID)
}
