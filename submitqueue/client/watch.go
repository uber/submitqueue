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

package client

//go:generate mockgen -source=watch.go -destination=watch_mock_test.go -package=client

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/uber/submitqueue/api/submitqueue/gateway/protopb"
	"github.com/uber/submitqueue/platform/errs"
)

// HistorySource is the part of the gateway a watch reads from.
//
// It is narrowed to the one call rather than taking the generated client whole,
// so a caller watching requests can be handed something that only knows how to
// answer for them. The generated client satisfies it as it stands.
type HistorySource interface {
	GetRequestHistoryByID(
		ctx context.Context,
		in *pb.GetRequestHistoryByIDRequest,
		opts ...grpc.CallOption,
	) (*pb.GetRequestHistoryByIDResponse, error)
}

// HistoryReader decouples request tracking from the gateway's transport.
type HistoryReader interface {
	History(ctx context.Context, queue, sqid string) ([]*pb.HistoryEvent, error)
}

type gatewayHistoryReader struct {
	source HistorySource
}

func (r gatewayHistoryReader) History(ctx context.Context, queue, sqid string) ([]*pb.HistoryEvent, error) {
	resp, err := r.source.GetRequestHistoryByID(ctx, &pb.GetRequestHistoryByIDRequest{Sqid: sqid, Queue: queue})
	if err != nil {
		return nil, err
	}
	return resp.GetEvents(), nil
}

// Tracker owns the rows and the table drawn from them.
//
// Two things move a run forward at once — whatever is producing requests, and
// the poll that reads their statuses — and both draw the same table, so the
// mutex is what keeps one from redrawing halfway through the other's update.
type Tracker struct {
	mu     sync.Mutex
	rows   []*Row
	r      *renderer
	status string
	// historyNotes excludes monitoring diagnostics, which must not replace a
	// request's recorded LastError.
	historyNotes map[*Row]string
	// sealed records that every request that will be watched is known. Without
	// it, polling would find nothing outstanding before the first request
	// existed and call the run finished.
	sealed bool

	// settled closes once every request has reached a terminal status.
	settled chan struct{}
	once    sync.Once
}

// NewTracker returns a Tracker over the given rows.
func NewTracker(rows []*Row) *Tracker {
	return &Tracker{rows: rows, r: newRenderer(), settled: make(chan struct{})}
}

// Rows are the rows the tracker draws. Mutate them only from inside Update,
// which holds the lock the poll also takes.
func (t *Tracker) Rows() []*Row {
	return t.rows
}

// SnapshotRows returns independent row values and slices under the tracker lock.
func (t *Tracker) SnapshotRows() []Row {
	t.mu.Lock()
	defer t.mu.Unlock()
	rows := make([]Row, len(t.rows))
	for i, row := range t.rows {
		rows[i] = *row
		rows[i].Cells = append([]Cell(nil), row.Cells...)
		rows[i].Trail = append([]string(nil), row.Trail...)
	}
	return rows
}

// Settled closes once every request has reached a terminal status.
func (t *Tracker) Settled() <-chan struct{} {
	return t.settled
}

// Note replaces the line under the table and redraws.
func (t *Tracker) Note(format string, args ...any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.status = fmt.Sprintf(format, args...)
	t.r.draw(t.rows, t.status)
}

// Update applies a change to the rows and redraws with it.
func (t *Tracker) Update(fn func()) {
	t.mu.Lock()
	defer t.mu.Unlock()
	fn()
	t.r.draw(t.rows, t.status)
}

// Conclude draws the verdict and reports whether everything landed. It reads
// the rows under the lock because a poll may still be applying its last round.
func (t *Tracker) Conclude() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.status = outcome(t.rows)
	// The interactive view is gone by now, taking the alternate screen with it,
	// so the last table is drawn into the scrollback the reader keeps. A run
	// whose result vanished with the window it was drawn in would be a strange
	// thing to hand someone.
	//
	// It is drawn whole, however tall that is. Nothing will be drawn over it,
	// so a table longer than the window scrolls — which is what a reader of a
	// finished run wants, and the reason the height limit a live view lives
	// under does not apply to the last one.
	t.r.scrollable = false
	t.r.oneShot = true
	t.r.draw(t.rows, t.status)
	return summarize(t.rows)
}

// Interact puts the terminal into a scrollable full-screen view for as long as
// the watch runs, and reports when the reader asks to leave.
//
// It is optional and degrades rather than fails: without a terminal on both
// ends there is nothing to take over and nobody to read a key, so the caller
// gets a no-op stop and a channel that never fires, and the plain redraw is
// used exactly as before.
func (t *Tracker) Interact(ctx context.Context) (stop func(), quit <-chan struct{}) {
	quitCh := make(chan struct{})

	t.mu.Lock()
	inPlace := t.r.inPlace
	t.mu.Unlock()
	if !inPlace {
		return func() {}, quitCh
	}

	screen, ok := enterTerminal(os.Stdout)
	if !ok {
		return func() {}, quitCh
	}

	t.mu.Lock()
	t.r.scrollable = true
	t.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	actions := make(chan action, 8)
	go readKeys(ctx, os.Stdin, actions)

	var once sync.Once
	restore := func() {
		once.Do(func() {
			cancel()
			screen.restore()
			t.mu.Lock()
			t.r.scrollable = false
			t.mu.Unlock()
		})
	}

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case a := <-actions:
				if a == actionQuit {
					restore()
					close(quitCh)
					return
				}
				t.scrollBy(a)
			}
		}
	}()

	// A redraw on a timer as well as on a keypress, so the elapsed column keeps
	// moving in a view the reader is not touching.
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				t.Update(func() {})
			}
		}
	}()

	return restore, quitCh
}

// scrollBy moves the view and redraws it.
func (t *Tracker) scrollBy(a action) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.r.scrollBy(a, len(t.rows))
	t.r.draw(t.rows, t.status)
}

// Seal declares that nothing further will be watched, which is what lets an
// otherwise-finished run conclude.
func (t *Tracker) Seal() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sealed = true
	t.signalLocked()
}

// signalLocked closes settled once there is nothing left to wait for.
func (t *Tracker) signalLocked() {
	if !t.sealed {
		return
	}
	for _, rw := range t.rows {
		if rw.SQID == "" || !rw.Done {
			return
		}
	}
	t.once.Do(func() { close(t.settled) })
}

// Poll re-reads statuses until the run finishes or the context ends.
func (t *Tracker) Poll(ctx context.Context, src HistorySource, queue string) {
	_ = t.pollHistory(ctx, gatewayHistoryReader{source: src}, queue, false)
}

// PollHistory returns nil after all sealed rows settle, or a context/permanent
// read error. Temporary errors and missing histories are retried; read failures
// never change a request's recorded status.
func (t *Tracker) PollHistory(ctx context.Context, reader HistoryReader, queue string) error {
	return t.pollHistory(ctx, reader, queue, true)
}

func (t *Tracker) pollHistory(ctx context.Context, reader HistoryReader, queue string, reportErrors bool) error {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	if reportErrors {
		if err := t.refreshHistory(ctx, reader, queue, true); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.settled:
			return nil
		case <-ticker.C:
		}
		if err := t.refreshHistory(ctx, reader, queue, reportErrors); err != nil {
			return err
		}
	}
}

// refresh re-reads every request that has been accepted but has not settled.
//
// The reads happen outside the lock. Holding it across a round of RPCs would
// stall whatever is producing requests behind the network, and letting that run
// ahead is the whole point of watching each request the moment it exists.
func (t *Tracker) refresh(ctx context.Context, src HistorySource, queue string) {
	_ = t.refreshHistory(ctx, gatewayHistoryReader{source: src}, queue, false)
}

func (t *Tracker) refreshHistory(ctx context.Context, reader HistoryReader, queue string, reportErrors bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.mu.Lock()
	type requestRow struct {
		row  *Row
		sqid string
	}
	outstanding := make([]requestRow, 0, len(t.rows))
	for _, rw := range t.rows {
		if rw.SQID != "" && !rw.Done {
			outstanding = append(outstanding, requestRow{row: rw, sqid: rw.SQID})
		}
	}
	total := len(t.rows)
	t.mu.Unlock()

	type reading struct {
		rw     *Row
		trail  []string
		status string
		note   string
		err    error
		empty  bool
	}
	readings := make([]reading, 0, len(outstanding))
	var readErr error
	for _, request := range outstanding {
		events, err := reader.History(ctx, queue, request.sqid)
		if err != nil {
			if !reportErrors {
				continue
			}
			if status.Code(err) == codes.NotFound {
				readings = append(readings, reading{rw: request.row, empty: true})
				continue
			}
			readings = append(readings, reading{rw: request.row, err: err})
			if ctx.Err() != nil {
				readErr = ctx.Err()
				break
			}
			if !retryableHistoryError(err) {
				readErr = fmt.Errorf("history for %s: %w", request.sqid, err)
				break
			}
			continue
		}
		if len(events) == 0 {
			if reportErrors {
				readings = append(readings, reading{rw: request.row, empty: true})
			}
			continue
		}
		trail, current, note := digest(events)
		readings = append(readings, reading{rw: request.row, trail: trail, status: current, note: note})
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	settled := 0
	if t.historyNotes == nil {
		t.historyNotes = make(map[*Row]string)
	}
	for _, got := range readings {
		if _, known := t.historyNotes[got.rw]; !known {
			t.historyNotes[got.rw] = got.rw.Note
		}
		if got.err != nil {
			note := fmt.Sprintf("history read: %v", got.err)
			if recorded := t.historyNotes[got.rw]; recorded != "" {
				note = recorded + "; " + note
			}
			got.rw.Note = note
			continue
		}
		if got.empty {
			got.rw.Note = t.historyNotes[got.rw]
			continue
		}
		t.historyNotes[got.rw] = got.note
		got.rw.Trail, got.rw.Status, got.rw.Note = got.trail, got.status, got.note
		if terminalStatuses[got.status] && !got.rw.Done {
			// Stamped from the local clock rather than the event timestamp so
			// the elapsed column is measured end to end against one clock.
			got.rw.Done, got.rw.Settled = true, time.Now()
		}
	}
	for _, rw := range t.rows {
		if rw.Done {
			settled++
		}
	}

	t.status = fmt.Sprintf("%d of %d settled", settled, total)
	t.r.draw(t.rows, t.status)
	t.signalLocked()
	return readErr
}

func retryableHistoryError(err error) bool {
	if errs.IsRetryable(err) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Internal:
		return true
	default:
		return false
	}
}
