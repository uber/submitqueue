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

package mysql

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/uber-go/tally"
	"go.uber.org/zap"

	"github.com/uber/submitqueue/platform/base/failure"
	entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
	extqueue "github.com/uber/submitqueue/platform/extension/messagequeue"
	"github.com/uber/submitqueue/platform/metrics"
)

const (
	// leaseReleaseTimeout is the timeout for releasing partition leases during
	// shutdown. Uses a fresh context since the subscription context is cancelled.
	leaseReleaseTimeout = 30 * time.Second

	// subscriptionShutdownTimeout is the maximum time to wait for the
	// managePartitions goroutine to finish during Close().
	subscriptionShutdownTimeout = 30 * time.Second

	// watermarkAdvancementLimit is the max number of message offsets fetched per
	// advanceWatermark call. Watermark advancement is incremental and idempotent,
	// so it converges over multiple calls even with large backlogs.
	watermarkAdvancementLimit = 1000

	// heartbeatPurgeAfterLeaseDurations sets the age threshold for purging
	// abandoned heartbeat rows, as a multiple of LeaseDurationMs (10x = 5min
	// at defaults). Well past every transient window in the protocol — a row
	// that stale belongs to a subscriber that crashed without deregistering.
	// Purging a live-but-stalled subscriber's row is harmless: its next
	// heartbeat re-inserts it.
	heartbeatPurgeAfterLeaseDurations = 10

	// idleLeaseReleaseAfterLeaseDurations sets how long an owned partition
	// must stay drained (no stored messages, hence absent from discovery)
	// before its lease is released, as a multiple of LeaseDurationMs (2x =
	// 60s at defaults). Long enough to keep ownership sticky across brief
	// quiet spells on stable partition keys; short enough that short-lived
	// keys (one batch, one request) don't hold leases, offset rows, and
	// polling workers forever. A released partition rejoins through normal
	// discovery as soon as a message arrives.
	idleLeaseReleaseAfterLeaseDurations = 2

	// leasePurgeAfterLeaseDurations sets the age threshold for purging
	// abandoned lease rows, as a multiple of LeaseDurationMs. Covers holders
	// that crashed while owning a drained partition: acquisition only probes
	// discovered partitions, so nothing would ever steal (and thereby
	// refresh or remove) a stale lease on a partition with no messages.
	leasePurgeAfterLeaseDurations = 10

	leaseReasonRebalance = "rebalance"
	leaseReasonIdle      = "idle"
	leaseReasonShutdown  = "shutdown"

	// maxRetryBackoffMs bounds how long one failed message can pin its
	// partition's contiguous ack watermark. Callers may choose a lower cap;
	// this ceiling also applies when MaxBackoffMs is unset.
	maxRetryBackoffMs = int64(time.Minute / time.Millisecond)
)

// gcPollIntervals spaces a worker's garbage collection runs, as a multiple of
// PollIntervalMs (100x = 10s at defaults); GC on every poll would flood the
// store. It is elapsed time, not a count of polls: an idle partition polls
// rarely, and its lease is only released once GC has emptied it.
const gcPollIntervals = 100

// HookSignal identifies the type of subscriber lifecycle event.
// Named after behavioral concerns (what happened) rather than implementation
// details (which loop ran), so signal names remain stable across refactors.
type HookSignal int

const (
	// SignalDeliveryCheck is sent after the subscriber checks a partition for
	// deliverable messages (including watermark advancement).
	SignalDeliveryCheck HookSignal = iota

	// SignalPartitionUpdate is sent after the subscriber evaluates partition
	// ownership (discovery, rebalance, lease renewal, heartbeat).
	SignalPartitionUpdate
)

type subscriber struct {
	logger             *zap.SugaredLogger
	scope              tally.Scope
	messageStore       messageStore
	offsetStore        offsetStore
	leaseStore         partitionLeaseStore
	heartbeatStore     subscriberHeartbeatStore
	deliveryStateStore deliveryStateStore
	tenants            []string
	shutdownTimeout    time.Duration
	mu                 sync.RWMutex
	closed             bool

	// Active subscriptions
	subscriptions map[string]*subscription
	subMu         sync.Mutex

	// OnSignal receives typed lifecycle signals. Nil in production; see emitSignal.
	OnSignal chan HookSignal
}

type subscription struct {
	topic      string
	config     extqueue.SubscriptionConfig
	deliveryCh chan extqueue.Delivery
	cancelFunc context.CancelFunc

	// done closes after every worker has exited and leases are released, and
	// before deliveryCh closes, so a closed deliveryCh implies a closed done.
	done chan struct{}

	// workerWg tracks all partition worker goroutines.
	// During shutdown, managePartitions waits on workerWg before closing
	// deliveryCh to guarantee no worker can send on a closed channel.
	workerWg sync.WaitGroup

	// workers maps partition keys to their active worker goroutines.
	// Only accessed by the managePartitions goroutine for reads/reconciliation,
	// but mutations are protected by workersMu since stopPartitionWorker may
	// be called during shutdown.
	workers   map[entityqueue.PartitionIdentity]*partitionWorker
	workersMu sync.Mutex

	// lastDiscoveredPartitions is cached from the most recent discovery.
	// Used by fairShareCap during rebalance to avoid a redundant discovery query.
	lastDiscoveredPartitions []entityqueue.PartitionIdentity

	// drainedSince tracks, per owned (tenant, partition) absent from discovery,
	// when this subscriber first observed it drained (no stored messages left).
	// Keys include both tenant and partition. Drives idle-lease release: partitions
	// drained beyond the grace period are released so fully-consumed short-lived
	// partition keys don't hold leases, offset rows, and polling workers forever.
	// Only accessed by the single managePartitions goroutine — no locking needed.
	drainedSince map[entityqueue.PartitionIdentity]time.Time
}

func partitionKeysForTenant(partitions []entityqueue.PartitionIdentity, tenant string) []string {
	out := make([]string, 0)
	for _, partition := range partitions {
		if partition.Tenant == tenant {
			out = append(out, partition.PartitionKey)
		}
	}
	return out
}

func sortPartitionIdentities(partitions []entityqueue.PartitionIdentity) {
	sort.Slice(partitions, func(i, j int) bool {
		if partitions[i].Tenant != partitions[j].Tenant {
			return partitions[i].Tenant < partitions[j].Tenant
		}
		return partitions[i].PartitionKey < partitions[j].PartitionKey
	})
}

// partitionWorker handles polling and delivering messages for a single partition.
// Each worker runs in its own goroutine, polling the DB (see run) and sending
// deliveries to the shared deliveryCh.
type partitionWorker struct {
	tenant       string
	partitionKey string
	sub          *subscription
	subscriber   *subscriber
	// cancelFunc cancels this worker's context, causing run() to exit.
	cancelFunc context.CancelFunc
	// done is closed when run() returns, signaling the worker has fully stopped.
	done chan struct{}
	// offsetInitialized tracks whether the offset has been initialized for this
	// partition. Set once on the first successful poll, avoiding repeated
	// initialization calls on every tick.
	offsetInitialized bool
	// lastGC is when this worker last collected garbage, or when it first
	// polled if it never has.
	lastGC time.Time
	// nothingAboveWatermark records that the last fetch found no rows above
	// the watermark. Every row is fetched before it can be acked, so until a
	// fetch returns rows again there is nothing to advance the watermark over.
	nothingAboveWatermark bool
	// settles wakes run when the last outstanding delivery settles.
	settles *settleNotifier
}

// settleNotifier signals wake when a worker's last outstanding delivery ends.
// Waking on every one would re-poll per message, not per batch.
type settleNotifier struct {
	outstanding atomic.Int64
	wake        chan struct{}
}

func newSettleNotifier() *settleNotifier {
	return &settleNotifier{wake: make(chan struct{}, 1)}
}

func (n *settleNotifier) delivered() {
	n.outstanding.Add(1)
}

func (n *settleNotifier) settled() {
	if n.outstanding.Add(-1) != 0 {
		return
	}
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// nextPollInterval resets to base after a poll that delivered and otherwise
// doubles current up to ceiling. A ceiling at or below base disables backoff.
func nextPollInterval(current, base, ceiling time.Duration, delivered int) time.Duration {
	if delivered > 0 || ceiling <= base {
		return base
	}
	return min(max(current, base)*2, ceiling)
}

// sqlDelivery implements extqueue.Delivery for SQL queue
type sqlDelivery struct {
	msg        entityqueue.Message
	deliveryID string
	attempt    int
	receivedAt int64
	metadata   map[string]string

	// Backend-specific fields for ack/nack
	subscriber    *subscriber
	tenant        string
	topic         string
	partitionKey  string
	offset        int64
	messageID     string
	consumerGroup string

	// DLQ configuration for Reject
	dlqConfig extqueue.DLQConfig

	// retry is the subscription's retry budget. Nack needs it to recognise the
	// attempt that spends the last of it, which is the one delivery still
	// holding the reason the message is about to be dead-lettered for.
	retry extqueue.RetryConfig

	// failure is why this message was dead-lettered, reassembled from the row.
	// Only meaningful when failed is set, i.e. when this is a redelivery from
	// a DLQ topic.
	failure failure.Failure
	// failed records whether this message arrived from a DLQ topic.
	failed bool

	// settles is the worker's notifier, told once when this delivery ends.
	settles *settleNotifier
	// settleReported records that settles has been told.
	settleReported bool

	// Track acknowledgment state
	mu           sync.Mutex
	acknowledged bool
}

func newSQLDelivery(
	msg entityqueue.Message,
	deliveryID string,
	attempt int,
	metadata map[string]string,
	subscriber *subscriber,
	tenant string,
	topic string,
	partitionKey string,
	offset int64,
	messageID string,
	consumerGroup string,
	dlqConfig extqueue.DLQConfig,
	retry extqueue.RetryConfig,
	f failure.Failure,
	failed bool,
	settles *settleNotifier,
) *sqlDelivery {
	return &sqlDelivery{
		msg:           msg,
		deliveryID:    deliveryID,
		attempt:       attempt,
		receivedAt:    time.Now().UnixMilli(),
		metadata:      metadata,
		subscriber:    subscriber,
		tenant:        tenant,
		topic:         topic,
		partitionKey:  partitionKey,
		offset:        offset,
		messageID:     messageID,
		consumerGroup: consumerGroup,
		dlqConfig:     dlqConfig,
		retry:         retry,
		failure:       f,
		failed:        failed,
		settles:       settles,
		acknowledged:  false,
	}
}

// reportSettled tells the worker once that the consumer is done, even if the
// store write failed: it abandons such a delivery. Callers hold d.mu.
func (d *sqlDelivery) reportSettled() {
	if d.settleReported {
		return
	}
	d.settleReported = true
	d.settles.settled()
}

// Message implements extqueue.Delivery.Message
func (d *sqlDelivery) Message() entityqueue.Message {
	return d.msg
}

// DeliveryID implements extqueue.Delivery.DeliveryID
func (d *sqlDelivery) DeliveryID() string {
	return d.deliveryID
}

// Attempt implements extqueue.Delivery.Attempt
func (d *sqlDelivery) Attempt() int {
	return d.attempt
}

// ReceivedAt implements extqueue.Delivery.ReceivedAt
func (d *sqlDelivery) ReceivedAt() int64 {
	return d.receivedAt
}

// Metadata implements extqueue.Delivery.Metadata
func (d *sqlDelivery) Metadata() map[string]string {
	return d.metadata
}

// Ack implements extqueue.Delivery.Ack
func (d *sqlDelivery) Ack(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.acknowledged {
		return &ErrAlreadyAcknowledged{DeliveryID: d.deliveryID}
	}
	defer d.reportSettled()

	// Mark as acked in delivery state (per consumer group).
	// Watermark advancement is deferred to the poll loop to reduce per-ack
	// latency from 4-5 DB round trips to 1.
	if err := d.subscriber.deliveryStateStore.MarkAcked(ctx, d.consumerGroup, d.tenant, d.topic, d.partitionKey, d.offset); err != nil {
		return err
	}

	d.acknowledged = true
	return nil
}

// Nack implements extqueue.Delivery.Nack
//
// When this attempt has spent the retry budget, the message is dead-lettered
// here rather than nacked, so it carries f — the reason it actually failed.
// The poll loop would otherwise pick it up on the next round and dead-letter
// it with a generic reason, f having been discarded when this delivery ended.
// That path still exists as a backstop for a delivery that never reaches Nack
// at all (a crash, or a missed ack redelivered by the visibility timeout); it
// is just no longer the common one.
//
// Message count is unchanged: at attempt N the next poll would see retry_count
// = N and dead-letter iff N >= MaxAttempts, which is exactly the condition
// below.
func (d *sqlDelivery) Nack(ctx context.Context, f failure.Failure) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.acknowledged {
		return &ErrAlreadyAcknowledged{DeliveryID: d.deliveryID}
	}
	defer d.reportSettled()

	if retryBudgetExhausted(d.retry.MaxAttempts, d.attempt) {
		d.subscriber.logger.Warnw("message exhausted retry budget, dead-lettering",
			"topic", d.topic,
			"partition_key", d.partitionKey,
			"message_id", d.messageID,
			"attempt", d.attempt,
			"max_attempts", d.retry.MaxAttempts,
			"reason", f.Message,
		)
		return d.deadLetter(ctx, f)
	}

	retryDelayMs := retryBackoffMs(d.retry, d.attempt)
	if err := d.subscriber.deliveryStateStore.MarkNacked(ctx, d.consumerGroup, d.tenant, d.topic, d.partitionKey, d.offset, retryDelayMs); err != nil {
		return err
	}

	d.acknowledged = true
	return nil
}

// Postpone implements extqueue.Delivery.Postpone
func (d *sqlDelivery) Postpone(ctx context.Context, delayMs int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.acknowledged {
		return &ErrAlreadyAcknowledged{DeliveryID: d.deliveryID}
	}
	defer d.reportSettled()

	// Mark as postponed in delivery state (per consumer group): invisible for
	// the delay, retry_count reset, partition barrier until redelivery.
	if err := d.subscriber.deliveryStateStore.MarkPostponed(ctx, d.consumerGroup, d.tenant, d.topic, d.partitionKey, d.offset, delayMs); err != nil {
		return err
	}

	d.acknowledged = true
	return nil
}

// Reject implements extqueue.Delivery.Reject
func (d *sqlDelivery) Reject(ctx context.Context, f failure.Failure) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.acknowledged {
		return &ErrAlreadyAcknowledged{DeliveryID: d.deliveryID}
	}
	defer d.reportSettled()

	return d.deadLetter(ctx, f)
}

// deadLetter ends this delivery by moving the message to the DLQ with f
// recorded against it, or by simply acking when no DLQ is configured — there
// is nowhere else to put it, and leaving it would redeliver forever.
//
// Callers hold d.mu.
func (d *sqlDelivery) deadLetter(ctx context.Context, f failure.Failure) error {
	if d.dlqConfig.Enabled {
		// Move to DLQ
		if err := d.subscriber.messageStore.MoveToDLQ(
			ctx, d.tenant, d.topic, d.partitionKey, d.messageID, d.attempt, f, d.dlqConfig.TopicSuffix,
		); err != nil {
			return fmt.Errorf("failed to move message to DLQ: %w", err)
		}
	}

	// Mark as acked in delivery state. Watermark advancement is deferred
	// to the poll loop, same as Ack.
	if err := d.subscriber.deliveryStateStore.MarkAcked(ctx, d.consumerGroup, d.tenant, d.topic, d.partitionKey, d.offset); err != nil {
		return fmt.Errorf("mark acked after DLQ move: %w", err)
	}

	d.acknowledged = true
	return nil
}

// Failure implements extqueue.Delivery.Failure
func (d *sqlDelivery) Failure() (failure.Failure, bool) {
	return d.failure, d.failed
}

// ExtendVisibilityTimeout implements extqueue.Delivery.ExtendVisibilityTimeout
func (d *sqlDelivery) ExtendVisibilityTimeout(ctx context.Context, durationMillis int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.acknowledged {
		return fmt.Errorf("delivery %s already acknowledged, cannot extend visibility timeout", d.deliveryID)
	}

	// Extend visibility without incrementing retry_count
	if err := d.subscriber.deliveryStateStore.ExtendVisibility(ctx, d.consumerGroup, d.tenant, d.topic, d.partitionKey, d.offset, durationMillis); err != nil {
		return err
	}

	return nil
}

func NewSubscriber(logger *zap.SugaredLogger, scope tally.Scope, messageStore messageStore, offsetStore offsetStore, leaseStore partitionLeaseStore, heartbeatStore subscriberHeartbeatStore, deliveryStateStore deliveryStateStore, tenants []string) *subscriber {
	return &subscriber{
		logger:             logger.Named("subscriber"),
		scope:              scope.SubScope("subscriber"),
		messageStore:       messageStore,
		offsetStore:        offsetStore,
		leaseStore:         leaseStore,
		heartbeatStore:     heartbeatStore,
		deliveryStateStore: deliveryStateStore,
		tenants:            tenants,
		shutdownTimeout:    subscriptionShutdownTimeout,
		subscriptions:      make(map[string]*subscription),
	}
}

// emitSignal drops sig while OnSignal is full: an unread hook must never stall
// a worker or the supervisor, so a receiver learns "at least one", not "every".
func (s *subscriber) emitSignal(sig HookSignal) {
	if ch := s.OnSignal; ch != nil {
		select {
		case ch <- sig:
		default:
		}
	}
}

// advanceWatermark advances offset_acked to the highest contiguous acked offset
// and returns the resulting watermark. All operations are idempotent, so it is
// safe to retry on failure.
func (s *subscriber) advanceWatermark(ctx context.Context, tenant, consumerGroup, topic, partitionKey string) (int64, error) {
	currentOffset, err := s.offsetStore.GetAckedOffset(ctx, tenant, topic, partitionKey, consumerGroup)
	if err != nil {
		return 0, fmt.Errorf("get acked offset for watermark advance: %w", err)
	}

	offsets, err := s.messageStore.GetOffsetsAbove(ctx, tenant, topic, partitionKey, currentOffset, watermarkAdvancementLimit)
	if err != nil {
		return 0, fmt.Errorf("get message offsets for watermark advance: %w", err)
	}

	newWatermark, err := s.deliveryStateStore.AdvanceWatermark(ctx, consumerGroup, tenant, topic, partitionKey, currentOffset, offsets)
	if err != nil {
		return 0, fmt.Errorf("advance watermark: %w", err)
	}

	if newWatermark <= currentOffset {
		return currentOffset, nil
	}
	if err := s.offsetStore.UpdateAckedOffset(ctx, tenant, topic, partitionKey, newWatermark, consumerGroup); err != nil {
		return 0, fmt.Errorf("update acked offset after watermark advance: %w", err)
	}
	return newWatermark, nil
}

// Subscribe starts consuming messages from the specified topic. The returned
// channel is closed when ctx is cancelled or Close is called, whichever comes
// first. Consumption that must outlive a request-scoped ctx and be torn down
// only by Close therefore needs a detached context (context.WithoutCancel).
func (s *subscriber) Subscribe(ctx context.Context, topic string, config extqueue.SubscriptionConfig) (_ <-chan extqueue.Delivery, retErr error) {
	op := metrics.Begin(s.scope, "subscribe", metrics.StorageLatencyBuckets, metrics.NewTag("topic", topic))
	defer func() { op.Complete(retErr) }()

	for _, identifier := range []struct {
		name  string
		value string
	}{
		{name: "topic", value: topic},
		{name: "consumer group", value: config.ConsumerGroup},
		{name: "subscriber name", value: config.SubscriberName},
	} {
		if err := validateASCIIIdentifier(identifier.name, identifier.value); err != nil {
			return nil, fmt.Errorf("subscribe topic %q: %w: %v", topic, ErrInvalidConfig, err)
		}
	}
	if err := validateRetryConfig(config.Retry); err != nil {
		return nil, fmt.Errorf("subscribe topic %q: %w: %v", topic, ErrInvalidConfig, err)
	}

	s.subMu.Lock()
	defer s.subMu.Unlock()

	s.mu.RLock()
	closed := s.closed
	tenants := s.tenants
	s.mu.RUnlock()
	if closed {
		return nil, ErrSubscriberClosed
	}
	if len(tenants) == 0 {
		return nil, fmt.Errorf("subscribe topic %q: %w: no tenants configured", topic, ErrInvalidConfig)
	}
	for _, tenant := range tenants {
		if err := validateASCIIIdentifier("tenant", tenant); err != nil {
			return nil, fmt.Errorf("subscribe topic %q: %w: %v", topic, ErrInvalidConfig, err)
		}
	}

	subKey := topic + ":" + config.ConsumerGroup

	// An entry whose done is closed was cancelled without Close (which would
	// have cleared the map) and its deliveryCh is, or is about to be, closed.
	// Evicting it keeps that channel from being handed to the next caller.
	if sub, exists := s.subscriptions[subKey]; exists {
		select {
		case <-sub.done:
			delete(s.subscriptions, subKey)
		default:
			s.logger.Debugw("reusing existing subscription", "topic", topic, "consumer_group", config.ConsumerGroup)
			return sub.deliveryCh, nil
		}
	}

	s.logger.Infow("creating new subscription",
		"topic", topic,
		"consumer_group", config.ConsumerGroup,
		"subscriber_name", config.SubscriberName,
		"poll_interval_ms", config.PollIntervalMs,
		"batch_size", config.BatchSize,
	)

	// Derived from the caller's ctx, so cancelling ctx tears this subscription
	// down exactly as Close does. Close cancels subCtx directly and so remains
	// effective for a caller whose ctx never completes.
	subCtx, cancel := context.WithCancel(ctx)
	sub := &subscription{
		topic:      topic,
		config:     config,
		deliveryCh: make(chan extqueue.Delivery, config.BatchSize*2),
		cancelFunc: cancel,
		done:       make(chan struct{}),
		workers:    make(map[entityqueue.PartitionIdentity]*partitionWorker),
	}

	s.subscriptions[subKey] = sub

	// Start the supervisor goroutine. It will discover partitions, acquire
	// leases, and spawn per-partition worker goroutines. The supervisor runs
	// until the subscription context is cancelled (via Close or explicit cancel).
	go s.managePartitions(subCtx, sub)

	return sub.deliveryCh, nil
}

// managePartitions is the supervisor goroutine. It discovers partitions, reconciles
// workers, and renews leases. Each partition gets its own worker goroutine.
//
// There is exactly one managePartitions goroutine per subscription, started by
// Subscribe(). It is the only goroutine that calls reconcilePartitionWorkers,
// so no concurrent reconciliation can occur.
//
// Goroutine hierarchy:
//
//	managePartitions (this goroutine)    <- supervisor, tracked by sub.done
//	  +-- partitionWorker("part-1")     <- tracked by sub.workerWg
//	  +-- partitionWorker("part-2")
//	  +-- partitionWorker("part-N")
//
// Shutdown sequence (triggered by ctx cancellation):
//  1. stopAllWorkers: cancels each worker's context and removes from map
//  2. releaseAllLeases: releases DB partition leases (fresh context, not cancelled)
//  3. workerWg.Wait(): blocks until all workers have fully exited -- this ensures
//     no worker can send on deliveryCh after step 5
//  4. close(done): marks the entry stale for Subscribe and unblocks Close
//  5. close(deliveryCh): safe because step 3 guarantees no senders remain
func (s *subscriber) managePartitions(ctx context.Context, sub *subscription) {
	cfg := sub.config
	// Common log fields for all operations in this subscription's lifecycle.
	logFields := []interface{}{
		logTopic, sub.topic,
		logConsumerGroup, cfg.ConsumerGroup,
		logLeasedBy, cfg.SubscriberName,
	}

	discoveryTicker := time.NewTicker(time.Duration(cfg.PartitionDiscoveryIntervalMs) * time.Millisecond)
	defer discoveryTicker.Stop()

	leaseTicker := time.NewTicker(time.Duration(cfg.LeaseRenewalIntervalMs) * time.Millisecond)
	defer leaseTicker.Stop()

	// Orphan sweep pacing: an uncapped acquisition pass runs every two lease
	// durations. Two lease durations is past every transient window in the
	// protocol — an expiring lease, a crashed peer's heartbeat going stale —
	// so anything still unleased at sweep time is genuinely unclaimed.
	orphanSweepInterval := 2 * time.Duration(cfg.LeaseDurationMs) * time.Millisecond
	lastOrphanSweep := time.Now()

	// Send initial heartbeat so this subscriber is immediately visible to
	// ActiveSubscribers. Without this, other subscribers compute incorrect
	// fair shares until the first leaseTicker fires.
	// Initial heartbeat failure is non-fatal — the next leaseTicker fires within
	// LeaseRenewalIntervalMs and retries.
	tenantLeaseTimeout := time.Duration(cfg.LeaseRenewalIntervalMs) * time.Millisecond
	hbCtx, hbCancel := context.WithTimeout(ctx, tenantLeaseTimeout)
	err := s.sendHeartbeats(hbCtx, sub)
	hbCancel()
	if err != nil {
		s.logger.Errorw("initial heartbeat failed", append(logFields, "error", err)...)
	}

	for {
		select {
		case <-ctx.Done():
			s.stopAllWorkers(sub)
			// Release all leases on shutdown with a fresh context
			cleanupCtx, cancel := context.WithTimeout(context.Background(), leaseReleaseTimeout)
			defer cancel()

			// Best-effort shutdown cleanup — log errors but don't block shutdown.
			// Leases expire naturally after LeaseDurationMs if release fails.
			// Heartbeat becomes stale after the same duration.
			if err := s.releaseAllLeases(cleanupCtx, sub); err != nil {
				s.logger.Errorw("failed to release leases during shutdown", append(logFields, "error", err)...)
			}
			if err := s.deregisterHeartbeat(cleanupCtx, sub); err != nil {
				s.logger.Errorw("failed to deregister heartbeat during shutdown", append(logFields, "error", err)...)
			}

			sub.workerWg.Wait()
			// done first: a caller that sees deliveryCh close and resubscribes
			// must find this entry stale (see Subscribe).
			close(sub.done)
			close(sub.deliveryCh)
			return

		case <-leaseTicker.C:
			s.runLeaseTick(ctx, sub, tenantLeaseTimeout, logFields)
			s.emitSignal(SignalPartitionUpdate)

		case <-discoveryTicker.C:
			// Orphan sweep: periodically run acquisition with no cap. In a
			// healthy group the sweep is a no-op — TryAcquireLease cannot
			// steal a valid lease — but a partition left unleased for any
			// reason the cap arithmetic missed (divergent heartbeat views, a
			// subscriber that heartbeats without acquiring) is picked up by
			// whichever subscriber sweeps first. An over-cap grab is shed at
			// the next rebalance once a peer has spare capacity to take it.
			uncapped := time.Since(lastOrphanSweep) >= orphanSweepInterval
			if uncapped {
				lastOrphanSweep = time.Now()
			}
			if err := s.discoverAndReconcileWorkers(ctx, sub, uncapped); err != nil {
				s.logger.Errorw("partition discovery failed, will retry on next tick", append(logFields, "error", err)...)
			}
			s.emitSignal(SignalPartitionUpdate)
		}
	}
}

// discoverAndReconcileWorkers discovers new partitions and reconciles workers.
// Uses fair share to limit how many partitions this subscriber acquires;
// uncapped skips the fair-share cap entirely (the orphan sweep).
func (s *subscriber) discoverAndReconcileWorkers(ctx context.Context, sub *subscription, uncapped bool) error {
	if len(s.tenants) == 0 {
		return nil
	}

	cfg := sub.config

	sub.workersMu.Lock()
	cachedDiscovered := append([]entityqueue.PartitionIdentity(nil), sub.lastDiscoveredPartitions...)
	sub.workersMu.Unlock()

	discoveryTimeout := max(
		time.Duration(cfg.PartitionDiscoveryIntervalMs)*time.Millisecond,
		time.Duration(cfg.LeaseRenewalIntervalMs)*time.Millisecond,
	)
	tickCtx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()

	discoveredByTenant, err := s.leaseStore.DiscoverPartitions(tickCtx, s.tenants, sub.topic)
	if err != nil {
		s.keepCachedDiscovery(sub, cachedDiscovered)
		s.reconcilePartitionWorkers(ctx, sub, nil)
		return fmt.Errorf("discover partitions: %w", err)
	}
	leasedByTenant, err := s.leaseStore.GetLeasedPartitionsForTenants(tickCtx, s.tenants, sub.topic, cfg.SubscriberName, cfg.ConsumerGroup)
	if err != nil {
		s.keepCachedDiscovery(sub, cachedDiscovered)
		s.reconcilePartitionWorkers(ctx, sub, nil)
		return fmt.Errorf("get leased partitions: %w", err)
	}
	allLeasesByTenant, err := s.leaseStore.GetAllLeasesForTenants(tickCtx, s.tenants, sub.topic, cfg.ConsumerGroup)
	var skipAcquire error
	if err != nil {
		skipAcquire = fmt.Errorf("get all leases: %w", err)
	}

	var activeByTenant map[string][]string
	if skipAcquire == nil && !uncapped {
		activeByTenant, err = s.heartbeatStore.ActiveSubscribersForTenants(tickCtx, s.tenants, sub.topic, cfg.ConsumerGroup, cfg.LeaseDurationMs)
		if err != nil {
			skipAcquire = fmt.Errorf("active subscribers: %w", err)
		}
	}

	if skipAcquire == nil {
		for _, tenant := range s.tenants {
			discovered := discoveredByTenant[tenant]
			leased := leasedByTenant[tenant]
			maxPartitions := 0
			if !uncapped {
				maxPartitions = s.fairShareCap(sub, leased, discovered, activeByTenant[tenant])
			}
			acquired := s.acquireUnownedPartitions(tickCtx, sub, tenant, discovered, allLeasesByTenant[tenant], maxPartitions)
			if len(acquired) > 0 {
				leasedByTenant[tenant] = append(append([]string{}, leased...), acquired...)
			}
			s.observeOwnedPartitions(sub, tenant, len(leasedByTenant[tenant]))
		}
	}

	allDiscovered := make([]entityqueue.PartitionIdentity, 0)
	allLeased := make([]entityqueue.PartitionIdentity, 0)
	nextDrainedSince := make(map[entityqueue.PartitionIdentity]time.Time, len(sub.drainedSince))
	grace := time.Duration(idleLeaseReleaseAfterLeaseDurations*cfg.LeaseDurationMs) * time.Millisecond
	now := time.Now()
	var expired []entityqueue.PartitionIdentity

	for _, tenant := range s.tenants {
		discoveredPartitions := discoveredByTenant[tenant]
		leasedPartitions := leasedByTenant[tenant]
		tenantDiscovered := make([]entityqueue.PartitionIdentity, 0, len(discoveredPartitions))
		for _, pk := range discoveredPartitions {
			partition := entityqueue.PartitionIdentity{Tenant: tenant, PartitionKey: pk}
			tenantDiscovered = append(tenantDiscovered, partition)
			allDiscovered = append(allDiscovered, partition)
		}
		tenantLeased := make([]entityqueue.PartitionIdentity, 0, len(leasedPartitions))
		for _, pk := range leasedPartitions {
			partition := entityqueue.PartitionIdentity{Tenant: tenant, PartitionKey: pk}
			tenantLeased = append(tenantLeased, partition)
			allLeased = append(allLeased, partition)
		}

		previouslyDrained := make(map[entityqueue.PartitionIdentity]time.Time)
		for partition, since := range sub.drainedSince {
			if partition.Tenant == tenant {
				previouslyDrained[partition] = since
			}
		}
		tracked, tenantExpired := updateDrainedTracking(previouslyDrained, tenantLeased, tenantDiscovered, grace, now)
		for key, since := range tracked {
			nextDrainedSince[key] = since
		}
		expired = append(expired, tenantExpired...)
	}

	sub.workersMu.Lock()
	sub.lastDiscoveredPartitions = allDiscovered
	sub.workersMu.Unlock()

	sub.drainedSince = nextDrainedSince
	sortPartitionIdentities(expired)
	if len(expired) > 0 {
		released := make(map[entityqueue.PartitionIdentity]struct{}, len(expired))
		for _, partition := range expired {
			tenant := partition.Tenant
			pk := partition.PartitionKey
			rows, err := s.leaseStore.ReleaseLease(ctx, tenant, sub.topic, pk, cfg.SubscriberName, cfg.ConsumerGroup)
			if err != nil {
				s.logger.Errorw("release lease for drained partition failed",
					"tenant", tenant,
					"topic", sub.topic,
					"partition_key", pk,
					"error", err,
				)
				continue
			}
			released[partition] = struct{}{}
			s.stopPartitionWorker(sub, partition)
			if rows > 0 {
				s.recordLeaseReleased(sub, tenant, leaseReasonIdle, rows)
				s.logger.Debugw("released idle partition lease",
					append(leaseLogFields(sub, tenant, pk), logReason, leaseReasonIdle)...,
				)
			}

			if err := s.offsetStore.DeleteOffset(ctx, tenant, sub.topic, pk, cfg.ConsumerGroup); err != nil {
				s.logger.Errorw("delete offsets for drained partition failed",
					"tenant", tenant,
					"topic", sub.topic,
					"partition_key", pk,
					"error", err,
				)
				continue
			}
			delete(sub.drainedSince, partition)
		}
		if len(released) > 0 {
			kept := make([]entityqueue.PartitionIdentity, 0, len(allLeased))
			for _, partition := range allLeased {
				if _, ok := released[partition]; !ok {
					kept = append(kept, partition)
				}
			}
			allLeased = kept
			ownedAfter := make(map[string]int, len(s.tenants))
			for _, partition := range allLeased {
				ownedAfter[partition.Tenant]++
			}
			for _, tenant := range s.tenants {
				s.observeOwnedPartitions(sub, tenant, ownedAfter[tenant])
			}
		}
	}

	s.reconcilePartitionWorkers(ctx, sub, allLeased)
	return skipAcquire
}

func (s *subscriber) keepCachedDiscovery(sub *subscription, cached []entityqueue.PartitionIdentity) {
	sub.workersMu.Lock()
	sub.lastDiscoveredPartitions = cached
	sub.workersMu.Unlock()
}

func (s *subscriber) acquireUnownedPartitions(ctx context.Context, sub *subscription, tenant string, discovered []string, leases []leaseInfo, maxPartitions int) []string {
	cfg := sub.config
	staleThreshold := currentTimeMillis() - cfg.LeaseDurationMs
	ownedCount := 0
	ownedSet := make(map[string]struct{})
	heldByOther := make(map[string]struct{})
	previousOwner := make(map[string]string)
	for _, lease := range leases {
		switch {
		case lease.LeasedBy == cfg.SubscriberName:
			ownedSet[lease.PartitionKey] = struct{}{}
			ownedCount++
		case lease.LeaseRenewedAt >= staleThreshold:
			heldByOther[lease.PartitionKey] = struct{}{}
		default:
			previousOwner[lease.PartitionKey] = lease.LeasedBy // pre-acquire snapshot, not the SQL winner
		}
	}

	var acquired []string
	for _, partitionKey := range discovered {
		if _, owned := ownedSet[partitionKey]; owned {
			continue
		}
		if _, held := heldByOther[partitionKey]; held {
			continue
		}
		if maxPartitions > 0 && ownedCount >= maxPartitions {
			break
		}
		ok, err := s.leaseStore.TryAcquireLease(ctx, tenant, sub.topic, partitionKey, cfg.SubscriberName, cfg.ConsumerGroup, cfg.LeaseDurationMs)
		if err != nil {
			s.logger.Errorw("failed to acquire lease for partition",
				append(leaseLogFields(sub, tenant, partitionKey), logError, err)...,
			)
			continue
		}
		if ok {
			acquired = append(acquired, partitionKey)
			ownedCount++
			if prior, stolen := previousOwner[partitionKey]; stolen && prior != "" && prior != cfg.SubscriberName {
				s.recordLeaseCounter(sub, tenant, "stolen", 1)
				s.logger.Infow("lease stolen",
					append(leaseLogFields(sub, tenant, partitionKey), logPreviousOwner, prior)...,
				)
			} else {
				s.recordLeaseCounter(sub, tenant, "acquired", 1)
				s.logger.Debugw("lease acquired", leaseLogFields(sub, tenant, partitionKey)...)
			}
		}
	}
	return acquired
}

func leaseLogFields(sub *subscription, tenant, partitionKey string) []any {
	fields := []any{
		logTenant, tenant,
		logTopic, sub.topic,
		logConsumerGroup, sub.config.ConsumerGroup,
		logLeasedBy, sub.config.SubscriberName,
	}
	if partitionKey != "" {
		fields = append(fields, logPartitionKey, partitionKey)
	}
	return fields
}

func (s *subscriber) leaseTags(sub *subscription, tenant string) []metrics.Tag {
	tags := []metrics.Tag{
		metrics.NewTag(logLeasedBy, sub.config.SubscriberName),
		metrics.NewTag("topic", sub.topic),
		metrics.NewTag(logConsumerGroup, sub.config.ConsumerGroup),
	}
	if tenant != "" {
		tags = append(tags, metrics.NewTag(logTenant, tenant))
	}
	return tags
}

func (s *subscriber) recordLeaseCounter(sub *subscription, tenant, counter string, n int64) {
	metrics.NamedCounter(s.scope, "lease", counter, n, s.leaseTags(sub, tenant)...)
}

func (s *subscriber) recordLeaseReleased(sub *subscription, tenant, reason string, n int64) {
	tags := append(s.leaseTags(sub, tenant), metrics.NewTag(logReason, reason))
	metrics.NamedCounter(s.scope, "lease", "released", n, tags...)
}

func (s *subscriber) observeOwnedPartitions(sub *subscription, tenant string, owned int) {
	metrics.NamedGauge(s.scope, "lease", "partitions_owned", float64(owned), s.leaseTags(sub, tenant)...)
}

func (s *subscriber) observeLeaseShare(sub *subscription, tenant string, active, cap int) {
	tags := s.leaseTags(sub, tenant)
	metrics.NamedGauge(s.scope, "lease", "active_subscribers", float64(active), tags...)
	metrics.NamedGauge(s.scope, "lease", "fair_share_cap", float64(cap), tags...)
}

// reportedFairShareCap maps unlimited (shareCap 0) to owned ∪ discovered so partitions_owned > fair_share_cap stays false for a lone replica.
func reportedFairShareCap(shareCap int, owned, discovered []string) int {
	if shareCap > 0 {
		return shareCap
	}
	return partitionUniverseSize(owned, discovered)
}

func partitionUniverseSize(owned, discovered []string) int {
	set := make(map[string]struct{}, len(owned)+len(discovered))
	for _, pk := range owned {
		set[pk] = struct{}{}
	}
	for _, pk := range discovered {
		set[pk] = struct{}{}
	}
	return len(set)
}

func (s *subscriber) observeLeaseOwnership(sub *subscription, tenant string, owned, active, cap int) {
	s.observeOwnedPartitions(sub, tenant, owned)
	s.observeLeaseShare(sub, tenant, active, cap)
}

// updateDrainedTracking recomputes, for every owned partition absent from
// this tick's discovery, when it was first observed drained. A partition is
// drained only when zero of its messages remain stored — in-flight,
// postponed, and unacked messages all keep rows in the messages table, so a
// partition with any outstanding work is always discovered. Partitions that
// reappear in discovery (or are no longer owned) are dropped from tracking;
// first-seen times carry over so the clock accumulates across ticks. Returns
// the updated tracking map and the partitions drained for at least grace
// (release candidates), sorted for determinism.
func updateDrainedTracking(
	prev map[entityqueue.PartitionIdentity]time.Time,
	owned []entityqueue.PartitionIdentity,
	discovered []entityqueue.PartitionIdentity,
	grace time.Duration,
	now time.Time,
) (map[entityqueue.PartitionIdentity]time.Time, []entityqueue.PartitionIdentity) {
	discoveredSet := make(map[entityqueue.PartitionIdentity]struct{}, len(discovered))
	for _, partition := range discovered {
		discoveredSet[partition] = struct{}{}
	}

	next := make(map[entityqueue.PartitionIdentity]time.Time)
	var expired []entityqueue.PartitionIdentity
	for _, partition := range owned {
		if _, live := discoveredSet[partition]; live {
			continue
		}
		since, tracked := prev[partition]
		if !tracked {
			since = now
		}
		next[partition] = since
		if now.Sub(since) >= grace {
			expired = append(expired, partition)
		}
	}
	sortPartitionIdentities(expired)
	return next, expired
}

// reconcilePartitionWorkers diffs the current set of workers against the current
// set of leases and starts/stops workers to match. This is the core of the
// supervisor's control loop.
//
// Thread safety: only called from the single managePartitions goroutine, so the
// snapshot of workers read under the lock does not change between unlock and the
// subsequent start/stop calls. The lock is held briefly to read state, then
// released before worker cancellation.
func (s *subscriber) reconcilePartitionWorkers(ctx context.Context, sub *subscription, currentLeases []entityqueue.PartitionIdentity) {
	leaseSet := make(map[entityqueue.PartitionIdentity]struct{}, len(currentLeases))
	for _, partition := range currentLeases {
		leaseSet[partition] = struct{}{}
	}

	sub.workersMu.Lock()

	// Find workers to stop (no longer leased)
	var toStop []entityqueue.PartitionIdentity
	for partition := range sub.workers {
		if _, ok := leaseSet[partition]; !ok {
			toStop = append(toStop, partition)
		}
	}

	// Find partitions to start (newly leased)
	var toStart []entityqueue.PartitionIdentity
	for _, partition := range currentLeases {
		if _, ok := sub.workers[partition]; !ok {
			toStart = append(toStart, partition)
		}
	}

	sub.workersMu.Unlock()

	// Stop workers for partitions no longer leased
	for _, partition := range toStop {
		s.stopPartitionWorker(sub, partition)
	}

	// Start workers for newly leased partitions
	for _, partition := range toStart {
		s.startPartitionWorker(ctx, sub, partition)
	}
}

func newPartitionWorker(s *subscriber, sub *subscription, partition entityqueue.PartitionIdentity, cancel context.CancelFunc) *partitionWorker {
	return &partitionWorker{
		tenant:       partition.Tenant,
		partitionKey: partition.PartitionKey,
		sub:          sub,
		subscriber:   s,
		cancelFunc:   cancel,
		done:         make(chan struct{}),
		settles:      newSettleNotifier(),
	}
}

// startPartitionWorker creates and starts a worker goroutine for a partition.
// The worker is tracked in sub.workers (for reconciliation) and sub.workerWg
// (for shutdown synchronization).
func (s *subscriber) startPartitionWorker(ctx context.Context, sub *subscription, partition entityqueue.PartitionIdentity) {
	workerCtx, cancel := context.WithCancel(ctx)

	w := newPartitionWorker(s, sub, partition, cancel)

	sub.workersMu.Lock()
	sub.workers[partition] = w
	sub.workersMu.Unlock()

	sub.workerWg.Add(1)
	go w.run(workerCtx)

	s.logger.Debugw("started partition worker",
		"tenant", partition.Tenant,
		"topic", sub.topic,
		"partition_key", partition.PartitionKey,
	)
}

// stopPartitionWorker cancels a worker's context and removes it from the workers
// map. The worker is removed immediately (before confirming exit) so that
// reconciliation can start a replacement if the lease is re-acquired. The old
// worker's context is cancelled, so its DB calls will fail and it will exit
// imminently. workerWg still tracks the old goroutine, so Close() blocks until
// it fully exits -- preventing sends on a closed deliveryCh.
func (s *subscriber) stopPartitionWorker(sub *subscription, partition entityqueue.PartitionIdentity) {
	sub.workersMu.Lock()
	w, ok := sub.workers[partition]
	if !ok {
		sub.workersMu.Unlock()
		return
	}
	sub.workersMu.Unlock()

	w.cancelFunc()

	// Always remove from map so reconcile can start a replacement if needed.
	// The old worker's context is cancelled so it will exit imminently.
	// workerWg still tracks it for shutdown -- Close() won't return until it exits.
	sub.workersMu.Lock()
	delete(sub.workers, partition)
	sub.workersMu.Unlock()
}

// stopAllWorkers stops all partition workers for a subscription.
func (s *subscriber) stopAllWorkers(sub *subscription) {
	sub.workersMu.Lock()
	partitions := make([]entityqueue.PartitionIdentity, 0, len(sub.workers))
	for partition := range sub.workers {
		partitions = append(partitions, partition)
	}
	sub.workersMu.Unlock()

	for _, partition := range partitions {
		s.stopPartitionWorker(sub, partition)
	}
}

// run is the per-partition goroutine loop. It polls the DB and sends fetched
// messages to the shared deliveryCh. Each partition worker runs independently
// -- a slow or blocked partition does not affect other partitions.
//
// Polls run every PollIntervalMs while they deliver, back off towards
// MaxPollIntervalMs while they find nothing, and run at once when the
// worker's last outstanding delivery settles.
//
// Lifecycle:
//   - Started by startPartitionWorker, tracked by sub.workerWg
//   - Stopped when ctx is cancelled (lease lost, shutdown, or explicit stop)
//   - Closing w.done signals stopPartitionWorker that the goroutine has exited
func (w *partitionWorker) run(ctx context.Context) {
	defer close(w.done)
	defer w.sub.workerWg.Done()

	base := time.Duration(w.sub.config.PollIntervalMs) * time.Millisecond
	ceiling := time.Duration(w.sub.config.MaxPollIntervalMs) * time.Millisecond
	interval := base
	pollTimer := time.NewTimer(interval)
	defer pollTimer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.settles.wake:
			interval = base
		case <-pollTimer.C:
		}
		// Errors are logged here rather than propagated because run() is a
		// long-lived goroutine. There is no upstream caller to return to — the
		// only recovery is to retry on the next poll, which happens
		// automatically. All pollAndDeliver operations are idempotent.
		delivered, err := w.pollAndDeliver(ctx)
		if err != nil {
			// A stopped worker has no next poll to recover on. Its context is
			// deliberately cancelled to interrupt any in-flight store call, so
			// the resulting error is part of normal teardown.
			if errors.Is(err, context.Canceled) && errors.Is(ctx.Err(), context.Canceled) {
				w.subscriber.logger.Debugw("poll canceled while stopping partition worker",
					"tenant", w.tenant,
					"topic", w.sub.topic,
					"partition_key", w.partitionKey,
					"consumer_group", w.sub.config.ConsumerGroup,
					"subscriber_name", w.sub.config.SubscriberName,
				)
				return
			}
			w.subscriber.logger.Errorw("poll failed",
				"tenant", w.tenant,
				"topic", w.sub.topic,
				"partition_key", w.partitionKey,
				"consumer_group", w.sub.config.ConsumerGroup,
				"subscriber_name", w.sub.config.SubscriberName,
				"error", err,
			)
		}
		interval = nextPollInterval(interval, base, ceiling, delivered)
		pollTimer.Reset(interval)
		w.subscriber.emitSignal(SignalDeliveryCheck)
	}
}

// pollAndDeliver fetches messages from this worker's partition, delivers them,
// and returns how many it delivered. Returns an error if any DB operation fails
// — the caller logs once and retries on the next poll. All operations are
// idempotent, so retries are safe.
//
// Design note: GetDeliveryState and MarkDelivered are called per-message rather than
// batched. This keeps the store interfaces simple and the delivery logic straightforward.
// Partition leasing guarantees a single writer, so the TOCTOU gap between
// GetDeliveryState and MarkDelivered cannot cause incorrect behavior — no other
// worker can mutate the same (consumer_group, topic, partition_key, offset).
func (w *partitionWorker) pollAndDeliver(ctx context.Context) (_ int, retErr error) {
	s := w.subscriber
	sub := w.sub
	cfg := sub.config
	tenant := w.tenant
	partitionKey := w.partitionKey

	op := metrics.Begin(s.scope, "poll", metrics.StorageLatencyBuckets,
		metrics.NewTag("topic", sub.topic),
	)
	defer func() { op.Complete(retErr) }()

	// Initialize offset for this partition once per worker lifetime
	if !w.offsetInitialized {
		if err := s.offsetStore.Initialize(ctx, tenant, sub.topic, partitionKey, cfg.ConsumerGroup); err != nil {
			return 0, fmt.Errorf("initialize offset: %w", err)
		}
		w.offsetInitialized = true
	}

	// Acks only mark delivery state; the watermark moves here, before the
	// fetch, so rows acked since the last poll stop occupying this fetch's batch.
	currentOffset, advanced := int64(0), false
	if !w.nothingAboveWatermark {
		watermark, err := s.advanceWatermark(ctx, tenant, cfg.ConsumerGroup, sub.topic, partitionKey)
		switch {
		case err == nil:
			currentOffset, advanced = watermark, true
		case errors.Is(err, context.Canceled) && ctx.Err() != nil:
			return 0, err
		default:
			s.logger.Warnw("watermark advancement failed",
				"topic", sub.topic,
				"partition_key", partitionKey,
				"consumer_group", cfg.ConsumerGroup,
				"error", err,
			)
		}
	}
	if !advanced {
		offset, err := s.offsetStore.GetAckedOffset(ctx, tenant, sub.topic, partitionKey, cfg.ConsumerGroup)
		if err != nil {
			return 0, fmt.Errorf("get acked offset: %w", err)
		}
		currentOffset = offset
	}

	rows, err := s.messageStore.FetchByOffset(ctx, tenant, sub.topic, partitionKey, currentOffset, cfg.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("fetch messages: %w", err)
	}
	w.nothingAboveWatermark = len(rows) == 0

	messageCount := 0
	for _, row := range rows {
		// Check per-consumer-group deliverability via delivery state.
		// Single query replaces separate IsDeliverable + GetRetryCount calls.
		state, found, err := s.deliveryStateStore.GetDeliveryState(ctx, cfg.ConsumerGroup, tenant, sub.topic, partitionKey, row.Offset)
		if err != nil {
			return messageCount, fmt.Errorf("get delivery state offset=%d: %w", row.Offset, err)
		}

		// Determine deliverability in-memory:
		//   !found → new message, deliverable
		//   state.Acked → already processed, skip
		//   state.InvisibleUntil > now → in-flight, nack delay, or postpone delay
		now := time.Now().UnixMilli()
		if found && (state.Acked || state.InvisibleUntil > now) {
			// A postponed message is a barrier: its partition waits for it, so
			// stop scanning instead of skipping past it. In-flight and nacked
			// messages are skipped — a failed delivery must not halt its partition.
			if !state.Acked && state.Postponed {
				break
			}
			continue
		}

		// Mark as delivered (in-flight) in delivery state.
		// Returns the resulting retry_count, avoiding a separate GetRetryCount call.
		retryCount, err := s.deliveryStateStore.MarkDelivered(ctx, cfg.ConsumerGroup, tenant, sub.topic, partitionKey, row.Offset, cfg.VisibilityTimeoutMs)
		if err != nil {
			return messageCount, fmt.Errorf("mark delivered offset=%d: %w", row.Offset, err)
		}

		if retryBudgetExhausted(cfg.Retry.MaxAttempts, retryCount) {
			s.logger.Warnw("message exceeded retry limit",
				"topic", sub.topic,
				"consumer_group", cfg.ConsumerGroup,
				"partition_key", partitionKey,
				"message_id", row.ID,
				"retry_count", retryCount,
			)

			// Move to DLQ if enabled — must succeed before marking acked,
			// otherwise the message is lost from both main queue and DLQ.
			//
			// The reason is generic here because this path has no failing
			// delivery to ask: Nack dead-letters the attempt that spends the
			// budget, carrying the real reason, so reaching this point means
			// the message never got that far — a crash, or a delivery whose
			// visibility timeout expired unacked.
			if cfg.DLQ.Enabled {
				retryLimitFailure := failure.New("exceeded retry limit")
				if err := s.messageStore.MoveToDLQ(ctx, tenant, sub.topic, partitionKey, row.ID, retryCount, retryLimitFailure, cfg.DLQ.TopicSuffix); err != nil {
					return messageCount, fmt.Errorf("move to DLQ message=%s: %w", row.ID, err)
				}
			}

			// Mark as acked so the next poll's watermark advance passes it.
			if err := s.deliveryStateStore.MarkAcked(ctx, cfg.ConsumerGroup, tenant, sub.topic, partitionKey, row.Offset); err != nil {
				return messageCount, fmt.Errorf("mark acked after retry limit message=%s: %w", row.ID, err)
			}
			continue
		}

		// Create message (value type)
		msg := entityqueue.NewMessage(row.ID, row.Payload, row.PartitionKey, row.Metadata)
		msg.PublishedAt = row.PublishedAt
		msg.Tenant = row.Tenant

		// message_age includes deliberate waits (postpone, nack backoff);
		// queueing_delay counts only the time the message sat deliverable.
		deliveredAt := time.Now().UnixMilli()
		messageAge := time.Duration(deliveredAt-row.PublishedAt) * time.Millisecond
		metrics.NamedHistogram(s.scope, "poll", "message_age", metrics.LongLatencyBuckets,
			metrics.NewTag("topic", sub.topic),
		).RecordDuration(messageAge)
		queueingDelay := time.Duration(deliveredAt-deliverableSince(row.PublishedAt, state, found)) * time.Millisecond
		metrics.NamedHistogram(s.scope, "poll", "queueing_delay", metrics.LongLatencyBuckets,
			metrics.NewTag("topic", sub.topic),
		).RecordDuration(queueingDelay)

		// Create delivery ID from offset
		deliveryID := strconv.FormatInt(row.Offset, 10)

		// Create delivery metadata
		deliveryMetadata := map[string]string{
			"topic":          sub.topic,
			"partition_key":  partitionKey,
			"offset":         deliveryID,
			logLeasedBy:      cfg.SubscriberName,
			logConsumerGroup: cfg.ConsumerGroup,
		}

		// Add DLQ-specific metadata if this is a DLQ message
		if row.FailedAt > 0 {
			deliveryMetadata["dlq.failed_at"] = fmt.Sprintf("%d", row.FailedAt)
		}
		if row.FailureCount > 0 {
			deliveryMetadata["dlq.failure_count"] = fmt.Sprintf("%d", row.FailureCount)
		}
		if row.LastError != "" {
			deliveryMetadata["dlq.last_error"] = row.LastError
		}
		if row.OriginalTopic != "" {
			deliveryMetadata["dlq.original_topic"] = row.OriginalTopic
		}

		// Reassemble the failure recorded when this message was dead-lettered.
		// A malformed detail column degrades to the message alone rather than
		// failing the poll: a corrupt diagnostic must not stop delivery.
		var (
			rowFailure failure.Failure
			failed     = row.FailedAt > 0
		)
		if failed {
			decoded, err := failure.Decode(row.FailureDetail)
			if err != nil {
				s.logger.Warnw("ignoring unreadable failure detail on dlq message",
					"topic", sub.topic,
					"partition_key", partitionKey,
					"message_id", row.ID,
					"error", err,
				)
			}
			decoded.Message = row.LastError
			rowFailure = decoded
		}

		// Create SQL delivery implementation
		delivery := newSQLDelivery(
			msg,
			deliveryID,
			retryCount+1, // RetryCount is 0-based, Attempt is 1-based
			deliveryMetadata,
			s,
			tenant,
			sub.topic,
			partitionKey,
			row.Offset,
			row.ID,
			cfg.ConsumerGroup,
			cfg.DLQ,
			cfg.Retry,
			rowFailure,
			failed,
			w.settles,
		)

		// Counted before the send: the consumer may settle it before the
		// send returns.
		w.settles.delivered()
		select {
		case sub.deliveryCh <- delivery:
			messageCount++
		case <-ctx.Done():
			w.settles.settled()
			return messageCount, nil
		}
	}

	// Record poll metrics
	if messageCount > 0 {
		metrics.NamedCounter(s.scope, "poll", "messages_delivered", int64(messageCount),
			metrics.NewTag("topic", sub.topic),
		)
	}

	// GC runs regardless of delivery activity; an idle-only gate starved
	// continuously busy partitions of garbage collection. Metrics are reported
	// above so a GC failure cannot drop the delivery count.
	if w.lastGC.IsZero() {
		w.lastGC = time.Now()
	}
	if time.Since(w.lastGC) >= gcPollIntervals*time.Duration(cfg.PollIntervalMs)*time.Millisecond {
		w.lastGC = time.Now()
		if err := w.garbageCollect(ctx); err != nil {
			return messageCount, fmt.Errorf("garbage collect: %w", err)
		}
	}

	return messageCount, nil
}

// garbageCollect orchestrates GC by querying the offsetStore for the minimum
// acked offset across all consumer groups, then telling the messageStore to
// delete messages up to that offset. This keeps each store querying only its
// own table.
func (w *partitionWorker) garbageCollect(ctx context.Context) error {
	s := w.subscriber

	minOffset, found, err := s.offsetStore.GetMinAckedOffset(ctx, w.tenant, w.sub.topic, w.partitionKey)
	if err != nil {
		return fmt.Errorf("get min acked offset: %w", err)
	}
	if !found {
		return nil
	}

	if _, err := s.messageStore.GarbageCollect(ctx, w.tenant, w.sub.topic, w.partitionKey, minOffset); err != nil {
		return fmt.Errorf("delete messages: %w", err)
	}

	return nil
}

func (s *subscriber) runLeaseTick(ctx context.Context, sub *subscription, timeout time.Duration, logFields []any) {
	cfg := sub.config
	tickCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ownedPartitions := 0
	activeSubscribers := 0
	fairShareCap := 0
	shareObserved := false
	var remainingByTenant map[string]int
	leasedByTenant, err := s.leaseStore.GetLeasedPartitionsForTenants(tickCtx, s.tenants, sub.topic, cfg.SubscriberName, cfg.ConsumerGroup)
	if err != nil {
		s.logger.Errorw("get leased partitions failed", append(logFields, "error", err)...)
	} else {
		remainingByTenant = make(map[string]int, len(s.tenants))
		for _, tenant := range s.tenants {
			n := len(leasedByTenant[tenant])
			ownedPartitions += n
			remainingByTenant[tenant] = n
		}
		activeByTenant, err := s.heartbeatStore.ActiveSubscribersForTenants(tickCtx, s.tenants, sub.topic, cfg.ConsumerGroup, cfg.LeaseDurationMs)
		if err != nil {
			s.logger.Errorw("active subscribers failed", append(logFields, "error", err)...)
		} else {
			shareObserved = true
			sub.workersMu.Lock()
			discovered := append([]entityqueue.PartitionIdentity(nil), sub.lastDiscoveredPartitions...)
			sub.workersMu.Unlock()
			for _, tenant := range s.tenants {
				owned := leasedByTenant[tenant]
				active := activeByTenant[tenant]
				discoveredKeys := partitionKeysForTenant(discovered, tenant)
				shareCap := s.fairShareCap(sub, owned, discoveredKeys, active)
				cap := reportedFairShareCap(shareCap, owned, discoveredKeys)
				activeSubscribers += len(active)
				fairShareCap += cap
				s.observeLeaseOwnership(sub, tenant, len(owned), len(active), cap)
				released, err := s.rebalance(tickCtx, sub, tenant, owned, active)
				if err != nil {
					s.logger.Errorw("rebalance failed", append(logFields, "tenant", tenant, "error", err)...)
					continue
				}
				if n := len(released); n > 0 {
					ownedPartitions -= n
					remainingByTenant[tenant] = len(owned) - n
					s.observeLeaseOwnership(sub, tenant, remainingByTenant[tenant], len(active), cap)
				}
			}
		}
	}
	renewed, err := s.leaseStore.RenewOwnedLeases(tickCtx, s.tenants, sub.topic, cfg.SubscriberName, cfg.ConsumerGroup)
	if err != nil {
		s.logger.Errorw("lease renewal failed", append(logFields, "error", err)...)
	} else {
		s.recordLeaseRenewed(sub, remainingByTenant, renewed)
	}
	tickFields := append(append([]any{}, logFields...),
		logOwnedPartitions, ownedPartitions,
		logRenewed, renewed,
	)
	if len(s.tenants) == 1 && shareObserved {
		tickFields = append(tickFields,
			"active_subscribers", activeSubscribers,
			"fair_share_cap", fairShareCap,
		)
	}
	s.logger.Debugw("lease tick", tickFields...)
	if err := s.sendHeartbeats(tickCtx, sub); err != nil {
		s.logger.Errorw("periodic heartbeat failed", append(logFields, "error", err)...)
	}
	if err := s.heartbeatStore.PurgeStaleForTenants(tickCtx, s.tenants, sub.topic, cfg.ConsumerGroup, heartbeatPurgeAfterLeaseDurations*cfg.LeaseDurationMs); err != nil {
		s.logger.Errorw("stale heartbeat purge failed", append(logFields, "error", err)...)
	}
	if err := s.leaseStore.PurgeStaleForTenants(tickCtx, s.tenants, sub.topic, cfg.ConsumerGroup, leasePurgeAfterLeaseDurations*cfg.LeaseDurationMs); err != nil {
		s.logger.Errorw("stale lease purge failed", append(logFields, "error", err)...)
	}
}

func (s *subscriber) recordLeaseRenewed(sub *subscription, remainingByTenant map[string]int, renewed int64) {
	if renewed <= 0 {
		return
	}
	if remainingByTenant != nil {
		var sum int64
		for _, tenant := range s.tenants {
			sum += int64(remainingByTenant[tenant])
		}
		if sum == renewed {
			for _, tenant := range s.tenants {
				if n := remainingByTenant[tenant]; n > 0 {
					s.recordLeaseCounter(sub, tenant, "renewed", int64(n))
				}
			}
			return
		}
	}
	metrics.NamedCounter(s.scope, "lease", "renewed", renewed,
		metrics.NewTag(logLeasedBy, sub.config.SubscriberName),
		metrics.NewTag("topic", sub.topic),
		metrics.NewTag(logConsumerGroup, sub.config.ConsumerGroup),
	)
}

func (s *subscriber) releaseAllLeases(ctx context.Context, sub *subscription) error {
	cfg := sub.config
	var released int64
	var firstErr error
	for _, tenant := range s.tenants {
		n, err := s.leaseStore.ReleaseOwnedLeases(ctx, []string{tenant}, sub.topic, cfg.SubscriberName, cfg.ConsumerGroup)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("release owned leases tenant=%s: %w", tenant, err)
			}
			continue
		}
		if n > 0 {
			released += n
			s.recordLeaseReleased(sub, tenant, leaseReasonShutdown, n)
		}
	}
	if released > 0 {
		s.logger.Infow("released leases on shutdown",
			"topic", sub.topic,
			logConsumerGroup, cfg.ConsumerGroup,
			logLeasedBy, cfg.SubscriberName,
			logReason, leaseReasonShutdown,
			"released", released,
		)
	}
	return firstErr
}

func (s *subscriber) sendHeartbeats(ctx context.Context, sub *subscription) error {
	cfg := sub.config
	if err := s.heartbeatStore.HeartbeatForTenants(ctx, s.tenants, sub.topic, cfg.SubscriberName, cfg.ConsumerGroup); err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	return nil
}

func (s *subscriber) deregisterHeartbeat(ctx context.Context, sub *subscription) error {
	cfg := sub.config
	if err := s.heartbeatStore.DeregisterForTenants(ctx, s.tenants, sub.topic, cfg.SubscriberName, cfg.ConsumerGroup); err != nil {
		return fmt.Errorf("deregister heartbeat: %w", err)
	}
	return nil
}

// rebalance checks if this subscriber holds more partitions than its fair share
// and releases extras so other subscribers can pick them up. Returns the
// partitions actually released so the caller renews only the remainder —
// renewing a just-released lease would spuriously fail with ErrLeaseExpired.
// The owned slice is never mutated (the caller shares it with lease renewal).
// On error, partitions released before the failure are still returned.
func (s *subscriber) rebalance(ctx context.Context, sub *subscription, tenant string, owned []string, active []string) (released []string, retErr error) {
	cfg := sub.config

	sub.workersMu.Lock()
	discoveredPartitions := partitionKeysForTenant(sub.lastDiscoveredPartitions, tenant)
	sub.workersMu.Unlock()

	maxPart := s.fairShareCap(sub, owned, discoveredPartitions, active)
	if maxPart == 0 || len(owned) <= maxPart {
		return nil, nil
	}

	sortedOwned := make([]string, len(owned))
	copy(sortedOwned, owned)
	sort.Strings(sortedOwned)

	for _, pk := range sortedOwned[maxPart:] {
		rows, err := s.leaseStore.ReleaseLease(ctx, tenant, sub.topic, pk, cfg.SubscriberName, cfg.ConsumerGroup)
		if err != nil {
			return released, fmt.Errorf("release partition %s during rebalance: %w", pk, err)
		}
		released = append(released, pk)
		s.stopPartitionWorker(sub, entityqueue.PartitionIdentity{Tenant: tenant, PartitionKey: pk})

		if rows > 0 {
			s.recordLeaseReleased(sub, tenant, leaseReasonRebalance, rows)
			s.logger.Infow("released partition for rebalance",
				append(leaseLogFields(sub, tenant, pk),
					logReason, leaseReasonRebalance,
					"owned", len(owned),
					"max_partitions", maxPart,
				)...,
			)
		}
	}
	return released, nil
}

// fairShareCap computes the max partitions this subscriber should own.
// maxPart=0 means unlimited.
// owned is the caller-provided list of leased partitions.
// discoveredPartitions is an optional pre-fetched list of all known partitions;
// if nil, only owned partitions are used for fair share computation.
//
// The cap is remainder-aware: subscribers rank themselves in the sorted
// active list, the first (P mod N) ranks get floor(P/N)+1, and the rest get
// floor(P/N), so per-rank caps sum to exactly P. Independent ceil(P/N) caps
// sum to more than P and admit stable starvation states — e.g. P=12, N=5
// could settle at 3/3/3/3/0 with every subscriber at cap and nobody obliged
// to shed for the empty one. With caps summing to P, a subscriber over its
// cap implies another under its cap (rebalance sheds, the peer acquires),
// and an unleased partition implies a subscriber with spare cap to claim it
// — neither a starved subscriber nor a leftover partition is a stable state.
func (s *subscriber) fairShareCap(sub *subscription, owned []string, discoveredPartitions []string, active []string) int {
	cfg := sub.config

	if len(active) <= 1 {
		return 0
	}

	// Count all known partitions as the union of owned + discovered.
	// Using max(owned, discovered) would undercount when some partitions
	// have leases but no messages, or vice versa.
	partitionSet := make(map[string]struct{}, len(owned))
	for _, pk := range owned {
		partitionSet[pk] = struct{}{}
	}
	if discoveredPartitions != nil {
		for _, pk := range discoveredPartitions {
			partitionSet[pk] = struct{}{}
		}
	}
	totalPartitions := len(partitionSet)

	// Rank in the sorted active list. ActiveSubscribers row order is not
	// guaranteed, so sorting is what lets every subscriber derive the same
	// ranking from the same set without coordination.
	sort.Strings(active)
	n := len(active)
	rank := -1
	for i, name := range active {
		if name == cfg.SubscriberName {
			rank = i
			break
		}
	}

	var maxPart int
	if rank < 0 {
		// Own heartbeat not visible this tick (e.g. the write failed): fall
		// back to a conservative ceil over n+1 contenders instead of
		// claiming a rank that may belong to another subscriber.
		maxPart = (totalPartitions + n) / (n + 1)
	} else {
		maxPart = totalPartitions / n
		if rank < totalPartitions%n {
			maxPart++
		}
	}
	if maxPart < 1 {
		maxPart = 1
	}

	return maxPart
}

// Close cancels every subscription and waits up to subscriptionShutdownTimeout
// for each supervisor. Timed-out supervisors finish asynchronously.
func (s *subscriber) Close() (retErr error) {
	op := metrics.Begin(s.scope, "close", metrics.StorageLatencyBuckets)
	defer func() { op.Complete(retErr) }()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	s.logger.Infow("closing subscriber")

	s.subMu.Lock()
	closing := make([]*subscription, 0, len(s.subscriptions))
	for _, sub := range s.subscriptions {
		s.logger.Debugw("closing subscription",
			"topic", sub.topic,
			"consumer_group", sub.config.ConsumerGroup,
		)
		sub.cancelFunc()
		closing = append(closing, sub)
	}
	s.subscriptions = make(map[string]*subscription)
	s.subMu.Unlock()

	for _, sub := range closing {
		timer := time.NewTimer(s.shutdownTimeout)
		select {
		case <-sub.done:
			timer.Stop()
		case <-timer.C:
			retErr = errors.Join(retErr, fmt.Errorf(
				"subscription shutdown timed out: topic=%q consumer_group=%q",
				sub.topic,
				sub.config.ConsumerGroup,
			))
			metrics.NamedCounter(
				s.scope,
				"close",
				"subscription_timeout",
				1,
				metrics.NewTag("topic", sub.topic),
				metrics.NewTag("consumer_group", sub.config.ConsumerGroup),
			)
			s.logger.Warnw("subscription shutdown timeout",
				"topic", sub.topic,
				"consumer_group", sub.config.ConsumerGroup,
			)
		}
	}

	s.logger.Infow("subscriber closed")
	return retErr
}

func retryBackoffMs(retry extqueue.RetryConfig, attempt int) int64 {
	backoffMs := retry.InitialBackoffMs
	if backoffMs <= 0 {
		return 0
	}

	maxBackoffMs := retry.MaxBackoffMs
	if maxBackoffMs <= 0 || maxBackoffMs > maxRetryBackoffMs {
		maxBackoffMs = maxRetryBackoffMs
	}
	if backoffMs >= maxBackoffMs {
		return maxBackoffMs
	}

	multiplier := retry.BackoffMultiplier
	if multiplier <= 1 || math.IsNaN(multiplier) || attempt <= 1 {
		return backoffMs
	}

	backoff := float64(backoffMs) * math.Pow(multiplier, float64(attempt-1))
	if backoff >= float64(maxBackoffMs) {
		return maxBackoffMs
	}
	return int64(backoff)
}

// deliverableSince returns when a message last became deliverable: its publish
// time, or the end of its last invisibility window (postpone, nack, timeout).
func deliverableSince(publishedAt int64, state DeliveryState, found bool) int64 {
	if found && state.InvisibleUntil > publishedAt {
		return state.InvisibleUntil
	}
	return publishedAt
}

func retryBudgetExhausted(maxAttempts, attempts int) bool {
	return maxAttempts > 0 && attempts >= maxAttempts
}

func validateRetryConfig(retry extqueue.RetryConfig) error {
	if retry.MaxAttempts < 0 {
		return fmt.Errorf("retry MaxAttempts must be non-negative, got %d", retry.MaxAttempts)
	}
	if retry.InitialBackoffMs < 0 {
		return fmt.Errorf("retry InitialBackoffMs must be non-negative, got %d", retry.InitialBackoffMs)
	}
	if retry.MaxBackoffMs < 0 {
		return fmt.Errorf("retry MaxBackoffMs must be non-negative, got %d", retry.MaxBackoffMs)
	}
	if retry.InitialBackoffMs > maxRetryBackoffMs {
		return fmt.Errorf("retry InitialBackoffMs must not exceed %d, got %d", maxRetryBackoffMs, retry.InitialBackoffMs)
	}
	if retry.MaxBackoffMs > maxRetryBackoffMs {
		return fmt.Errorf("retry MaxBackoffMs must not exceed %d, got %d", maxRetryBackoffMs, retry.MaxBackoffMs)
	}
	if retry.MaxBackoffMs > 0 && retry.InitialBackoffMs > retry.MaxBackoffMs {
		return fmt.Errorf("retry InitialBackoffMs (%d) must not exceed MaxBackoffMs (%d)", retry.InitialBackoffMs, retry.MaxBackoffMs)
	}
	if retry.BackoffMultiplier < 0 || math.IsNaN(retry.BackoffMultiplier) || math.IsInf(retry.BackoffMultiplier, 0) {
		return fmt.Errorf("retry BackoffMultiplier must be finite and non-negative, got %v", retry.BackoffMultiplier)
	}
	return nil
}
