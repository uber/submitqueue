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

package messagequeue

// SubscriptionConfig holds per-subscription configuration.
// Each subscription (topic) can have its own settings for polling,
// batching, retries, and dead letter queue behavior.
type SubscriptionConfig struct {
	// SubscriberName uniquely identifies this subscriber instance for partition leases.
	// Different workers should use different names (e.g., hostname, pod name, UUID).
	// Combined with ConsumerGroup, this determines which worker owns a partition lease.
	SubscriberName string

	// ConsumerGroup identifies this consumer for offset tracking.
	// Different consumer groups maintain independent offsets.
	ConsumerGroup string

	// PollIntervalMs is how often to poll for new messages (in milliseconds).
	PollIntervalMs int64

	// MaxPollIntervalMs caps how far polling of a partition that keeps
	// finding nothing to deliver backs off from PollIntervalMs (in
	// milliseconds). It is also the most a message published to a quiet
	// partition may wait before being picked up. A value at or below
	// PollIntervalMs disables backoff.
	MaxPollIntervalMs int64

	// PartitionDiscoveryIntervalMs is how often to discover partitions,
	// attempt lease acquisition, and reconcile partition workers (in
	// milliseconds). Separate from PollIntervalMs: message polling needs low
	// latency, while discovery drives topic-wide queries whose volume
	// multiplies with subscribers and topics and whose outcome only changes
	// on membership or partition changes.
	PartitionDiscoveryIntervalMs int64

	// BatchSize is the maximum number of messages to fetch per poll.
	BatchSize int

	// VisibilityTimeoutMs is how long a message is invisible after being fetched (in milliseconds).
	// If the worker crashes or doesn't ack/nack in time, the message becomes
	// visible again after this duration.
	VisibilityTimeoutMs int64

	// LeaseRenewalIntervalMs is how often to renew partition leases (in milliseconds).
	LeaseRenewalIntervalMs int64

	// LeaseDurationMs is how long a lease is valid without renewal (in milliseconds).
	// Stale leases (not renewed within this duration) can be stolen by other workers.
	LeaseDurationMs int64

	// Retry configures message retry behavior.
	Retry RetryConfig

	// DLQ configures dead letter queue behavior.
	DLQ DLQConfig
}

// RetryConfig configures message retry behavior.
type RetryConfig struct {
	// MaxAttempts is the maximum number of processing attempts.
	// After this many attempts, the message is moved to DLQ (if enabled).
	// Zero means unlimited attempts.
	MaxAttempts int

	// InitialBackoffMs is the delay after the first failed attempt (in milliseconds).
	// A non-positive value disables retry delay.
	InitialBackoffMs int64

	// MaxBackoffMs is the maximum retry delay (in milliseconds).
	// A non-positive value leaves the delay without a caller-provided cap;
	// implementations may still impose a safety ceiling.
	MaxBackoffMs int64

	// BackoffMultiplier scales the delay after each failed attempt.
	// Values less than or equal to one produce a constant delay.
	BackoffMultiplier float64
}

// DLQConfig configures dead letter queue behavior.
type DLQConfig struct {
	// Enabled enables dead letter queue.
	Enabled bool

	// TopicSuffix is appended to the original topic name to create the DLQ topic.
	// For example, if original topic is "orders" and suffix is "_dlq", DLQ topic will be "orders_dlq".
	TopicSuffix string
}

// DLQSubscriptionConfig returns a final-DLQ reconciliation subscription.
// It disables a second-level DLQ and sets MaxAttempts to zero (unlimited).
// Paired with errs.AlwaysRetryableProcessor, errors redeliver until the
// reconciliation converges or an operator removes the message.
func DLQSubscriptionConfig(subscriberName, consumerGroup string) SubscriptionConfig {
	config := DefaultSubscriptionConfig(subscriberName, consumerGroup)
	config.DLQ.Enabled = false
	config.Retry.MaxAttempts = 0
	return config
}

// ExtendedSubscriptionConfig returns a subscription with a longer retry window
// before dead-lettering. It is intended for idempotent stages where transient
// dependency failures should have more time to recover.
func ExtendedSubscriptionConfig(subscriberName, consumerGroup string) SubscriptionConfig {
	config := DefaultSubscriptionConfig(subscriberName, consumerGroup)
	config.Retry.MaxAttempts = 10
	config.Retry.InitialBackoffMs = 5000
	config.Retry.MaxBackoffMs = 60000
	return config
}

// SingleMessageSubscriptionConfig uses extended retries and fetches at most one message per poll.
// Use it when holding a message must prevent prefetching later messages in its partition.
func SingleMessageSubscriptionConfig(subscriberName, consumerGroup string) SubscriptionConfig {
	config := ExtendedSubscriptionConfig(subscriberName, consumerGroup)
	config.BatchSize = 1
	return config
}

// DefaultSubscriptionConfig returns a SubscriptionConfig with sensible defaults.
func DefaultSubscriptionConfig(subscriberName, consumerGroup string) SubscriptionConfig {
	return SubscriptionConfig{
		SubscriberName:               subscriberName,
		ConsumerGroup:                consumerGroup,
		PollIntervalMs:               100,  // 100ms
		MaxPollIntervalMs:            1000, // 1s
		PartitionDiscoveryIntervalMs: 1000, // 1s
		BatchSize:                    10,
		VisibilityTimeoutMs:          60000, // 60s
		LeaseRenewalIntervalMs:       10000, // 10s
		LeaseDurationMs:              30000, // 30s
		Retry: RetryConfig{
			MaxAttempts:       3,
			InitialBackoffMs:  1000,  // 1s
			MaxBackoffMs:      30000, // 30s
			BackoffMultiplier: 2.0,
		},
		DLQ: DLQConfig{
			Enabled:     true,
			TopicSuffix: "_dlq",
		},
	}
}
