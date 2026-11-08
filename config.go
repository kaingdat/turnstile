package turnstile

import (
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// Config holds the configuration for the Kafka consumer.
type Config struct {
	// Brokers is the list of Kafka broker addresses.
	Brokers []string

	// Dialer is used for every broker connection, group coordination and partition
	// fetches alike. Set it to configure TLS, SASL or client ID. kafka-go dials the
	// group coordinator without a context, so if both Timeout and Deadline are zero,
	// Turnstile uses a copy with kafka.DefaultDialer's 10s Timeout; the caller's
	// Dialer is never modified.
	// Default: nil, meaning kafka.DefaultDialer (plaintext, no auth)
	Dialer *kafka.Dialer

	// GroupID is the consumer group ID.
	GroupID string

	// Topic is the topic to consume from.
	Topic string

	// Handler is the message handler implementation.
	Handler MessageHandler

	// AutoOffsetReset determines where to start reading if no offset exists.
	// Use kafka.FirstOffset or kafka.LastOffset.
	// Default: kafka.LastOffset
	AutoOffsetReset int64

	// MaxInFlight is the maximum number of messages being processed concurrently,
	// shared across all assigned partitions.
	// Default: 1000
	MaxInFlight int

	// MinOffsetCommitCount is the minimum number of messages processed before committing.
	// Default: 5
	MinOffsetCommitCount int64

	// MaxCommitInterval is the maximum time between commits. Once elapsed, a commit
	// fires even below MinOffsetCommitCount, provided the next offset is already done.
	// Default: 5 seconds
	MaxCommitInterval time.Duration

	// ForceCommitInterval is how often the committed offset is advanced to the highest
	// contiguous done offset regardless of the thresholds above. Unlike
	// MaxCommitInterval it fires even when the next offset is still in flight.
	// Default: 5 seconds
	ForceCommitInterval time.Duration

	// MaxCommitRetries is the maximum number of retries for committing offsets.
	// Default: 50
	MaxCommitRetries int

	// CommitRetryDelay is the delay between commit retries.
	// Default: 100ms
	CommitRetryDelay time.Duration

	// UnOrdered disables key sequencing, trading ordering guarantees for throughput.
	// Default: false
	UnOrdered bool

	// RetryCount is the number of times to retry HandleMessage before giving up.
	// Default: 0 (no retries)
	RetryCount int

	// RetryDelay is the delay between retry attempts.
	// Default: 500ms
	RetryDelay time.Duration

	// DeadLetterPersister optionally captures messages that failed after all retries.
	DeadLetterPersister DeadLetterPersister

	// ShutdownTimeout is the total budget for Stop() to drain gracefully; draining the
	// key sequencer and waiting on in-flight handlers share this one deadline. Once it
	// elapses, in-flight handler contexts are canceled. Stop() may still take slightly
	// longer to flush a final commit per partition and to leave the consumer group.
	// Leaving the group has its own 10s bound; past it, Stop() returns ErrCloseTimeout
	// and the leave continues in the background.
	// Default: 30 seconds
	ShutdownTimeout time.Duration

	// Logger is the structured logger used internally. Defaults to slog.Default() if nil.
	Logger *slog.Logger

	// MinBytes is the minimum number of bytes to fetch in a single request.
	// Default: 0 (no minimum)
	MinBytes int

	// MaxBytes is the maximum number of bytes to fetch in a single request.
	// Default: 10MB
	MaxBytes int

	// MaxWait is the maximum time the broker holds a fetch request open waiting for
	// MinBytes to accumulate.
	// Default: 10 seconds
	MaxWait time.Duration

	// SessionTimeout is how long the group coordinator waits without a heartbeat
	// before declaring this member dead and rebalancing.
	// Default: 30 seconds
	SessionTimeout time.Duration

	// RebalanceTimeout is how long the coordinator waits for members to rejoin during
	// a rebalance. Raise it for groups whose members are slow to leave a generation.
	// Default: 30 seconds
	RebalanceTimeout time.Duration

	// HeartbeatInterval is how often this member heartbeats to the coordinator, and
	// should be well below SessionTimeout.
	// Default: 3 seconds
	HeartbeatInterval time.Duration

	// WatchPartitionChanges triggers a rebalance when the topic's partition count
	// changes.
	// Default: false
	WatchPartitionChanges bool

	// PartitionWatchInterval is the poll interval for WatchPartitionChanges.
	// Default: 5 seconds
	PartitionWatchInterval time.Duration
}

func (c *Config) applyDefaults() {
	if c.AutoOffsetReset == 0 {
		c.AutoOffsetReset = kafka.LastOffset
	}

	if c.MaxInFlight == 0 {
		c.MaxInFlight = 1000
	}

	if c.MinOffsetCommitCount == 0 {
		c.MinOffsetCommitCount = 5
	}

	if c.MaxCommitInterval == 0 {
		c.MaxCommitInterval = 5 * time.Second
	}

	if c.ForceCommitInterval == 0 {
		c.ForceCommitInterval = 5 * time.Second
	}

	if c.MaxCommitRetries == 0 {
		c.MaxCommitRetries = 50
	}

	if c.CommitRetryDelay == 0 {
		c.CommitRetryDelay = 100 * time.Millisecond
	}

	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = 30 * time.Second
	}

	if c.MaxBytes == 0 {
		c.MaxBytes = 10e6 // 10MB
	}

	if c.MaxWait == 0 {
		c.MaxWait = 10 * time.Second
	}

	if c.SessionTimeout == 0 {
		c.SessionTimeout = 30 * time.Second
	}

	if c.RebalanceTimeout == 0 {
		c.RebalanceTimeout = 30 * time.Second
	}

	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 3 * time.Second
	}

	if c.PartitionWatchInterval == 0 {
		c.PartitionWatchInterval = 5 * time.Second
	}

	if c.RetryDelay == 0 {
		c.RetryDelay = 500 * time.Millisecond
	}

	if c.Logger == nil {
		c.Logger = slog.Default()
	}

	if d := c.Dialer; d != nil && d.Timeout == 0 && d.Deadline.IsZero() {
		bounded := *d
		bounded.Timeout = kafka.DefaultDialer.Timeout
		c.Dialer = &bounded
	}
}

func (c *Config) Validate() error {
	if len(c.Brokers) == 0 {
		return ErrNoBrokers
	}

	if c.GroupID == "" {
		return ErrNoGroupID
	}

	if c.Topic == "" {
		return ErrNoTopic
	}

	if c.Handler == nil {
		return ErrNoHandler
	}

	return nil
}
