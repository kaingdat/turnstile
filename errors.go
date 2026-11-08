package turnstile

import "errors"

var (
	ErrNoBrokers = errors.New("turnstile: no brokers specified")
	ErrNoGroupID = errors.New("turnstile: no group ID specified")
	ErrNoTopic   = errors.New("turnstile: no topic specified")
	ErrNoHandler = errors.New("turnstile: no message handler specified")

	// ErrStaleGeneration means the group moved past the generation an offset was
	// tracked under. The commit is dropped without touching the network, since the
	// broker would reject it anyway; commit retries treat it as terminal.
	ErrStaleGeneration = errors.New("turnstile: consumer group generation is stale")

	// ErrCloseTimeout means Stop() gave up waiting to leave the consumer group. The
	// leave continues in the background; if it never completes, the coordinator
	// evicts the member once SessionTimeout elapses.
	ErrCloseTimeout = errors.New("turnstile: timed out leaving the consumer group")
)
