//go:build integration
// +build integration

package tests

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaingdat/turnstile"
	"github.com/segmentio/kafka-go"
)

const testTLSBroker = "localhost:9093"

func tlsDialer(t *testing.T) *kafka.Dialer {
	t.Helper()
	path := os.Getenv("TURNSTILE_TLS_CA_FILE")
	if path == "" {
		t.Fatal("TURNSTILE_TLS_CA_FILE is not set; run the suite through scripts/test_integration.sh")
	}
	pem, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading test CA: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatalf("no certificates in %s", path)
	}
	return &kafka.Dialer{
		Timeout:   10 * time.Second,
		DualStack: true,
		TLS:       &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
	}
}

func TestTLSConsumption(t *testing.T) {
	const count = 20

	topic := uniqueName(testTopic, "tls")
	groupID := uniqueName(testGroupID, "tls")
	createTopic(t, topic, 1)
	writeMessages(t, topic, createTestMessages(topic, 0, count, "key", "value"))

	handler := newTestMessageHandler()
	consumer, err := turnstile.NewConsumer(turnstile.Config{
		Brokers:              []string{testTLSBroker},
		Dialer:               tlsDialer(t),
		GroupID:              groupID,
		Topic:                topic,
		Handler:              handler,
		AutoOffsetReset:      kafka.FirstOffset,
		MaxWait:              testMaxWait,
		MinOffsetCommitCount: 1,
		MaxCommitInterval:    250 * time.Millisecond,
		ForceCommitInterval:  250 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %v", err)
	}
	if err := consumer.Start(); err != nil {
		t.Fatalf("Failed to start consumer: %v", err)
	}
	defer consumer.Stop()

	if !waitForCondition(messageTimeout, 100*time.Millisecond, func() bool {
		return handler.GetProcessedCount() >= count
	}) {
		t.Fatalf("Expected %d messages processed over TLS, got %d", count, handler.GetProcessedCount())
	}

	client := &kafka.Client{Addr: kafka.TCP(testBroker)}
	var committed int64
	if !waitForCondition(messageTimeout, 100*time.Millisecond, func() bool {
		offsets := fetchCommittedOffsets(client, groupID, topic, 1)
		committed = offsets[0]
		return committed == count
	}) {
		t.Fatalf("committed offset = %d, want %d", committed, count)
	}
}

type joinFailureCounter struct {
	next  slog.Handler
	count *atomic.Int64
}

func (h joinFailureCounter) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= slog.LevelError || h.next.Enabled(ctx, l)
}

func (h joinFailureCounter) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "Failed to join consumer group" {
		r.Attrs(func(a slog.Attr) bool {
			if err, ok := a.Value.Any().(error); ok && a.Key == "err" &&
				(errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
				h.count.Add(1)
			}
			return true
		})
	}
	if !h.next.Enabled(ctx, r.Level) {
		return nil
	}
	return h.next.Handle(ctx, r)
}

func (h joinFailureCounter) WithAttrs(attrs []slog.Attr) slog.Handler {
	return joinFailureCounter{next: h.next.WithAttrs(attrs), count: h.count}
}

func (h joinFailureCounter) WithGroup(name string) slog.Handler {
	return joinFailureCounter{next: h.next.WithGroup(name), count: h.count}
}

func TestTLSListenerRejectsPlaintext(t *testing.T) {
	topic := uniqueName(testTopic, "tls-plaintext")
	groupID := uniqueName(testGroupID, "tls-plaintext")
	createTopic(t, topic, 1)
	writeMessages(t, topic, createTestMessages(topic, 0, 5, "key", "value"))

	handler := newTestMessageHandler()
	joinFailures := new(atomic.Int64)
	consumer, err := turnstile.NewConsumer(turnstile.Config{
		Brokers:         []string{testTLSBroker},
		GroupID:         groupID,
		Topic:           topic,
		Handler:         handler,
		AutoOffsetReset: kafka.FirstOffset,
		MaxWait:         testMaxWait,
		Logger:          slog.New(joinFailureCounter{next: slog.Default().Handler(), count: joinFailures}),
	})
	if err != nil {
		t.Fatalf("Failed to create consumer: %v", err)
	}
	if err := consumer.Start(); err != nil {
		t.Fatalf("Failed to start consumer: %v", err)
	}

	rejected := waitForCondition(messageTimeout, 100*time.Millisecond, func() bool {
		return joinFailures.Load() > 0
	})

	stopped := make(chan error, 1)
	go func() { stopped <- consumer.Stop() }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Errorf("Stop: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Stop did not return against a listener rejecting plaintext")
	}

	if !rejected {
		t.Fatalf("no group join failure within %v; the TLS listener did not reject plaintext", messageTimeout)
	}
	if got := handler.GetProcessedCount(); got != 0 {
		t.Fatalf("processed %d messages through a TLS listener without TLS, want 0", got)
	}
}
