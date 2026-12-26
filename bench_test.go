package turnstile

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	benchPartitions   = 6
	benchKeyTableSize = 1 << 16
)

func benchLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

func benchAssignments(partitions int) []kafka.PartitionAssignment {
	assignments := make([]kafka.PartitionAssignment, partitions)
	for p := range assignments {
		assignments[p] = kafka.PartitionAssignment{ID: p}
	}
	return assignments
}

func acceptCommit(context.Context, uint64, map[int]int64) error { return nil }

func BenchmarkOffsetManager(b *testing.B) {
	newManager := func(partitions int) *offsetManager {
		m := newOffsetManager(offsetManagerConfig{
			topic:          "t",
			commit:         acceptCommit,
			logger:         benchLogger(),
			minCommitCount: 5,
			maxInterval:    5 * time.Second,
			forceInterval:  5 * time.Second,
			maxRetries:     1,
		})
		m.BeginEpoch(1, benchAssignments(partitions))
		return m
	}

	b.Run("ordered/partitions=100", func(b *testing.B) {
		const partitions = 100
		m := newManager(partitions)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			partition, offset := i%partitions, int64(i/partitions)
			m.Track(partition, offset)
			m.MarkDone(partition, offset)
		}
	})

	for _, window := range []int{100, 1_000, 10_000} {
		b.Run(fmt.Sprintf("reverse/window=%d", window), func(b *testing.B) {
			m := newManager(1)
			b.ReportAllocs()
			b.ResetTimer()
			for base := 0; base < b.N; base += window {
				end := min(base+window, b.N)
				for offset := base; offset < end; offset++ {
					m.Track(0, int64(offset))
				}
				for offset := end - 1; offset >= base; offset-- {
					m.MarkDone(0, int64(offset))
				}
			}
		})
	}

	b.Run("permutation", func(b *testing.B) {
		order := [...]int{5, 2, 0, 7, 1, 3, 4, 6}
		m := newManager(1)
		b.ReportAllocs()
		b.ResetTimer()
		for base := 0; base < b.N; base += len(order) {
			for offset := base; offset < min(base+len(order), b.N); offset++ {
				m.Track(0, int64(offset))
			}
			for _, step := range order {
				if offset := base + step; offset < b.N {
					m.MarkDone(0, int64(offset))
				}
			}
		}
	})
}

func newBusySequencer(keys []string) *keySequencer {
	ks := newKeySequencer()
	for _, key := range keys {
		ks.submit(kafka.Message{}, key)
		ks.submit(kafka.Message{}, key)
	}
	return ks
}

func BenchmarkKeySequencer(b *testing.B) {
	const batch = 1 << 16

	for _, keyCount := range []int{10, 100, 1_000, 10_000} {
		keys := make([]string, keyCount)
		for i := range keys {
			keys[i] = "key-" + strconv.Itoa(i)
		}

		b.Run(fmt.Sprintf("submit/keys=%d", keyCount), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for done := 0; done < b.N; done += batch {
				b.StopTimer()
				ks := newBusySequencer(keys)
				b.StartTimer()
				for i := 0; i < min(batch, b.N-done); i++ {
					ks.submit(kafka.Message{}, keys[i%keyCount])
				}
			}
		})

		b.Run(fmt.Sprintf("release/keys=%d", keyCount), func(b *testing.B) {
			sequencers := make([]*keySequencer, (batch+keyCount-1)/keyCount)
			for i := range sequencers {
				sequencers[i] = newBusySequencer(keys)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for done := 0; done < b.N; done += batch {
				for i := 0; i < min(batch, b.N-done); i++ {
					sequencers[i/keyCount].release(keys[i%keyCount])
				}
				b.StopTimer()
				for _, ks := range sequencers {
					clear(ks.pendingKeys)
				}
				b.StartTimer()
			}
		})

		b.Run(fmt.Sprintf("dequeue-miss/keys=%d", keyCount), func(b *testing.B) {
			ks := newBusySequencer(keys)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, _, ok := ks.tryDequeue(); ok {
					b.Fatal("dequeued a message whose key is held")
				}
			}
		})
	}
}

type benchDistribution struct {
	name      string
	unordered bool
	keys      [][]byte
}

func benchDistributions() []benchDistribution {
	table := func(next func() uint64) [][]byte {
		keys := make([][]byte, benchKeyTableSize)
		for i := range keys {
			keys[i] = []byte("key-" + strconv.FormatUint(next(), 10))
		}
		return keys
	}
	uniform := func(n uint64) [][]byte {
		rng := rand.New(rand.NewPCG(1, n))
		return table(func() uint64 { return rng.Uint64N(n) })
	}
	zipf := rand.NewZipf(rand.New(rand.NewPCG(1, 2)), 1.1, 1, 9_999)

	return []benchDistribution{
		{name: "unordered", unordered: true, keys: uniform(10_000)},
		{name: "keys=uniform/100", keys: uniform(100)},
		{name: "keys=uniform/10k", keys: uniform(10_000)},
		{name: "keys=zipf", keys: table(zipf.Uint64)},
		{name: "keys=hot", keys: table(func() uint64 { return 0 })},
	}
}

type benchHandler struct {
	delay   time.Duration
	busy    atomic.Int64
	pending sync.WaitGroup
}

func (h *benchHandler) HandleMessage(context.Context, Message) error {
	if h.delay > 0 {
		start := time.Now()
		time.Sleep(h.delay)
		h.busy.Add(int64(time.Since(start)))
	}
	h.pending.Done()
	return nil
}

func (h *benchHandler) GetKey(key, _ []byte) string { return string(key) }

type benchReader struct {
	partition int
	offset    int64
	keys      [][]byte
	next      *atomic.Int64
	total     int64
	stop      context.CancelFunc
}

func (r *benchReader) SetOffset(offset int64) error {
	r.offset = offset
	return nil
}

func (r *benchReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	i := r.next.Add(1) - 1
	if i >= r.total {
		r.stop()
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	msg := kafka.Message{
		Topic:     "t",
		Partition: r.partition,
		Offset:    r.offset,
		Key:       r.keys[i&(benchKeyTableSize-1)],
	}
	r.offset++
	return msg, nil
}

func (r *benchReader) Close() error { return nil }

func runPipeline(b *testing.B, dist benchDistribution, maxInFlight int, delay time.Duration) *benchHandler {
	b.Helper()

	handler := &benchHandler{delay: delay}
	handler.pending.Add(b.N)

	c, _ := newFakeConsumer(b, Config{
		Handler:     handler,
		MaxInFlight: maxInFlight,
		UnOrdered:   dist.unordered,
		Logger:      benchLogger(),
	})
	c.offsetManager.commitFunc = acceptCommit

	assignments := benchAssignments(benchPartitions)
	c.offsetManager.BeginEpoch(1, assignments)

	var next atomic.Int64
	ctxs := make([]context.Context, benchPartitions)
	readers := make([]*benchReader, benchPartitions)
	for p := range readers {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctxs[p] = ctx
		readers[p] = &benchReader{partition: p, keys: dist.keys, next: &next, total: int64(b.N), stop: cancel}
	}
	c.newReader = func(_ context.Context, pa kafka.PartitionAssignment) partitionReader {
		return readers[pa.ID]
	}

	if err := c.Start(); err != nil {
		b.Fatalf("Start: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for _, pa := range assignments {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.fetchPartition(ctxs[pa.ID], pa)
		}()
	}
	handler.pending.Wait()
	b.StopTimer()

	if err := c.Stop(); err != nil {
		b.Fatalf("Stop: %v", err)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
	return handler
}

func BenchmarkPipeline(b *testing.B) {
	for _, dist := range benchDistributions() {
		b.Run(dist.name, func(b *testing.B) {
			runPipeline(b, dist, 1000, 0)
		})
	}
}

func BenchmarkPipelineLatency(b *testing.B) {
	for _, dist := range benchDistributions() {
		for _, maxInFlight := range []int{10, 100, 1000} {
			b.Run(fmt.Sprintf("%s/inflight=%d", dist.name, maxInFlight), func(b *testing.B) {
				handler := runPipeline(b, dist, maxInFlight, time.Millisecond)
				slotTime := float64(b.Elapsed()) * float64(maxInFlight)
				b.ReportMetric(float64(handler.busy.Load())/slotTime, "efficiency")
			})
		}
	}
}
