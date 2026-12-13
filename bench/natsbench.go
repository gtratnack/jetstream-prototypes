package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func connect(url, name string) (*nats.Conn, error) {
	return nats.Connect(url, nats.Name(name), nats.NoReconnect())
}

// ---- core NATS (no persistence) ----

type natsCore struct{ cfg Config }

func (n natsCore) Throughput(ctx context.Context, count, size int) (Result, error) {
	pub, err := connect(n.cfg.NatsURL, "bench-pub")
	if err != nil {
		return Result{}, err
	}
	defer pub.Close()
	sub, err := connect(n.cfg.NatsURL, "bench-sub")
	if err != nil {
		return Result{}, err
	}
	defer sub.Close()

	var got atomic.Int64
	done := make(chan struct{})
	s, err := sub.Subscribe("bench.core", func(*nats.Msg) {
		if got.Add(1) == int64(count) {
			close(done)
		}
	})
	if err != nil {
		return Result{}, err
	}
	// Core NATS drops messages for slow subscribers; lift the limits so we measure speed, not loss.
	_ = s.SetPendingLimits(-1, -1)
	if err := sub.Flush(); err != nil {
		return Result{}, err
	}

	payload := make([]byte, size)
	start := time.Now()
	for i := 0; i < count; i++ {
		if err := pub.Publish("bench.core", payload); err != nil {
			return Result{}, err
		}
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
	return Result{Elapsed: time.Since(start), Sent: count, Received: int(got.Load())}, nil
}

func (n natsCore) Latency(ctx context.Context, count, size int) (Result, error) {
	nc, err := connect(n.cfg.NatsURL, "bench-req")
	if err != nil {
		return Result{}, err
	}
	defer nc.Close()
	if _, err := nc.Subscribe("bench.echo", func(m *nats.Msg) { _ = m.Respond(m.Data) }); err != nil {
		return Result{}, err
	}
	if err := nc.Flush(); err != nil {
		return Result{}, err
	}
	payload := make([]byte, size)
	if _, err := nc.RequestWithContext(ctx, "bench.echo", payload); err != nil { // warm-up
		return Result{}, err
	}
	lat := make([]time.Duration, 0, count)
	start := time.Now()
	for i := 0; i < count; i++ {
		t := time.Now()
		if _, err := nc.RequestWithContext(ctx, "bench.echo", payload); err != nil {
			return Result{}, err
		}
		lat = append(lat, time.Since(t))
	}
	return Result{Elapsed: time.Since(start), Sent: count, Received: count, Lat: lat}, nil
}

// ---- JetStream (persisted, acked) ----

type natsJS struct {
	cfg  Config
	mode string // sync | async publish
	ack  bool   // consumer uses explicit acks (else AckNone)
}

func (j natsJS) stream(ctx context.Context, nc *nats.Conn, opts ...jetstream.JetStreamOpt) (jetstream.JetStream, jetstream.Stream, func(), error) {
	js, err := jetstream.New(nc, opts...)
	if err != nil {
		return nil, nil, nil, err
	}
	_ = js.DeleteStream(ctx, "BENCH")
	storage := jetstream.FileStorage
	if j.cfg.JSStorage == "memory" {
		storage = jetstream.MemoryStorage
	}
	st, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "BENCH", Subjects: []string{"bench.js"}, Storage: storage, Retention: jetstream.LimitsPolicy,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return js, st, func() { _ = js.DeleteStream(context.Background(), "BENCH") }, nil
}

func (j natsJS) Throughput(ctx context.Context, count, size int) (Result, error) {
	nc, err := connect(j.cfg.NatsURL, "bench-js")
	if err != nil {
		return Result{}, err
	}
	defer nc.Close()

	var pubErrs atomic.Int64
	js, st, cleanup, err := j.stream(ctx, nc,
		jetstream.WithPublishAsyncMaxPending(4096),
		jetstream.WithPublishAsyncErrHandler(func(jetstream.JetStream, *nats.Msg, error) { pubErrs.Add(1) }))
	if err != nil {
		return Result{}, err
	}
	defer cleanup()

	policy := jetstream.AckExplicitPolicy
	if !j.ack {
		policy = jetstream.AckNonePolicy
	}
	cons, err := st.CreateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: policy})
	if err != nil {
		return Result{}, err
	}

	var got atomic.Int64
	done := make(chan struct{})
	cc, err := cons.Consume(func(m jetstream.Msg) {
		if j.ack {
			_ = m.Ack()
		}
		if got.Add(1) == int64(count) {
			close(done)
		}
	}, jetstream.PullMaxMessages(1000))
	if err != nil {
		return Result{}, err
	}
	defer cc.Stop()

	payload := make([]byte, size)
	start := time.Now()
	for i := 0; i < count; i++ {
		switch j.mode {
		case "sync":
			if _, err := js.Publish(ctx, "bench.js", payload); err != nil {
				return Result{}, err
			}
		default:
			if _, err := js.PublishAsync("bench.js", payload); err != nil {
				return Result{}, err
			}
		}
	}
	if j.mode == "async" {
		select {
		case <-js.PublishAsyncComplete():
		case <-ctx.Done():
		}
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
	if os.Getenv("BENCH_DEBUG") != "" {
		info, _ := st.Info(ctx)
		ci, _ := cons.Info(ctx)
		fmt.Fprintf(os.Stderr, "DEBUG count=%d got=%d stream.msgs=%d last_seq=%d delivered=%d redelivered=%d\n",
			count, got.Load(), info.State.Msgs, info.State.LastSeq, ci.Delivered.Consumer, ci.NumRedelivered)
	}
	if e := pubErrs.Load(); e > 0 {
		return Result{}, fmt.Errorf("%d async publish errors", e)
	}
	return Result{Elapsed: time.Since(start), Sent: count, Received: int(got.Load())}, nil
}

// Latency here is the publish->ack round trip for one durable message at a time.
func (j natsJS) Latency(ctx context.Context, count, size int) (Result, error) {
	if j.mode != "sync" {
		return Result{}, errUnsupported
	}
	nc, err := connect(j.cfg.NatsURL, "bench-js")
	if err != nil {
		return Result{}, err
	}
	defer nc.Close()
	js, _, cleanup, err := j.stream(ctx, nc)
	if err != nil {
		return Result{}, err
	}
	defer cleanup()

	payload := make([]byte, size)
	if _, err := js.Publish(ctx, "bench.js", payload); err != nil { // warm-up
		return Result{}, err
	}
	lat := make([]time.Duration, 0, count)
	start := time.Now()
	for i := 0; i < count; i++ {
		t := time.Now()
		if _, err := js.Publish(ctx, "bench.js", payload); err != nil {
			return Result{}, err
		}
		lat = append(lat, time.Since(t))
	}
	return Result{Elapsed: time.Since(start), Sent: count, Received: count, Lat: lat}, nil
}
