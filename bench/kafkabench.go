package main

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Kafka API (Redpanda). One topic, one partition, replication 1, acks=all, no compression:
// the closest analogue of "one JetStream stream, R1, acked".
//
//	kafka-async: records produced with Produce() (client batches), then Flush.
//	kafka-sync : ProduceSync() one record at a time.
type kafkaT struct {
	cfg  Config
	mode string // async | sync
}

const kafkaTopic = "bench"

func (k kafkaT) producer() (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(k.cfg.KafkaBrokers),
		kgo.DefaultProduceTopic(kafkaTopic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.ProducerLinger(0),
		kgo.MaxBufferedRecords(100000),
	)
}

func (k kafkaT) topic(ctx context.Context) (func(), error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.cfg.KafkaBrokers))
	if err != nil {
		return nil, err
	}
	adm := kadm.NewClient(cl)
	_, _ = adm.DeleteTopics(ctx, kafkaTopic)
	// Deletion is asynchronous on the broker; retry creation briefly.
	var cerr error
	for i := 0; i < 50; i++ {
		var resp kadm.CreateTopicResponse
		resp, cerr = adm.CreateTopic(ctx, 1, 1, nil, kafkaTopic)
		if cerr == nil && resp.Err == nil {
			cerr = nil
			break
		}
		if cerr == nil {
			cerr = resp.Err
		}
		time.Sleep(100 * time.Millisecond)
	}
	if cerr != nil {
		cl.Close()
		return nil, cerr
	}
	return func() {
		_, _ = adm.DeleteTopics(context.Background(), kafkaTopic)
		cl.Close()
	}, nil
}

func (k kafkaT) Throughput(ctx context.Context, count, size int) (Result, error) {
	cleanup, err := k.topic(ctx)
	if err != nil {
		return Result{}, err
	}
	defer cleanup()

	prod, err := k.producer()
	if err != nil {
		return Result{}, err
	}
	defer prod.Close()
	cons, err := kgo.NewClient(
		kgo.SeedBrokers(k.cfg.KafkaBrokers),
		kgo.ConsumeTopics(kafkaTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return Result{}, err
	}
	defer cons.Close()

	payload := make([]byte, size)
	// Warm-up: one record through the full path so connections and assignment are ready.
	if err := prod.ProduceSync(ctx, &kgo.Record{Value: payload}).FirstErr(); err != nil {
		return Result{}, err
	}
	for got := 0; got < 1; {
		f := cons.PollFetches(ctx)
		if err := f.Err(); err != nil {
			return Result{}, err
		}
		got += f.NumRecords()
	}

	start := time.Now()
	errc := make(chan error, 1)
	go func() {
		if k.mode == "sync" {
			for i := 0; i < count; i++ {
				if err := prod.ProduceSync(ctx, &kgo.Record{Value: payload}).FirstErr(); err != nil {
					errc <- err
					return
				}
			}
		} else {
			var failed error
			for i := 0; i < count; i++ {
				prod.Produce(ctx, &kgo.Record{Value: payload}, func(_ *kgo.Record, err error) {
					if err != nil {
						failed = err
					}
				})
			}
			if err := prod.Flush(ctx); err != nil {
				errc <- err
				return
			}
			if failed != nil {
				errc <- failed
				return
			}
		}
		errc <- nil
	}()

	got := 0
	for got < count {
		f := cons.PollFetches(ctx)
		if err := f.Err(); err != nil {
			return Result{Elapsed: time.Since(start), Sent: count, Received: got}, err
		}
		got += f.NumRecords()
	}
	elapsed := time.Since(start)
	if err := <-errc; err != nil {
		return Result{}, fmt.Errorf("produce: %w", err)
	}
	return Result{Elapsed: elapsed, Sent: count, Received: got}, nil
}

// Latency = ProduceSync round trip (produce -> acks=all response).
func (k kafkaT) Latency(ctx context.Context, count, size int) (Result, error) {
	if k.mode != "sync" {
		return Result{}, errUnsupported
	}
	cleanup, err := k.topic(ctx)
	if err != nil {
		return Result{}, err
	}
	defer cleanup()
	prod, err := k.producer()
	if err != nil {
		return Result{}, err
	}
	defer prod.Close()

	payload := make([]byte, size)
	if err := prod.ProduceSync(ctx, &kgo.Record{Value: payload}).FirstErr(); err != nil { // warm-up
		return Result{}, err
	}
	lat := make([]time.Duration, 0, count)
	start := time.Now()
	for i := 0; i < count; i++ {
		t := time.Now()
		if err := prod.ProduceSync(ctx, &kgo.Record{Value: payload}).FirstErr(); err != nil {
			return Result{}, err
		}
		lat = append(lat, time.Since(t))
	}
	return Result{Elapsed: time.Since(start), Sent: count, Received: count, Lat: lat}, nil
}
