// bench compares NATS core, JetStream, ZMQ and gRPC on one machine over TCP loopback.
//
//	go run . -transports core,zmq,grpc -modes throughput,latency -counts 500,1000,10000 -sizes 128,1024
//
// Output is CSV on stdout; progress goes to stderr.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Result of one run. Elapsed runs from the first send to the last message being received.
type Result struct {
	Elapsed  time.Duration
	Sent     int
	Received int
	Lat      []time.Duration // per-request round trips (latency mode)
}

type Transport interface {
	Throughput(ctx context.Context, count, size int) (Result, error)
	Latency(ctx context.Context, count, size int) (Result, error)
}

var errUnsupported = errors.New("unsupported")

type Config struct {
	NatsURL      string
	JSStorage    string // file | memory
	ZMQHWM       int
	KafkaBrokers string
}

func factory(name string, c Config) (Transport, error) {
	switch name {
	case "core":
		return natsCore{c}, nil
	case "js-sync":
		return natsJS{cfg: c, mode: "sync", ack: true}, nil
	case "js-async":
		return natsJS{cfg: c, mode: "async", ack: true}, nil
	case "js-async-noack":
		return natsJS{cfg: c, mode: "async", ack: false}, nil
	case "kafka-async":
		return kafkaT{cfg: c, mode: "async"}, nil
	case "kafka-sync":
		return kafkaT{cfg: c, mode: "sync"}, nil
	case "zmq":
		return zmqT{c}, nil
	case "grpc":
		return grpcT{c}, nil
	}
	return nil, fmt.Errorf("unknown transport %q", name)
}

func main() {
	var (
		transports = flag.String("transports", "core,js-sync,js-async,js-async-noack,zmq,grpc", "comma list")
		modes      = flag.String("modes", "throughput,latency", "throughput,latency")
		counts     = flag.String("counts", "500,1000,10000", "message counts")
		sizes      = flag.String("sizes", "128,1024", "payload bytes")
		runs       = flag.Int("runs", 3, "measured runs per case")
		warmup     = flag.Int("warmup", 1, "discarded runs per case")
		timeout    = flag.Duration("timeout", 60*time.Second, "per-run timeout")
		cfg        Config
	)
	flag.StringVar(&cfg.NatsURL, "nats-url", "nats://127.0.0.1:4222", "NATS server")
	flag.StringVar(&cfg.JSStorage, "js-storage", "file", "JetStream storage: file|memory")
	flag.IntVar(&cfg.ZMQHWM, "zmq-hwm", 100000, "ZMQ send/recv high-water mark (messages)")
	flag.StringVar(&cfg.KafkaBrokers, "kafka-brokers", "127.0.0.1:19092", "Kafka-API brokers (Redpanda)")
	flag.Parse()

	fmt.Println("transport,mode,count,size,run,seconds,msgs_per_sec,mb_per_sec,received,p50_us,p99_us,max_us")

	for _, tn := range split(*transports) {
		t, err := factory(tn, cfg)
		if err != nil {
			fatal(err)
		}
		for _, mode := range split(*modes) {
			for _, count := range ints(*counts) {
				for _, size := range ints(*sizes) {
					for i := -*warmup; i < *runs; i++ {
						ctx, cancel := context.WithTimeout(context.Background(), *timeout)
						var r Result
						var err error
						if mode == "latency" {
							r, err = t.Latency(ctx, count, size)
						} else {
							r, err = t.Throughput(ctx, count, size)
						}
						cancel()
						if errors.Is(err, errUnsupported) {
							break
						}
						if err != nil {
							fmt.Fprintf(os.Stderr, "ERR %s %s n=%d size=%d: %v\n", tn, mode, count, size, err)
							break
						}
						if i < 0 {
							continue
						}
						report(tn, mode, count, size, i+1, r)
					}
				}
			}
		}
	}
}

func report(tn, mode string, count, size, run int, r Result) {
	sec := r.Elapsed.Seconds()
	mps, mbps := 0.0, 0.0
	if sec > 0 {
		mps = float64(r.Received) / sec
		mbps = mps * float64(size) / 1e6
	}
	p50, p99, max := "", "", ""
	if len(r.Lat) > 0 {
		sort.Slice(r.Lat, func(i, j int) bool { return r.Lat[i] < r.Lat[j] })
		p50 = us(pct(r.Lat, 0.50))
		p99 = us(pct(r.Lat, 0.99))
		max = us(r.Lat[len(r.Lat)-1])
	}
	fmt.Printf("%s,%s,%d,%d,%d,%.6f,%.0f,%.2f,%d,%s,%s,%s\n", tn, mode, count, size, run, sec, mps, mbps, r.Received, p50, p99, max)
}

func pct(s []time.Duration, p float64) time.Duration { return s[int(float64(len(s)-1)*p)] }
func us(d time.Duration) string                      { return strconv.FormatInt(d.Microseconds(), 10) }
func split(s string) []string                        { return strings.Split(s, ",") }
func ints(s string) []int {
	var out []int
	for _, p := range split(s) {
		n, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil {
			fatal(err)
		}
		out = append(out, n)
	}
	return out
}
func fatal(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
