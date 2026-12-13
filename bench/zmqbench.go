package main

import (
	"context"
	"fmt"
	"time"

	zmq "github.com/pebbe/zmq4"
)

// ZMQ over TCP loopback via libzmq. No broker and no persistence.
type zmqT struct{ cfg Config }

const zmqIO = 15 * time.Second

func (z zmqT) Throughput(ctx context.Context, count, size int) (Result, error) {
	pull, err := zmq.NewSocket(zmq.PULL)
	if err != nil {
		return Result{}, err
	}
	defer pull.Close()
	push, err := zmq.NewSocket(zmq.PUSH)
	if err != nil {
		return Result{}, err
	}
	defer push.Close()
	for _, s := range []*zmq.Socket{pull, push} {
		_ = s.SetLinger(0)
	}
	_ = pull.SetRcvhwm(z.cfg.ZMQHWM)
	_ = push.SetSndhwm(z.cfg.ZMQHWM)
	_ = pull.SetRcvtimeo(zmqIO)
	_ = push.SetSndtimeo(zmqIO)

	if err := pull.Bind("tcp://127.0.0.1:*"); err != nil {
		return Result{}, err
	}
	ep, err := pull.GetLastEndpoint()
	if err != nil {
		return Result{}, err
	}
	if err := push.Connect(ep); err != nil {
		return Result{}, err
	}

	ready := make(chan struct{})
	done := make(chan int, 1)
	go func() {
		if _, err := pull.RecvBytes(0); err != nil { // warm-up message: connection is up
			close(ready)
			done <- 0
			return
		}
		close(ready)
		n := 0
		for n < count {
			if _, err := pull.RecvBytes(0); err != nil {
				break
			}
			n++
		}
		done <- n
	}()

	payload := make([]byte, size)
	if _, err := push.SendBytes(payload, 0); err != nil {
		return Result{}, err
	}
	<-ready
	start := time.Now()
	for i := 0; i < count; i++ {
		if _, err := push.SendBytes(payload, 0); err != nil {
			<-done
			return Result{}, err
		}
	}
	n := <-done
	return Result{Elapsed: time.Since(start), Sent: count, Received: n}, nil
}

func (z zmqT) Latency(ctx context.Context, count, size int) (Result, error) {
	rep, err := zmq.NewSocket(zmq.REP)
	if err != nil {
		return Result{}, err
	}
	defer rep.Close()
	req, err := zmq.NewSocket(zmq.REQ)
	if err != nil {
		return Result{}, err
	}
	defer req.Close()
	for _, s := range []*zmq.Socket{rep, req} {
		_ = s.SetLinger(0)
		_ = s.SetRcvtimeo(zmqIO)
		_ = s.SetSndtimeo(zmqIO)
	}
	if err := rep.Bind("tcp://127.0.0.1:*"); err != nil {
		return Result{}, err
	}
	ep, _ := rep.GetLastEndpoint()
	if err := req.Connect(ep); err != nil {
		return Result{}, err
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < count+1; i++ { // +1 warm-up
			m, err := rep.RecvBytes(0)
			if err != nil {
				return
			}
			if _, err := rep.SendBytes(m, 0); err != nil {
				return
			}
		}
	}()

	payload := make([]byte, size)
	lat := make([]time.Duration, 0, count)
	var start time.Time
	for i := 0; i < count+1; i++ {
		t := time.Now()
		if _, err := req.SendBytes(payload, 0); err != nil {
			return Result{}, err
		}
		if _, err := req.RecvBytes(0); err != nil {
			return Result{}, fmt.Errorf("zmq req: %w", err)
		}
		if i == 0 {
			start = time.Now()
			continue
		}
		lat = append(lat, time.Since(t))
	}
	<-done
	return Result{Elapsed: time.Since(start), Sent: count, Received: count, Lat: lat}, nil
}
