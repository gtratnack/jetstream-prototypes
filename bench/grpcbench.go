package main

import (
	"context"
	"io"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// gRPC with a raw-bytes codec so no protobuf codegen is needed. The wire is still HTTP/2 + gRPC framing.
// Throughput = one client-streaming RPC (server replies once after receiving everything).
// Latency    = unary calls.
type grpcT struct{ cfg Config }

type bytesCodec struct{}

func (bytesCodec) Marshal(v any) ([]byte, error)      { return *(v.(*[]byte)), nil }
func (bytesCodec) Unmarshal(data []byte, v any) error { p := v.(*[]byte); *p = append((*p)[:0], data...); return nil }
func (bytesCodec) Name() string                       { return "bytes" }

type benchSvc interface{}

var benchDesc = grpc.ServiceDesc{
	ServiceName: "bench.Bench",
	HandlerType: (*benchSvc)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Echo",
		Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			var in []byte
			if err := dec(&in); err != nil {
				return nil, err
			}
			return &in, nil
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName:    "Push",
		ClientStreams: true,
		Handler: func(_ any, s grpc.ServerStream) error {
			var in []byte
			for {
				if err := s.RecvMsg(&in); err == io.EOF {
					break
				} else if err != nil {
					return err
				}
			}
			ack := []byte{1}
			return s.SendMsg(&ack)
		},
	}},
}

func (g grpcT) setup() (*grpc.ClientConn, func(), error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	srv := grpc.NewServer(grpc.ForceServerCodec(bytesCodec{}))
	srv.RegisterService(&benchDesc, struct{}{})
	go srv.Serve(lis)

	cc, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(bytesCodec{})))
	if err != nil {
		srv.Stop()
		return nil, nil, err
	}
	return cc, func() { cc.Close(); srv.Stop() }, nil
}

func (g grpcT) Throughput(ctx context.Context, count, size int) (Result, error) {
	cc, stop, err := g.setup()
	if err != nil {
		return Result{}, err
	}
	defer stop()

	stream, err := cc.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, "/bench.Bench/Push")
	if err != nil {
		return Result{}, err
	}
	payload := make([]byte, size)
	// Warm-up: make sure the HTTP/2 connection is established before timing.
	if err := stream.SendMsg(&payload); err != nil {
		return Result{}, err
	}
	start := time.Now()
	for i := 0; i < count; i++ {
		if err := stream.SendMsg(&payload); err != nil {
			return Result{}, err
		}
	}
	if err := stream.CloseSend(); err != nil {
		return Result{}, err
	}
	var reply []byte
	if err := stream.RecvMsg(&reply); err != nil {
		return Result{}, err
	}
	return Result{Elapsed: time.Since(start), Sent: count, Received: count}, nil
}

func (g grpcT) Latency(ctx context.Context, count, size int) (Result, error) {
	cc, stop, err := g.setup()
	if err != nil {
		return Result{}, err
	}
	defer stop()

	payload := make([]byte, size)
	var out []byte
	if err := cc.Invoke(ctx, "/bench.Bench/Echo", &payload, &out); err != nil { // warm-up
		return Result{}, err
	}
	lat := make([]time.Duration, 0, count)
	start := time.Now()
	for i := 0; i < count; i++ {
		t := time.Now()
		if err := cc.Invoke(ctx, "/bench.Bench/Echo", &payload, &out); err != nil {
			return Result{}, err
		}
		lat = append(lat, time.Since(t))
	}
	return Result{Elapsed: time.Since(start), Sent: count, Received: count, Lat: lat}, nil
}
