package net

import (
	"context"
	"testing"

	"github.com/bookingcom/carbonapi/pkg/types"
	capi_v2_grpc "github.com/go-graphite/protocol/carbonapi_v2_grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type compressionGRPCClient struct {
	compressed int
}

func (client *compressionGRPCClient) Invoke(_ context.Context, _ string, _, _ any, opts ...grpc.CallOption) error {
	return client.record(opts)
}

func (client *compressionGRPCClient) NewStream(_ context.Context, _ *grpc.StreamDesc, _ string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, client.record(opts)
}

func (client *compressionGRPCClient) record(opts []grpc.CallOption) error {
	for _, opt := range opts {
		if compressor, ok := opt.(grpc.CompressorCallOption); ok && compressor.CompressorType == "gzip" {
			client.compressed++
		}
	}
	return status.Error(codes.NotFound, "fixture")
}

// spec: All three Graphite gRPC fetch methods request gzip compression.
func TestPerfGRPCFetchCompression(t *testing.T) {
	client := &compressionGRPCClient{}
	backend := &GrpcBackend{NetBackend: &NetBackend{}, carbonV2Client: capi_v2_grpc.NewCarbonV2Client(client)}
	_, _ = backend.Render(t.Context(), types.NewRenderRequest([]string{"example.metric"}, 1, 2))
	_, _ = backend.Find(t.Context(), types.FindRequest{Query: "example.*"})
	_, _ = backend.Info(t.Context(), types.InfoRequest{Target: "example.metric"})
	if client.compressed != 3 {
		t.Fatalf("%d gRPC calls requested gzip; want 3", client.compressed)
	}
}
