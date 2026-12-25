/*
 * Copyright 2026 The RouteServer Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package server

import (
	"context"
	"net"
	"testing"
	"time"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// blockingExtProc keeps a stream open until the client goes away, which is what a
// long-running inference request looks like to the ext-proc server.
type blockingExtProc struct {
	extProcPb.UnimplementedExternalProcessorServer
	streaming chan struct{}
}

func (b *blockingExtProc) Process(stream extProcPb.ExternalProcessor_ProcessServer) error {
	close(b.streaming)
	<-stream.Context().Done()
	return nil
}

// TestStopGrpcServer_ForcesStopWhenStreamStaysOpen pins the shutdown fallback: an
// ext-proc stream lives as long as the inference request it serves, so a peer that
// keeps it open must not be able to block shutdown forever.
func TestStopGrpcServer_ForcesStopWhenStreamStaysOpen(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	handler := &blockingExtProc{streaming: make(chan struct{})}
	grpcServer := grpc.NewServer()
	extProcPb.RegisterExternalProcessorServer(grpcServer, handler)
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	stream, err := extProcPb.NewExternalProcessorClient(conn).Process(context.Background())
	require.NoError(t, err)
	// Hold the stream open on the server side.
	require.NoError(t, stream.Send(&extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_RequestHeaders{
			RequestHeaders: &extProcPb.HttpHeaders{},
		},
	}))

	select {
	case <-handler.streaming:
	case <-time.After(5 * time.Second):
		t.Fatal("server never received the stream")
	}

	// A short timeout must still return: GracefulStop alone would wait for the
	// client to close, which never happens here.
	done := make(chan struct{})
	go func() {
		stopGrpcServer(grpcServer, 200*time.Millisecond)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stopGrpcServer did not return, shutdown would hang")
	}

	assert.Eventually(t, func() bool {
		_, err := stream.Recv()
		return err != nil
	}, 3*time.Second, 50*time.Millisecond, "the stream must be terminated by the forced stop")
}

// TestStopGrpcServer_StopsIdleServerImmediately guards the normal path.
func TestStopGrpcServer_StopsIdleServerImmediately(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	grpcServer := grpc.NewServer()
	go func() { _ = grpcServer.Serve(lis) }()

	done := make(chan struct{})
	go func() {
		stopGrpcServer(grpcServer, 30*time.Second)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("an idle server must stop well before the timeout")
	}
}
