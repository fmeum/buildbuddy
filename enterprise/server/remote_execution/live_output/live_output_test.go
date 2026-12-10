package live_output

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testredis"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/byte_stream_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	bspb "google.golang.org/genproto/googleapis/bytestream"
	gstatus "google.golang.org/grpc/status"
)

const instanceName = "instance"

// completions lets tests complete executions.
type completions struct {
	mu    sync.Mutex
	chans map[string]chan *repb.ExecuteResponse
}

func (c *completions) get(executionID string) chan *repb.ExecuteResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.chans == nil {
		c.chans = map[string]chan *repb.ExecuteResponse{}
	}
	ch, ok := c.chans[executionID]
	if !ok {
		ch = make(chan *repb.ExecuteResponse, 1)
		c.chans[executionID] = ch
	}
	return ch
}

func (c *completions) complete(executionID string, rsp *repb.ExecuteResponse) {
	c.get(executionID) <- rsp
}

func (c *completions) await(ctx context.Context, executionID string) (*repb.ExecuteResponse, error) {
	select {
	case rsp := <-c.get(executionID):
		return rsp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type testServer struct {
	env         *real_environment.RealEnv
	client      bspb.ByteStreamClient
	completions *completions
}

func setup(t *testing.T) *testServer {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2")))
	te.SetRemoteExecutionRedisPubSubClient(testredis.Start(t).Client())

	delegate, err := byte_stream_server.NewByteStreamServer(te)
	require.NoError(t, err)
	c := &completions{}
	server, err := NewByteStreamServer(te, delegate, c.await)
	require.NoError(t, err)

	grpcServer, runFunc, lis := testenv.RegisterLocalGRPCServer(t, te)
	bspb.RegisterByteStreamServer(grpcServer, server)
	go runFunc()
	conn, err := testenv.LocalGRPCConn(context.Background(), lis)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return &testServer{env: te, client: bspb.NewByteStreamClient(conn), completions: c}
}

func (ts *testServer) userContext(t *testing.T, userID string) context.Context {
	ctx, err := ts.env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(context.Background(), userID)
	require.NoError(t, err)
	return ctx
}

func newExecutionID() string {
	d := &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 123}
	return digest.NewCASResourceName(d, instanceName, repb.DigestFunction_SHA256).NewUploadString()
}

// startRead starts reading the stream and returns a channel that receives the
// output and the final error once the read ends.
type readResult struct {
	data []byte
	err  error
}

func startRead(ctx context.Context, t *testing.T, client bspb.ByteStreamClient, req *bspb.ReadRequest) (<-chan []byte, <-chan readResult) {
	chunks := make(chan []byte, 100)
	result := make(chan readResult, 1)
	stream, err := client.Read(ctx, req)
	require.NoError(t, err)
	go func() {
		var buf bytes.Buffer
		for {
			rsp, err := stream.Recv()
			if err == io.EOF {
				result <- readResult{data: buf.Bytes()}
				return
			}
			if err != nil {
				result <- readResult{data: buf.Bytes(), err: err}
				return
			}
			buf.Write(rsp.GetData())
			chunks <- rsp.GetData()
		}
	}()
	return chunks, result
}

func waitForResult(t *testing.T, result <-chan readResult) readResult {
	select {
	case r := <-result:
		return r
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for read to finish")
		return readResult{}
	}
}

func receive(t *testing.T, chunks <-chan []byte, want string) {
	var got []byte
	for len(got) < len(want) {
		select {
		case c := <-chunks:
			got = append(got, c...)
		case <-time.After(10 * time.Second):
			require.FailNowf(t, "timed out", "received %q, want %q", got, want)
		}
	}
	require.Equal(t, want, string(got))
}

// writeAll writes the chunks to the stream and returns the error of the write.
// If finish is false, the write is ended without finishing it, as an executor
// would if it stopped streaming.
func writeAll(ctx context.Context, t *testing.T, client bspb.ByteStreamClient, resourceName string, chunks []string, finish bool) error {
	stream, err := client.Write(ctx)
	require.NoError(t, err)
	var offset int64
	for i, chunk := range chunks {
		req := &bspb.WriteRequest{WriteOffset: offset, Data: []byte(chunk), FinishWrite: finish && i == len(chunks)-1}
		if i == 0 {
			req.ResourceName = resourceName
		}
		if err := stream.Send(req); err != nil {
			break
		}
		offset += int64(len(chunk))
	}
	_, err = stream.CloseAndRecv()
	if !finish && status.IsInvalidArgumentError(err) {
		// The server rejects writes that end without finish_write, but keeps
		// the output that it received.
		return nil
	}
	return err
}

func TestParseResourceName(t *testing.T) {
	executionID := newExecutionID()
	for _, name := range []string{Stdout, Stderr} {
		gotID, gotName, ok := parseResourceName(ResourceName(executionID, name))
		require.True(t, ok)
		assert.Equal(t, executionID, gotID)
		assert.Equal(t, name, gotName)
	}
	for _, rn := range []string{
		executionID,
		executionID + "/streams/output",
		"instance/streams/stdout",
		"foo/streams/stdout",
		digest.NewCASResourceName(&repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1}, "", repb.DigestFunction_SHA256).DownloadString(),
	} {
		_, _, ok := parseResourceName(rn)
		assert.False(t, ok, "%q", rn)
	}
}

func TestReadFollowsWrites(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	executionID := newExecutionID()
	rn := ResourceName(executionID, Stdout)

	chunks, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: rn})

	stream, err := ts.client.Write(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&bspb.WriteRequest{ResourceName: rn, Data: []byte("hello ")}))
	receive(t, chunks, "hello ")
	require.NoError(t, stream.Send(&bspb.WriteRequest{WriteOffset: 6, Data: []byte("world")}))
	receive(t, chunks, "world")
	require.NoError(t, stream.Send(&bspb.WriteRequest{WriteOffset: 11, FinishWrite: true}))
	rsp, err := stream.CloseAndRecv()
	require.NoError(t, err)
	assert.Equal(t, int64(11), rsp.GetCommittedSize())

	// The read ends at the end of the streamed output, even though the
	// execution hasn't completed yet.
	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Equal(t, "hello world", string(r.data))
}

func TestReadAfterWriteFinished(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	rn := ResourceName(newExecutionID(), Stderr)
	require.NoError(t, writeAll(ctx, t, ts.client, rn, []string{"abc", "def", "ghi"}, true /*=finish*/))

	for _, tc := range []struct {
		offset, limit int64
		want          string
	}{
		{0, 0, "abcdefghi"},
		{4, 0, "efghi"},
		{2, 5, "cdefg"},
		{9, 0, ""},
	} {
		_, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: rn, ReadOffset: tc.offset, ReadLimit: tc.limit})
		r := waitForResult(t, result)
		require.NoError(t, r.err)
		assert.Equal(t, tc.want, string(r.data), "offset %d, limit %d", tc.offset, tc.limit)
	}

	_, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: rn, ReadOffset: 10})
	r := waitForResult(t, result)
	require.True(t, status.IsOutOfRangeError(r.err), "%v", r.err)
}

func TestReadSendsOutputFromResultIfNotStreamed(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	executionID := newExecutionID()
	output := "the complete output"
	d, err := cachetools.UploadBlobToCAS(ctx, ts.client, instanceName, repb.DigestFunction_SHA256, []byte(output))
	require.NoError(t, err)

	_, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: ResourceName(executionID, Stdout), ReadOffset: 4})
	ts.completions.complete(executionID, &repb.ExecuteResponse{Result: &repb.ActionResult{StdoutDigest: d}})

	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Equal(t, output[4:], string(r.data))
}

func TestReadSendsInlinedOutputFromResult(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	executionID := newExecutionID()

	_, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: ResourceName(executionID, Stderr), ReadLimit: 3})
	ts.completions.complete(executionID, &repb.ExecuteResponse{Result: &repb.ActionResult{StderrRaw: []byte("inlined")}})

	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Equal(t, "inl", string(r.data))
}

func TestReadFillsInMissingOutputFromResult(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	executionID := newExecutionID()
	rn := ResourceName(executionID, Stdout)
	output := "streamed part, rest"
	d, err := cachetools.UploadBlobToCAS(ctx, ts.client, instanceName, repb.DigestFunction_SHA256, []byte(output))
	require.NoError(t, err)

	chunks, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: rn})
	// The executor stops streaming without finishing the write.
	err = writeAll(ctx, t, ts.client, rn, []string{"streamed ", "part"}, false /*=finish*/)
	require.NoError(t, err)
	receive(t, chunks, "streamed part")

	ts.completions.complete(executionID, &repb.ExecuteResponse{Result: &repb.ActionResult{StdoutDigest: d}})
	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Equal(t, output, string(r.data))
}

func TestReadWaitsForResultIfStreamHasGap(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	executionID := newExecutionID()
	rn := ResourceName(executionID, Stdout)
	output := "0123456789"
	d, err := cachetools.UploadBlobToCAS(ctx, ts.client, instanceName, repb.DigestFunction_SHA256, []byte(output))
	require.NoError(t, err)

	// The stream only has the output starting at offset 5, e.g. because the
	// executor restarted the write after an error.
	stream, err := ts.client.Write(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&bspb.WriteRequest{ResourceName: rn, WriteOffset: 5, Data: []byte("56789"), FinishWrite: true}))
	_, err = stream.CloseAndRecv()
	require.NoError(t, err)

	_, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: rn, ReadOffset: 2})
	select {
	case r := <-result:
		require.FailNowf(t, "read finished before the execution completed", "%+v", r)
	case <-time.After(100 * time.Millisecond):
	}
	ts.completions.complete(executionID, &repb.ExecuteResponse{Result: &repb.ActionResult{StdoutDigest: d}})
	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Equal(t, output[2:], string(r.data))
}

func TestReadEndsWithStreamedOutputIfExecutionFailed(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	executionID := newExecutionID()
	rn := ResourceName(executionID, Stdout)

	require.NoError(t, writeAll(ctx, t, ts.client, rn, []string{"partial"}, false /*=finish*/))
	_, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: rn})
	ts.completions.complete(executionID, &repb.ExecuteResponse{Status: gstatus.New(codes.Unavailable, "executor went away").Proto()})

	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Equal(t, "partial", string(r.data))
}

func TestOutputIsIsolatedByGroup(t *testing.T) {
	ts := setup(t)
	executionID := newExecutionID()
	rn := ResourceName(executionID, Stdout)
	require.NoError(t, writeAll(ts.userContext(t, "US1"), t, ts.client, rn, []string{"secret"}, true /*=finish*/))

	_, result := startRead(ts.userContext(t, "US2"), t, ts.client, &bspb.ReadRequest{ResourceName: rn})
	ts.completions.complete(executionID, &repb.ExecuteResponse{Status: gstatus.New(codes.Unavailable, "failed").Proto()})
	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Empty(t, r.data)
}

func TestRestartedWriteReplacesOutput(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	rn := ResourceName(newExecutionID(), Stdout)
	require.NoError(t, writeAll(ctx, t, ts.client, rn, []string{"first attempt"}, false /*=finish*/))
	require.NoError(t, writeAll(ctx, t, ts.client, rn, []string{"second"}, true /*=finish*/))

	_, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: rn})
	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Equal(t, "second", string(r.data))
}

func TestWriteLimits(t *testing.T) {
	flags.Set(t, "remote_execution.live_output_max_size_bytes", 10)
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	rn := ResourceName(newExecutionID(), Stdout)

	err := writeAll(ctx, t, ts.client, rn, []string{"0123456789", "0"}, true /*=finish*/)
	require.True(t, status.IsResourceExhaustedError(err), "%v", err)

	stream, err := ts.client.Write(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&bspb.WriteRequest{ResourceName: rn, WriteOffset: 0, Data: []byte("a")}))
	require.NoError(t, stream.Send(&bspb.WriteRequest{WriteOffset: 3, Data: []byte("b")}))
	_, err = stream.CloseAndRecv()
	require.True(t, status.IsInvalidArgumentError(err), "%v", err)
}

func TestOtherResourcesAreDelegated(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	blob := []byte("some blob")
	d, err := cachetools.UploadBlobToCAS(ctx, ts.client, instanceName, repb.DigestFunction_SHA256, blob)
	require.NoError(t, err)
	var buf bytes.Buffer
	require.NoError(t, cachetools.GetBlob(ctx, ts.client, digest.NewCASResourceName(d, instanceName, repb.DigestFunction_SHA256), &buf))
	assert.Equal(t, blob, buf.Bytes())
}

func TestWriter(t *testing.T) {
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	rn := ResourceName(newExecutionID(), Stdout)
	chunks, result := startRead(ctx, t, ts.client, &bspb.ReadRequest{ResourceName: rn})

	w := NewWriter(ctx, ts.client, rn)
	_, err := w.Write([]byte("line 1\n"))
	require.NoError(t, err)
	receive(t, chunks, "line 1\n")
	large := strings.Repeat("x", 3*maxChunkSizeBytes+17)
	_, err = w.Write([]byte(large))
	require.NoError(t, err)
	_, err = w.Write([]byte("line 3\n"))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	r := waitForResult(t, result)
	require.NoError(t, r.err)
	assert.Equal(t, "line 1\n"+large+"line 3\n", string(r.data))

	// Writes after Close are dropped.
	n, err := w.Write([]byte("late"))
	require.NoError(t, err)
	assert.Equal(t, 4, n)
}

func TestWriterStopsSilentlyOnErrors(t *testing.T) {
	flags.Set(t, "remote_execution.live_output_max_size_bytes", 10)
	ts := setup(t)
	ctx := ts.userContext(t, "US1")
	rn := ResourceName(newExecutionID(), Stdout)

	w := NewWriter(ctx, ts.client, rn)
	for range 100 {
		n, err := w.Write([]byte("0123456789"))
		require.NoError(t, err)
		require.Equal(t, 10, n)
	}
	require.NoError(t, w.Close())
}

func TestWriterWithoutOutputDoesNotWrite(t *testing.T) {
	w := NewWriter(context.Background(), &unusedClient{t: t}, "unused")
	require.NoError(t, w.Close())
	n, err := w.Write([]byte("late"))
	require.NoError(t, err)
	assert.Equal(t, 4, n)
}

type unusedClient struct {
	bspb.ByteStreamClient
	t *testing.T
}

func (c *unusedClient) Write(ctx context.Context, opts ...grpc.CallOption) (bspb.ByteStream_WriteClient, error) {
	c.t.Error("unexpected write")
	return nil, errors.New("unexpected write")
}
