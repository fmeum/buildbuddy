// Package live_output streams the stdout and stderr of actions to clients
// while the actions execute.
//
// The execution server advertises the resource names returned by ResourceName
// in the stdout_stream_name and stderr_stream_name fields of the
// ExecuteOperationMetadata that it sends for an execution. The executor running
// the action writes the output to these resource names with ByteStream.Write,
// which appends each chunk to a Redis stream, and clients follow that Redis
// stream with ByteStream.Read.
//
// Executors stream output on a best-effort basis: they may not stream an
// action's output at all, stop streaming it early or lose parts of it. Readers
// detect missing output using the offset stored with each chunk and send the
// rest from the stdout or stderr of the action result once the execution has
// completed, so that a read always returns the complete output.
package live_output

import (
	"context"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/byte_stream_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/go-redis/redis/v8"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	bspb "google.golang.org/genproto/googleapis/bytestream"
)

var (
	enabled      = flag.Bool("remote_execution.enable_live_output", false, "If true, advertise the stdout and stderr of executions as ByteStream resources that clients can read while the executions run, e.g. for Bazel's --test_output=streamed. Executors only stream the output of test actions, and only if --executor.enable_live_test_output is set; the output of other executions becomes readable once they complete.")
	maxSizeBytes = flag.Int64("remote_execution.live_output_max_size_bytes", 16*1024*1024, "The maximum number of bytes of an execution's stdout or stderr that are buffered in Redis for live output readers. Readers receive output beyond this limit once the execution completes.")
	ttl          = flag.Duration("remote_execution.live_output_ttl", 1*time.Hour, "How long the live output of an execution is kept in Redis after it was last written to.")
)

const (
	// Stdout is the name of the stream of an execution's standard output.
	Stdout = "stdout"
	// Stderr is the name of the stream of an execution's standard error.
	Stderr = "stderr"

	// streamsSegment separates the execution ID from the stream name in
	// resource names.
	streamsSegment = "/streams/"

	// How long the live output of an execution is kept in Redis after the
	// executor finished writing it. Readers that arrive later read the output
	// from the action result instead.
	ttlAfterFinish = 1 * time.Minute

	// How long a read waits for new output before checking whether the
	// execution has completed. This only bounds the delay with which readers
	// notice that an execution has completed if its output wasn't (fully)
	// streamed, since streamed output ends with an explicit marker.
	readPollInterval = 1 * time.Second

	// The maximum number of Redis stream entries read at once.
	readBatchSize = 100

	// Fields of the entries of the Redis stream that holds a live output
	// stream.
	offsetField = "o" // The offset of the entry's data in the output.
	dataField   = "d" // Output data, absent in end of stream markers.
	eofField    = "e" // Present in the marker that ends the stream.
)

// Enabled returns whether the live output of executions is served.
func Enabled() bool {
	return *enabled
}

// ResourceName returns the ByteStream resource name of the output stream with
// the given name (Stdout or Stderr) of the execution with the given ID.
func ResourceName(executionID, name string) string {
	return executionID + streamsSegment + name
}

// parseResourceName returns the execution ID and the stream name from a
// resource name returned by ResourceName.
func parseResourceName(resourceName string) (executionID, name string, ok bool) {
	i := strings.LastIndex(resourceName, streamsSegment)
	if i < 0 {
		return "", "", false
	}
	executionID, name = resourceName[:i], resourceName[i+len(streamsSegment):]
	if name != Stdout && name != Stderr {
		return "", "", false
	}
	// Execution IDs are upload resource names, which can't be mistaken for
	// live output resource names since they end with the blob size.
	if _, err := digest.ParseUploadResourceName(executionID); err != nil {
		return "", "", false
	}
	return executionID, name, true
}

// AddStreamNames sets the names of the live output streams of the execution
// with the given ID in the given metadata.
func AddStreamNames(md *repb.ExecuteOperationMetadata, executionID string) {
	md.StdoutStreamName = ResourceName(executionID, Stdout)
	md.StderrStreamName = ResourceName(executionID, Stderr)
}

// CompletionFunc blocks until the execution with the given ID has completed
// and returns its response, which is nil if it completed without one.
type CompletionFunc func(ctx context.Context, executionID string) (*repb.ExecuteResponse, error)

// Register makes the ByteStream server of env also serve the live output
// streams of executions, if enabled. awaitCompletion is used by readers to wait
// for output that wasn't streamed.
func Register(env *real_environment.RealEnv, awaitCompletion CompletionFunc) error {
	if !Enabled() {
		return nil
	}
	if env.GetByteStreamServer() == nil {
		return status.FailedPreconditionError("live output requires a ByteStream server")
	}
	server, err := NewByteStreamServer(env, env.GetByteStreamServer(), awaitCompletion)
	if err != nil {
		return err
	}
	env.SetByteStreamServer(server)
	return nil
}

// ByteStreamServer serves the live output streams of executions and delegates
// requests for all other resources to another ByteStream server.
type ByteStreamServer struct {
	bspb.ByteStreamServer

	authenticator   interfaces.Authenticator
	rdb             redis.UniversalClient
	awaitCompletion CompletionFunc
}

// NewByteStreamServer returns a ByteStream server that serves live output
// streams and delegates all other requests to the given server, which is also
// used to read the output of completed executions from the CAS.
func NewByteStreamServer(env environment.Env, delegate bspb.ByteStreamServer, awaitCompletion CompletionFunc) (*ByteStreamServer, error) {
	rdb := env.GetRemoteExecutionRedisPubSubClient()
	if rdb == nil {
		return nil, status.FailedPreconditionError("live output requires Redis")
	}
	return &ByteStreamServer{
		ByteStreamServer: delegate,
		authenticator:    env.GetAuthenticator(),
		rdb:              rdb,
		awaitCompletion:  awaitCompletion,
	}, nil
}

// redisKey returns the key of the Redis stream that holds the output stream
// with the given name of the given execution. Since the key includes the group
// of the authenticated user, readers can only read output written by members
// of their own group.
func (s *ByteStreamServer) redisKey(ctx context.Context, executionID, name string) (string, error) {
	userPrefix, err := prefix.UserPrefix(ctx, s.authenticator)
	if err != nil {
		return "", err
	}
	return "liveOutput/" + userPrefix + executionID + "/" + name, nil
}

func (s *ByteStreamServer) Write(stream bspb.ByteStream_WriteServer) error {
	req, err := stream.Recv()
	if err == nil {
		if executionID, name, ok := parseResourceName(req.GetResourceName()); ok {
			return s.write(stream, req, executionID, name)
		}
	}
	return s.ByteStreamServer.Write(&peekedWriteStream{ByteStream_WriteServer: stream, req: req, err: err})
}

// peekedWriteStream returns a request that was already received from the
// underlying stream before receiving any further requests from it.
type peekedWriteStream struct {
	bspb.ByteStream_WriteServer
	req      *bspb.WriteRequest
	err      error
	returned bool
}

func (s *peekedWriteStream) Recv() (*bspb.WriteRequest, error) {
	if !s.returned {
		s.returned = true
		return s.req, s.err
	}
	return s.ByteStream_WriteServer.Recv()
}

// write appends the output received from the stream to the Redis stream.
func (s *ByteStreamServer) write(stream bspb.ByteStream_WriteServer, req *bspb.WriteRequest, executionID, name string) error {
	ctx := stream.Context()
	resourceName := req.GetResourceName()
	key, err := s.redisKey(ctx, executionID, name)
	if err != nil {
		return err
	}
	offset := req.GetWriteOffset()
	if offset == 0 {
		// The executor is (re)starting the stream, e.g. because the execution
		// is being retried, so drop any output of previous attempts.
		if err := s.rdb.Del(ctx, key).Err(); err != nil {
			return status.UnavailableErrorf("reset live output: %s", err)
		}
	}
	for {
		if req.GetWriteOffset() != offset {
			return status.InvalidArgumentErrorf("live output write_offset is %d, expected %d", req.GetWriteOffset(), offset)
		}
		if r := req.GetResourceName(); r != "" && r != resourceName {
			return status.InvalidArgumentErrorf("live output resource name changed from %q to %q", resourceName, r)
		}
		data := req.GetData()
		if offset+int64(len(data)) > *maxSizeBytes {
			return status.ResourceExhaustedErrorf("live output exceeds the limit of %d bytes", *maxSizeBytes)
		}
		pipe := s.rdb.Pipeline()
		if len(data) > 0 {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: key,
				Values: []any{offsetField, offset, dataField, data},
			})
		}
		offset += int64(len(data))
		keyTTL := *ttl
		if req.GetFinishWrite() {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: key,
				Values: []any{offsetField, offset, eofField, 1},
			})
			keyTTL = min(keyTTL, ttlAfterFinish)
		}
		pipe.Expire(ctx, key, keyTTL)
		if _, err := pipe.Exec(ctx); err != nil {
			return status.UnavailableErrorf("append live output: %s", err)
		}
		if req.GetFinishWrite() {
			return stream.SendAndClose(&bspb.WriteResponse{CommittedSize: offset})
		}
		req, err = stream.Recv()
		if err == io.EOF {
			return status.InvalidArgumentError("live output write ended without finish_write")
		}
		if err != nil {
			return err
		}
	}
}

func (s *ByteStreamServer) Read(req *bspb.ReadRequest, stream bspb.ByteStream_ReadServer) error {
	if executionID, name, ok := parseResourceName(req.GetResourceName()); ok {
		return s.read(req, stream, executionID, name)
	}
	return s.ByteStreamServer.Read(req, stream)
}

type completion struct {
	rsp *repb.ExecuteResponse
	err error
}

// read sends the output of an execution as it is appended to the Redis stream,
// until the executor marks the end of the output. If output is missing from the
// Redis stream, it waits for the execution to complete and sends the rest of
// the output from the action result.
func (s *ByteStreamServer) read(req *bspb.ReadRequest, stream bspb.ByteStream_ReadServer, executionID, name string) error {
	if err := byte_stream_server.CheckReadPreconditions(req); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	key, err := s.redisKey(ctx, executionID, name)
	if err != nil {
		return err
	}

	completed := make(chan completion, 1)
	go func() {
		rsp, err := s.awaitCompletion(ctx, executionID)
		completed <- completion{rsp: rsp, err: err}
	}()

	r := &outputReader{stream: stream, start: req.GetReadOffset(), offset: req.GetReadOffset(), end: -1}
	if req.GetReadLimit() > 0 {
		r.end = req.GetReadOffset() + req.GetReadLimit()
	}
	lastID := "0"
	for {
		select {
		case c := <-completed:
			if c.err != nil {
				return c.err
			}
			// The executor finishes writing to the Redis stream before it
			// reports completion, so the stream now holds all the output that
			// was streamed.
			done, err := s.follow(ctx, r, key, &lastID, -1 /*=don't block*/)
			if done || err != nil {
				return err
			}
			return s.sendFromResult(stream, r, c.rsp, executionID, name)
		default:
		}
		done, err := s.follow(ctx, r, key, &lastID, readPollInterval)
		if done || err != nil {
			return err
		}
		if r.missingOutput {
			break
		}
	}

	// Since the Redis stream lacks some of the output, it can only be sent
	// once the execution has completed.
	select {
	case c := <-completed:
		if c.err != nil {
			return c.err
		}
		return s.sendFromResult(stream, r, c.rsp, executionID, name)
	case <-ctx.Done():
		return status.FromContextError(ctx)
	}
}

// follow reads new entries of the Redis stream, starting after lastID, and
// sends the output in them to the reader. If block is non-negative, it waits up
// to that long for new entries. It returns true if the reader received all the
// output it asked for, and stops early if output is missing from the stream.
func (s *ByteStreamServer) follow(ctx context.Context, r *outputReader, key string, lastID *string, block time.Duration) (done bool, err error) {
	for !r.missingOutput {
		streams, err := s.rdb.XRead(ctx, &redis.XReadArgs{
			Streams: []string{key, *lastID},
			Count:   readBatchSize,
			Block:   block,
		}).Result()
		if err == redis.Nil {
			return false, nil
		}
		if err != nil {
			if ctx.Err() != nil {
				return false, status.FromContextError(ctx)
			}
			return false, status.UnavailableErrorf("read live output: %s", err)
		}
		if len(streams) != 1 || len(streams[0].Messages) == 0 {
			return false, nil
		}
		for _, msg := range streams[0].Messages {
			*lastID = msg.ID
			e, err := parseEntry(msg)
			if err != nil {
				return false, err
			}
			done, err := r.process(e)
			if done || err != nil {
				return done, err
			}
		}
		if block >= 0 {
			// Return to let the caller check whether the execution completed.
			return false, nil
		}
	}
	return false, nil
}

// sendFromResult sends the output that the reader hasn't received yet from the
// result of the completed execution.
func (s *ByteStreamServer) sendFromResult(stream bspb.ByteStream_ReadServer, r *outputReader, rsp *repb.ExecuteResponse, executionID, name string) error {
	result := rsp.GetResult()
	if result == nil {
		// The execution failed without running the action to completion, so
		// the output that was streamed is all there is.
		return nil
	}
	raw, d := result.GetStdoutRaw(), result.GetStdoutDigest()
	if name == Stderr {
		raw, d = result.GetStderrRaw(), result.GetStderrDigest()
	}
	size := d.GetSizeBytes()
	if len(raw) > 0 {
		size = int64(len(raw))
	}
	if r.start > size {
		return status.OutOfRangeErrorf("read_offset %d is past the end of the output (%d bytes)", r.start, size)
	}
	end := size
	if r.end >= 0 {
		end = min(end, r.end)
	}
	if r.offset >= end {
		return nil
	}
	if len(raw) > 0 {
		return stream.Send(&bspb.ReadResponse{Data: raw[r.offset:end]})
	}
	executionRN, err := digest.ParseUploadResourceName(executionID)
	if err != nil {
		return err
	}
	rn := digest.NewCASResourceName(d, executionRN.GetInstanceName(), executionRN.GetDigestFunction())
	return s.ByteStreamServer.Read(&bspb.ReadRequest{
		ResourceName: rn.DownloadString(),
		ReadOffset:   r.offset,
		ReadLimit:    end - r.offset,
	}, stream)
}

// entry is an entry of the Redis stream that holds an output stream.
type entry struct {
	// The offset of data in the output, or the size of the output if eof is
	// set.
	offset int64
	data   string
	eof    bool
}

func parseEntry(msg redis.XMessage) (entry, error) {
	offset, ok := msg.Values[offsetField].(string)
	if !ok {
		return entry{}, status.InternalErrorf("live output entry %s has no offset", msg.ID)
	}
	o, err := strconv.ParseInt(offset, 10, 64)
	if err != nil {
		return entry{}, status.InternalErrorf("live output entry %s has an invalid offset: %s", msg.ID, err)
	}
	data, _ := msg.Values[dataField].(string)
	_, eof := msg.Values[eofField]
	return entry{offset: o, data: data, eof: eof}, nil
}

// outputReader tracks the progress of a read of an output stream.
type outputReader struct {
	stream bspb.ByteStream_ReadServer
	// The read offset requested by the reader.
	start int64
	// The offset of the next byte to send.
	offset int64
	// The offset at which to stop sending, or -1 to send all output.
	end int64
	// Whether output that the reader hasn't received yet is missing from the
	// Redis stream.
	missingOutput bool
}

// process sends the part of the entry's output that the reader hasn't received
// yet and returns whether the reader received all the output it asked for.
func (r *outputReader) process(e entry) (done bool, err error) {
	if e.offset > r.offset {
		r.missingOutput = true
		return false, nil
	}
	if e.eof {
		if e.offset < r.start {
			return false, status.OutOfRangeErrorf("read_offset %d is past the end of the output (%d bytes)", r.start, e.offset)
		}
		// If the reader received more output than there is, it received it
		// from a previous attempt of the execution. Since it can't be taken
		// back, just end the stream.
		return true, nil
	}
	if e.offset+int64(len(e.data)) <= r.offset {
		// The reader already received this output.
		return false, nil
	}
	data := e.data[r.offset-e.offset:]
	if r.end >= 0 {
		data = data[:min(int64(len(data)), r.end-r.offset)]
	}
	if len(data) > 0 {
		if err := r.stream.Send(&bspb.ReadResponse{Data: []byte(data)}); err != nil {
			return false, err
		}
		r.offset += int64(len(data))
	}
	return r.end >= 0 && r.offset >= r.end, nil
}
