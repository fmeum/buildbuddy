package live_output

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"

	bspb "google.golang.org/genproto/googleapis/bytestream"
)

const (
	// The maximum amount of output buffered by a Writer that hasn't been sent
	// yet. If the output is produced faster than it can be sent, the Writer
	// stops streaming and readers receive the rest of the output once the
	// execution completes.
	maxPendingBytes = 8 * 1024 * 1024

	// The maximum size of the data sent in a single WriteRequest.
	maxChunkSizeBytes = 64 * 1024

	// How long Close waits for the remaining output to be sent.
	closeTimeout = 5 * time.Second
)

// Writer streams one of the outputs of an executing action to the live output
// stream with the given resource name using ByteStream.Write.
//
// Writes never block and never fail, so that streaming can't slow down or
// break the action. Instead, the Writer stops streaming if the output can't be
// sent, and readers receive the rest of the output from the action result once
// the execution completes.
type Writer struct {
	ctx          context.Context
	cancel       context.CancelFunc
	client       bspb.ByteStreamClient
	resourceName string

	// Signals the sending goroutine that there is new output or that the
	// Writer was closed.
	wake chan struct{}
	// Closed when the sending goroutine exits.
	done chan struct{}

	mu      sync.Mutex
	pending []byte
	started bool
	closed  bool
	failed  bool
}

// NewWriter returns a Writer for the live output stream with the given
// resource name. The ByteStream.Write call is only started once there is
// output, using the given context, and must be finished by calling Close.
func NewWriter(ctx context.Context, client bspb.ByteStreamClient, resourceName string) *Writer {
	ctx, cancel := context.WithCancel(ctx)
	return &Writer{
		ctx:          ctx,
		cancel:       cancel,
		client:       client,
		resourceName: resourceName,
		wake:         make(chan struct{}, 1),
		done:         make(chan struct{}),
	}
}

func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(p) == 0 || w.closed || w.failed {
		return len(p), nil
	}
	if len(w.pending)+len(p) > maxPendingBytes {
		log.CtxInfof(w.ctx, "Stopped streaming live output to %q since it can't be sent fast enough", w.resourceName)
		w.failLocked()
		return len(p), nil
	}
	w.pending = append(w.pending, p...)
	if !w.started {
		w.started = true
		go w.send()
	}
	w.signal()
	return len(p), nil
}

// Close sends the remaining output and finishes the write, waiting a bounded
// amount of time for both to complete.
func (w *Writer) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	started := w.started
	w.mu.Unlock()
	if !started {
		w.cancel()
		return nil
	}
	w.signal()
	select {
	case <-w.done:
	case <-time.After(closeTimeout):
		log.CtxInfof(w.ctx, "Timed out sending the remaining live output to %q", w.resourceName)
		w.cancel()
		<-w.done
	}
	w.cancel()
	return nil
}

func (w *Writer) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *Writer) failLocked() {
	w.failed = true
	w.pending = nil
	w.cancel()
	w.signal()
}

func (w *Writer) fail(err error) {
	log.CtxInfof(w.ctx, "Stopped streaming live output to %q: %s", w.resourceName, err)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failLocked()
}

// send writes the pending output to the stream until the Writer is closed.
func (w *Writer) send() {
	defer close(w.done)
	stream, err := w.client.Write(w.ctx)
	if err != nil {
		w.fail(err)
		return
	}
	var offset int64
	resourceName := w.resourceName
	sendRequest := func(data []byte, finish bool) error {
		req := &bspb.WriteRequest{
			ResourceName: resourceName,
			WriteOffset:  offset,
			Data:         data,
			FinishWrite:  finish,
		}
		// Only the first request needs to name the resource.
		resourceName = ""
		if err := stream.Send(req); err != nil {
			if err == io.EOF {
				// The server ended the call, the reason is returned by
				// CloseAndRecv.
				_, err = stream.CloseAndRecv()
			}
			return err
		}
		offset += int64(len(data))
		return nil
	}
	for {
		select {
		case <-w.wake:
		case <-w.ctx.Done():
			w.fail(w.ctx.Err())
			return
		}
		w.mu.Lock()
		data, closed, failed := w.pending, w.closed, w.failed
		w.pending = nil
		w.mu.Unlock()
		if failed {
			return
		}
		for len(data) > 0 {
			n := min(len(data), maxChunkSizeBytes)
			if err := sendRequest(data[:n], false /*=finish*/); err != nil {
				w.fail(err)
				return
			}
			data = data[n:]
		}
		if closed {
			if err := sendRequest(nil, true /*=finish*/); err != nil {
				w.fail(err)
				return
			}
			if _, err := stream.CloseAndRecv(); err != nil {
				w.fail(err)
			}
			return
		}
	}
}
