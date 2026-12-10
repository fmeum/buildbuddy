package container

import (
	"bytes"
	"context"
	"io"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
)

type liveOutputKey struct{}

type liveOutputWriters struct {
	stdout, stderr io.Writer
}

// WithLiveOutput returns a context which makes CommandContainer.Run also write
// the stdout and stderr of the command to the given writers while it runs, in
// addition to capturing them in the CommandResult.
//
// The writers must not block or return errors, since this would affect the
// command.
func WithLiveOutput(ctx context.Context, stdout, stderr io.Writer) context.Context {
	return context.WithValue(ctx, liveOutputKey{}, &liveOutputWriters{stdout: stdout, stderr: stderr})
}

// LiveOutput returns the live output writers attached to the context with
// WithLiveOutput, if any.
func LiveOutput(ctx context.Context) (stdout, stderr io.Writer, ok bool) {
	w, ok := ctx.Value(liveOutputKey{}).(*liveOutputWriters)
	if !ok {
		return nil, nil, false
	}
	return w.stdout, w.stderr, true
}

// TeeLiveOutput returns the Stdio with which to run a command so that its
// output is also written to the live output writers attached to the context
// with WithLiveOutput. If there are none, or stdio is nil, it returns stdio
// unchanged.
//
// Containers only capture the output of a command in its CommandResult if
// there is no Stdout or Stderr writer, so the returned Stdio captures that
// output itself, and the returned function must be called with the result of
// the command to put it into the result.
func TeeLiveOutput(ctx context.Context, stdio *interfaces.Stdio) (*interfaces.Stdio, func(*interfaces.CommandResult) *interfaces.CommandResult) {
	liveStdout, liveStderr, ok := LiveOutput(ctx)
	if !ok || stdio == nil {
		return stdio, func(res *interfaces.CommandResult) *interfaces.CommandResult { return res }
	}
	tee := *stdio
	var stdoutBuf, stderrBuf *bytes.Buffer
	if tee.Stdout == nil {
		stdoutBuf = &bytes.Buffer{}
		tee.Stdout = io.MultiWriter(stdoutBuf, liveStdout)
	} else {
		tee.Stdout = io.MultiWriter(tee.Stdout, liveStdout)
	}
	if tee.Stderr == nil {
		stderrBuf = &bytes.Buffer{}
		tee.Stderr = io.MultiWriter(stderrBuf, liveStderr)
	} else {
		tee.Stderr = io.MultiWriter(tee.Stderr, liveStderr)
	}
	return &tee, func(res *interfaces.CommandResult) *interfaces.CommandResult {
		if res == nil {
			return nil
		}
		// Don't overwrite output that the container captured anyway.
		if stdoutBuf != nil && len(res.Stdout) == 0 {
			res.Stdout = stdoutBuf.Bytes()
		}
		if stderrBuf != nil && len(res.Stderr) == 0 {
			res.Stderr = stderrBuf.Bytes()
		}
		return res
	}
}
