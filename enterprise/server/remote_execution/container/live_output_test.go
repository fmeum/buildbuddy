package container_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTeeLiveOutput_WithoutLiveOutput(t *testing.T) {
	stdio := &interfaces.Stdio{}
	got, finish := container.TeeLiveOutput(context.Background(), stdio)
	require.Same(t, stdio, got)
	res := &interfaces.CommandResult{Stdout: []byte("out")}
	require.Same(t, res, finish(res))
	assert.Equal(t, "out", string(res.Stdout))
}

func TestTeeLiveOutput_CapturesOutput(t *testing.T) {
	var liveStdout, liveStderr bytes.Buffer
	ctx := container.WithLiveOutput(context.Background(), &liveStdout, &liveStderr)
	stdio, finish := container.TeeLiveOutput(ctx, &interfaces.Stdio{})

	// Simulate a container that writes to the provided writers and therefore
	// doesn't capture the output itself.
	_, err := stdio.Stdout.Write([]byte("out"))
	require.NoError(t, err)
	_, err = stdio.Stderr.Write([]byte("err"))
	require.NoError(t, err)
	res := finish(&interfaces.CommandResult{ExitCode: 3})

	assert.Equal(t, "out", liveStdout.String())
	assert.Equal(t, "err", liveStderr.String())
	assert.Equal(t, "out", string(res.Stdout))
	assert.Equal(t, "err", string(res.Stderr))
	assert.Equal(t, 3, res.ExitCode)
}

func TestTeeLiveOutput_KeepsCallerWriters(t *testing.T) {
	var liveStdout, liveStderr, callerStdout bytes.Buffer
	ctx := container.WithLiveOutput(context.Background(), &liveStdout, &liveStderr)
	stdio, finish := container.TeeLiveOutput(ctx, &interfaces.Stdio{Stdout: &callerStdout})

	_, err := stdio.Stdout.Write([]byte("out"))
	require.NoError(t, err)
	_, err = stdio.Stderr.Write([]byte("err"))
	require.NoError(t, err)
	res := finish(&interfaces.CommandResult{})

	assert.Equal(t, "out", callerStdout.String())
	assert.Equal(t, "out", liveStdout.String())
	assert.Equal(t, "err", liveStderr.String())
	// Output written to the caller's writer isn't captured.
	assert.Empty(t, res.Stdout)
	assert.Equal(t, "err", string(res.Stderr))
}

func TestTeeLiveOutput_DoesNotOverwriteCapturedOutput(t *testing.T) {
	var liveStdout, liveStderr bytes.Buffer
	ctx := container.WithLiveOutput(context.Background(), &liveStdout, &liveStderr)
	_, finish := container.TeeLiveOutput(ctx, &interfaces.Stdio{})

	res := finish(&interfaces.CommandResult{Stdout: []byte("captured")})
	assert.Equal(t, "captured", string(res.Stdout))
}
