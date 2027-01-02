// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package awss3exporter

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/awss3exporter/internal/metadata"
)

func retryTestConfig(t *testing.T) (*Config, *archiveServer) {
	t.Helper()
	cfg, sink := archiveTestConfig(t)
	cfg.ArchiveRecovery = false
	cfg.QueueSettings = configoptional.None[exporterhelper.QueueBatchConfig]()
	require.True(t, cfg.BackOffConfig.Enabled, "retry_on_failure is enabled by default")
	cfg.BackOffConfig.InitialInterval = 10 * time.Millisecond
	cfg.BackOffConfig.MaxInterval = 10 * time.Millisecond
	cfg.BackOffConfig.MaxElapsedTime = 200 * time.Millisecond
	return cfg, sink
}

func retryTestLogs(body string) plog.Logs {
	logs := plog.NewLogs()
	logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr(body)
	return logs
}

// A failed upload of a buffered archive cannot be recovered by resending the
// last input: the buffer is already drained, so the resend would only be
// buffered again and the lost archive would be reported as delivered.
func TestRetryDoesNotHideLostLogArchive(t *testing.T) {
	cfg, sink := retryTestConfig(t)
	one, err := (&plog.JSONMarshaler{}).MarshalLogs(retryTestLogs("batch-1"))
	require.NoError(t, err)
	cfg.MaxFileSizeBytes = 2 * len(one)

	exp, err := NewFactory().CreateLogs(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))

	require.NoError(t, exp.ConsumeLogs(t.Context(), retryTestLogs("batch-1")))
	require.Empty(t, sink.writes)

	err = exp.ConsumeLogs(t.Context(), retryTestLogs("batch-2"))
	require.Error(t, err)
	require.True(t, consumererror.IsPermanent(err))
	require.Len(t, sink.writes, 1)

	// Nothing may be left in the buffer after the failure was reported.
	sink.fail.Store(false)
	require.NoError(t, exp.Shutdown(t.Context()))
	require.Len(t, sink.writes, 1)
}

func TestRetryDoesNotHideLostTraceArchive(t *testing.T) {
	cfg, sink := retryTestConfig(t)
	traces := ptrace.NewTraces()
	traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("span")
	// The marshaler counts the resourceSpans elements, without the envelope.
	buf, err := (&ptrace.JSONMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)
	cfg.MaxFileSizeBytes = len(buf)
	require.Greater(t, 2*(len(buf)-len(`{"resourceSpans":[]}`)), cfg.MaxFileSizeBytes)

	exp, err := NewFactory().CreateTraces(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))

	require.NoError(t, exp.ConsumeTraces(t.Context(), traces))
	require.Empty(t, sink.writes)
	err = exp.ConsumeTraces(t.Context(), traces)
	require.Error(t, err)
	require.True(t, consumererror.IsPermanent(err))
	require.Len(t, sink.writes, 1)

	sink.fail.Store(false)
	require.NoError(t, exp.Shutdown(t.Context()))
	require.Len(t, sink.writes, 1)
}

// One routed input can produce several objects. Resending it after one of them
// fails would upload the other folders twice.
func TestRetryDoesNotResendRoutedFolders(t *testing.T) {
	cfg, sink := retryTestConfig(t)
	cfg.MaxFileSizeBytes = 0
	cfg.RouteByAttribute.Attribute = routeAttr

	exp, err := NewFactory().CreateLogs(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))

	err = exp.ConsumeLogs(t.Context(), routedTestLogs(""))
	require.Error(t, err)
	require.True(t, consumererror.IsPermanent(err))
	require.Len(t, sink.writes, 1)
	require.NoError(t, exp.Shutdown(t.Context()))
}

// A stateless marshaler produces the same object again, so retry_on_failure
// works as documented.
func TestRetryResendsUnbufferedLogs(t *testing.T) {
	cfg, sink := retryTestConfig(t)
	cfg.MaxFileSizeBytes = 0
	cfg.BackOffConfig.MaxElapsedTime = 30 * time.Second

	exp, err := NewFactory().CreateLogs(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))

	done := make(chan error, 1)
	go func() { done <- exp.ConsumeLogs(t.Context(), retryTestLogs("only")) }()
	first := receiveArchive(t, sink)
	sink.fail.Store(false)
	require.NoError(t, <-done)
	var last archiveWrite
	for len(sink.writes) > 0 {
		last = <-sink.writes
	}
	require.Equal(t, first.body, last.body)
	require.NoError(t, exp.Shutdown(t.Context()))
}

// failingBufferEncoding keeps each input before it fails to encode it, like an
// encoder that retains its pending records for the next flush.
type failingBufferEncoding struct {
	component.StartFunc
	component.ShutdownFunc
	buffered int
}

func (e *failingBufferEncoding) MarshalLogs(plog.Logs) ([]byte, error) {
	e.buffered++
	return nil, errors.New("encode failed")
}

func (*failingBufferEncoding) FlushLogs() ([]byte, error) { return nil, nil }

func (e *failingBufferEncoding) MarshalTraces(ptrace.Traces) ([]byte, error) {
	e.buffered++
	return nil, errors.New("encode failed")
}

func (*failingBufferEncoding) FlushTraces() ([]byte, error) { return nil, nil }

// The encoder already holds the input when encoding fails. Sending it again
// would store the same records twice.
func TestRetryDoesNotBufferInputTwiceAfterEncodeFailure(t *testing.T) {
	id := component.MustNewID("foo")
	settings := exportertest.NewNopSettings(metadata.Type)

	t.Run("logs", func(t *testing.T) {
		cfg, _ := retryTestConfig(t)
		cfg.Encoding = &id
		encoding := &failingBufferEncoding{}
		exp, err := NewFactory().CreateLogs(t.Context(), settings, cfg)
		require.NoError(t, err)
		require.NoError(t, exp.Start(t.Context(), hostWithExtensions{encoding: encoding}))

		err = exp.ConsumeLogs(t.Context(), retryTestLogs("once"))
		require.ErrorContains(t, err, "encode failed")
		require.True(t, consumererror.IsPermanent(err))
		require.Equal(t, 1, encoding.buffered)
		require.NoError(t, exp.Shutdown(t.Context()))
	})

	t.Run("traces", func(t *testing.T) {
		cfg, _ := retryTestConfig(t)
		cfg.Encoding = &id
		encoding := &failingBufferEncoding{}
		exp, err := NewFactory().CreateTraces(t.Context(), settings, cfg)
		require.NoError(t, err)
		require.NoError(t, exp.Start(t.Context(), hostWithExtensions{encoding: encoding}))

		traces := ptrace.NewTraces()
		traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("span")
		err = exp.ConsumeTraces(t.Context(), traces)
		require.ErrorContains(t, err, "encode failed")
		require.True(t, consumererror.IsPermanent(err))
		require.Equal(t, 1, encoding.buffered)
		require.NoError(t, exp.Shutdown(t.Context()))
	})
}
