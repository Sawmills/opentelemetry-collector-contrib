// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package awss3receiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/awss3receiver"

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/klauspost/compress/zstd"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/awss3receiver/internal/metadata"
)

type encodingExtension struct {
	extension component.Component
	suffix    string
}

type encodingExtensions []encodingExtension

// undecodableObjectError marks S3 object content that no retry can decode.
// The SQS reader drops such objects instead of leaving their message in the queue.
type undecodableObjectError struct {
	reason string
	err    error
}

func (e *undecodableObjectError) Error() string {
	return e.err.Error()
}

func (e *undecodableObjectError) Unwrap() error {
	return e.err
}

type receiverProcessor interface {
	processReceivedData(ctx context.Context, receiver *awss3Receiver, key string, data []byte) error
}

type awss3Receiver struct {
	reader          s3Reader
	logger          *zap.Logger
	cancel          context.CancelFunc
	obsrecv         *receiverhelper.ObsReport
	encodingsConfig []Encoding
	telemetryType   string
	dataProcessor   receiverProcessor
	extensions      encodingExtensions
	notifier        statusNotifier
	telemetry       *metadata.TelemetryBuilder
}

func newAWSS3Receiver(ctx context.Context, cfg *Config, telemetryType string, settings receiver.Settings, processor receiverProcessor) (*awss3Receiver, error) {
	notifier := newNotifier(cfg, settings.Logger)
	telemetry, err := metadata.NewTelemetryBuilder(settings.TelemetrySettings)
	if err != nil {
		return nil, err
	}
	var reader s3Reader

	// Create the appropriate reader based on configuration
	switch {
	case cfg.StartTime != "" && cfg.EndTime != "":
		reader, err = newS3TimeBasedReader(ctx, notifier, settings.Logger, cfg)
		if err != nil {
			return nil, err
		}
	case cfg.SQS != nil:
		reader, err = newS3SQSReader(ctx, settings.Logger, cfg, telemetry)
		if err != nil {
			return nil, err
		}
	default:
		return nil, errors.New("invalid configuration: either time-based (StartTime/EndTime) or SQS-based configuration must be provided")
	}

	obsrecv, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             settings.ID,
		Transport:              "s3",
		ReceiverCreateSettings: settings,
	})
	if err != nil {
		return nil, err
	}

	return &awss3Receiver{
		reader:          reader,
		telemetryType:   telemetryType,
		logger:          settings.Logger,
		cancel:          nil,
		obsrecv:         obsrecv,
		dataProcessor:   processor,
		encodingsConfig: cfg.Encodings,
		notifier:        notifier,
		telemetry:       telemetry,
	}, nil
}

func (r *awss3Receiver) Start(ctx context.Context, host component.Host) error {
	var err error
	if r.notifier != nil {
		err = r.notifier.Start(ctx, host)
		if err != nil {
			return err
		}
	}
	r.extensions, err = newEncodingExtensions(r.encodingsConfig, host)
	if err != nil {
		return err
	}

	var cancelCtx context.Context
	cancelCtx, r.cancel = context.WithCancel(context.Background())
	go func() {
		_ = r.reader.readAll(cancelCtx, r.telemetryType, r.receiveBytes)
	}()
	return nil
}

func (r *awss3Receiver) Shutdown(ctx context.Context) error {
	if r.notifier != nil {
		if err := r.notifier.Shutdown(ctx); err != nil {
			return err
		}
	}
	if r.cancel != nil {
		r.cancel()
	}
	r.telemetry.Shutdown()
	return nil
}

func (r *awss3Receiver) receiveBytes(ctx context.Context, key string, data []byte) (err error) {
	if data == nil {
		return nil
	}
	if strings.HasSuffix(key, ".gz") {
		var reader *gzip.Reader
		reader, err = gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return &undecodableObjectError{reason: "decompress_failed", err: err}
		}
		defer func() {
			if closeErr := reader.Close(); closeErr != nil && err == nil {
				err = closeErr
			}
		}()
		key = strings.TrimSuffix(key, ".gz")
		data, err = io.ReadAll(reader)
		if err != nil {
			return &undecodableObjectError{reason: "decompress_failed", err: err}
		}
	} else if strings.HasSuffix(key, ".zst") {
		var reader *zstd.Decoder
		reader, err = zstd.NewReader(bytes.NewReader(data))
		if err != nil {
			return &undecodableObjectError{reason: "decompress_failed", err: err}
		}
		decompressedReader := reader.IOReadCloser()
		defer func() {
			if closeErr := decompressedReader.Close(); closeErr != nil && err == nil {
				err = closeErr
			}
		}()
		// Strip the compression suffix so the downstream format
		// detection sees the underlying marshaler's suffix (.json /
		// .binpb). Matches the .gz branch; without it, a file written
		// by awss3exporter with compression: zstd (e.g. foo.binpb.zst)
		// loops back through processReceivedData with key still ending
		// in .zst, falls through every format check, and is dropped
		// with "Unsupported file format" (#47802).
		key = strings.TrimSuffix(key, ".zst")
		data, err = io.ReadAll(decompressedReader)
		if err != nil {
			return &undecodableObjectError{reason: "decompress_failed", err: err}
		}
	}
	return r.dataProcessor.processReceivedData(ctx, r, key, data)
}

type traceReceiver struct {
	consumer consumer.Traces
}

func newAWSS3TraceReceiver(ctx context.Context, cfg *Config, traces consumer.Traces, settings receiver.Settings) (*awss3Receiver, error) {
	return newAWSS3Receiver(ctx, cfg, "traces", settings, &traceReceiver{consumer: traces})
}

func (r *traceReceiver) processReceivedData(ctx context.Context, rcvr *awss3Receiver, key string, data []byte) error {
	var unmarshaler ptrace.Unmarshaler
	var format string

	if extension, f := rcvr.extensions.findExtension(key); extension != nil {
		unmarshaler, _ = extension.(ptrace.Unmarshaler)
		format = f
	}

	if unmarshaler == nil {
		if strings.HasSuffix(key, ".json") {
			unmarshaler = &ptrace.JSONUnmarshaler{}
			format = "otlp_json"
		}
		if strings.HasSuffix(key, ".binpb") {
			unmarshaler = &ptrace.ProtoUnmarshaler{}
			format = "otlp_proto"
		}
	}
	if unmarshaler == nil {
		return &undecodableObjectError{reason: "unsupported_format", err: fmt.Errorf("no decoder matches key %q", key)}
	}
	rcvr.logger.Debug("Processing trace file", zap.String("key", key), zap.String("format", format))
	traces, err := unmarshaler.UnmarshalTraces(data)
	if err != nil {
		return &undecodableObjectError{reason: "decode_failed", err: err}
	}
	obsCtx := rcvr.obsrecv.StartTracesOp(ctx)
	err = r.consumer.ConsumeTraces(ctx, traces)
	rcvr.obsrecv.EndTracesOp(obsCtx, format, traces.SpanCount(), err)
	return err
}

type metricsReceiver struct {
	consumer consumer.Metrics
}

func newAWSS3MetricsReceiver(ctx context.Context, cfg *Config, metrics consumer.Metrics, settings receiver.Settings) (*awss3Receiver, error) {
	return newAWSS3Receiver(ctx, cfg, "metrics", settings, &metricsReceiver{consumer: metrics})
}

func (r *metricsReceiver) processReceivedData(ctx context.Context, rcvr *awss3Receiver, key string, data []byte) error {
	var unmarshaler pmetric.Unmarshaler
	var format string

	if extension, f := rcvr.extensions.findExtension(key); extension != nil {
		unmarshaler, _ = extension.(pmetric.Unmarshaler)
		format = f
	}

	if unmarshaler == nil {
		if strings.HasSuffix(key, ".json") {
			unmarshaler = &pmetric.JSONUnmarshaler{}
			format = "otlp_json"
		}
		if strings.HasSuffix(key, ".binpb") {
			unmarshaler = &pmetric.ProtoUnmarshaler{}
			format = "otlp_proto"
		}
	}
	if unmarshaler == nil {
		return &undecodableObjectError{reason: "unsupported_format", err: fmt.Errorf("no decoder matches key %q", key)}
	}
	rcvr.logger.Debug("Processing metric file", zap.String("key", key), zap.String("format", format))
	metrics, err := unmarshaler.UnmarshalMetrics(data)
	if err != nil {
		return &undecodableObjectError{reason: "decode_failed", err: err}
	}
	// Count before ConsumeMetrics: the consumer may mutate the batch, and pdata
	// must not be read after it returns.
	numPoints := metrics.DataPointCount()
	obsCtx := rcvr.obsrecv.StartMetricsOp(ctx)
	err = r.consumer.ConsumeMetrics(ctx, metrics)
	rcvr.obsrecv.EndMetricsOp(obsCtx, format, numPoints, err)
	return err
}

type logsReceiver struct {
	consumer consumer.Logs
}

func newAWSS3LogsReceiver(ctx context.Context, cfg *Config, logs consumer.Logs, settings receiver.Settings) (*awss3Receiver, error) {
	return newAWSS3Receiver(ctx, cfg, "logs", settings, &logsReceiver{consumer: logs})
}

func (r *logsReceiver) processReceivedData(ctx context.Context, rcvr *awss3Receiver, key string, data []byte) error {
	var unmarshaler plog.Unmarshaler
	var format string

	if extension, f := rcvr.extensions.findExtension(key); extension != nil {
		unmarshaler, _ = extension.(plog.Unmarshaler)
		format = f
	}

	if unmarshaler == nil {
		if strings.HasSuffix(key, ".json") {
			unmarshaler = &plog.JSONUnmarshaler{}
			format = "otlp_json"
		}
		if strings.HasSuffix(key, ".binpb") {
			unmarshaler = &plog.ProtoUnmarshaler{}
			format = "otlp_proto"
		}
	}
	if unmarshaler == nil {
		return &undecodableObjectError{reason: "unsupported_format", err: fmt.Errorf("no decoder matches key %q", key)}
	}
	rcvr.logger.Debug("Processing log file", zap.String("key", key), zap.String("format", format))
	logs, err := unmarshaler.UnmarshalLogs(data)
	if err != nil {
		return &undecodableObjectError{reason: "decode_failed", err: err}
	}
	obsCtx := rcvr.obsrecv.StartLogsOp(ctx)
	err = r.consumer.ConsumeLogs(ctx, logs)
	rcvr.obsrecv.EndLogsOp(obsCtx, format, logs.LogRecordCount(), err)
	return err
}

func newEncodingExtensions(encodingsConfig []Encoding, host component.Host) (encodingExtensions, error) {
	encodings := make(encodingExtensions, 0)
	extensions := host.GetExtensions()
	for _, configItem := range encodingsConfig {
		e, ok := extensions[configItem.Extension]
		if !ok {
			return nil, fmt.Errorf("extension %q not found", configItem.Extension)
		}
		encodings = append(encodings, encodingExtension{extension: e, suffix: configItem.Suffix})
	}
	return encodings, nil
}

func (encodings encodingExtensions) findExtension(key string) (component.Component, string) {
	for _, e := range encodings {
		if strings.HasSuffix(key, e.suffix) {
			return e.extension, e.suffix
		}
	}
	return nil, ""
}
