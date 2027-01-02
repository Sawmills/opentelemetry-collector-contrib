// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package awss3exporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/awss3exporter"

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/awss3exporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/awss3exporter/internal/upload"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/awss3marshaler"
)

type flushMetadata struct {
	reason           string
	flushCompletedAt time.Time
}

type marshalerWithFlushMetadata interface {
	MarshalLogsWithFlushMetadata(plog.Logs) ([]byte, flushMetadata, error)
}

type exporterTelemetry struct {
	exporterID               string
	retainedArchiveTimestamp metric.Int64Gauge
	retainedArchives         metric.Int64Gauge
	retainedArchiveBytes     metric.Int64Gauge
	flushStart               metric.Int64Counter
	flushComplete            metric.Int64Counter
	uploadAttempt            metric.Int64Counter
	uploadStart              metric.Int64Counter
	uploadComplete           metric.Int64Counter
	uploadFailed             metric.Int64Counter
	uploadBytes              metric.Int64Counter
	flushDuration            metric.Int64Histogram
	uploadDuration           metric.Int64Histogram
	uploadObjectSize         metric.Int64Histogram
	flushToUploadDuration    metric.Int64Histogram
	lastSuccessfulUpload     metric.Int64Gauge
	routeFolders             metric.Int64Gauge
	routeOverflowRecords     metric.Int64Counter
}

const (
	flushStartMetricName            = "otelcol_exporter_awss3_flush_start_total"
	flushCompleteMetricName         = "otelcol_exporter_awss3_flush_complete_total"
	uploadAttemptMetricName         = "otelcol_exporter_awss3_upload_attempt_total"
	uploadStartMetricName           = "otelcol_exporter_awss3_upload_start_total"
	uploadCompleteMetricName        = "otelcol_exporter_awss3_upload_complete_total"
	uploadFailedMetricName          = "otelcol_exporter_awss3_upload_failed_total"
	uploadBytesMetricName           = "otelcol_exporter_awss3_upload_bytes"
	flushDurationMetricName         = "otelcol_exporter_awss3_flush_duration"
	uploadDurationMetricName        = "otelcol_exporter_awss3_upload_duration"
	uploadObjectSizeMetricName      = "otelcol_exporter_awss3_upload_object_size"
	flushToUploadDurationMetricName = "otelcol_exporter_awss3_flush_to_upload_duration"
	lastSuccessfulUploadMetricName  = "otelcol_exporter_awss3_last_successful_upload_timestamp"
	routeFoldersMetricName          = "otelcol_exporter_awss3_route_folders"
	routeOverflowRecordsMetricName  = "otelcol_exporter_awss3_route_overflow_records_total"
)

type s3Exporter struct {
	config      *Config
	signalType  string
	uploader    upload.Manager
	logger      *zap.Logger
	marshaler   marshaler
	telemetry   *exporterTelemetry
	done        chan struct{}
	shutOnce    sync.Once
	timerWG     sync.WaitGroup
	timerCancel context.CancelFunc
	timerErr    error      // Written by the timer worker; read after timerWG.Wait.
	routes      *logRoutes // Set when route_by_attribute is configured for logs.
	recovery    *archiveRecovery
}

func newS3Exporter(
	config *Config,
	signalType string,
	params exporter.Settings,
) *s3Exporter {
	telemetry := newExporterTelemetry(params.TelemetrySettings, params.Logger)
	telemetry.exporterID = params.ID.String()

	s3Exporter := &s3Exporter{
		config:     config,
		signalType: signalType,
		logger:     params.Logger,
		telemetry:  telemetry,
		done:       make(chan struct{}),
	}
	if config.ArchiveRecovery {
		s3Exporter.recovery = newArchiveRecovery()
	}
	return s3Exporter
}

func (e *s3Exporter) getUploadOpts(res pcommon.Resource) *upload.UploadOptions {
	s3Prefix := ""
	s3Bucket := ""
	if s3PrefixKey := e.config.ResourceAttrsToS3.S3Prefix; s3PrefixKey != "" {
		if value, ok := res.Attributes().Get(s3PrefixKey); ok {
			s3Prefix = value.AsString()
		}
	}
	if s3BucketKey := e.config.ResourceAttrsToS3.S3Bucket; s3BucketKey != "" {
		if value, ok := res.Attributes().Get(s3BucketKey); ok {
			s3Bucket = value.AsString()
		}
	}
	uploadOpts := &upload.UploadOptions{
		OverrideBucket: s3Bucket,
		OverridePrefix: s3Prefix,
	}
	return uploadOpts
}

func (e *s3Exporter) start(ctx context.Context, host component.Host) error {
	var m marshaler
	var err error
	switch {
	case e.config.Encoding != nil:
		if m, err = newMarshalerFromEncoding(e.config.Encoding, e.config.EncodingFileExtension, host); err != nil {
			return err
		}
	case e.config.MaxFileSizeBytes > 0:
		if m, err = awss3marshaler.NewMarshalerWithConfig(e.config.MarshalerName, e.config.MaxFileSizeBytes, e.logger); err != nil {
			return fmt.Errorf("create marshaler %q: %w", e.config.MarshalerName, err)
		}
	default:
		if m, err = awss3marshaler.NewMarshaler(e.config.MarshalerName); err != nil {
			return fmt.Errorf("unknown marshaler %q", e.config.MarshalerName)
		}
	}

	e.marshaler = m

	if e.signalType == "logs" && e.config.RouteByAttribute.Attribute != "" {
		newSink, routeErr := e.newRouteSinkFactory(host)
		if routeErr != nil {
			return routeErr
		}
		e.routes = newLogRoutes(e.config.RouteByAttribute, newSink)
	}

	up, err := newUploadManager(ctx, e.config, e.logger, e.signalType, m.Format(), m.Compressed())
	if err != nil {
		return err
	}
	e.uploader = up

	// Launch timer-based flushing when the marshaler supports flushing and a
	// partition cadence is configured.
	if e.config.S3Uploader.S3Partition != "" {
		_, hasFlush := m.(logFlusher)
		_, hasFlushWithReason := m.(logFlusherWithReason)
		if hasFlush || hasFlushWithReason {
			var loc *time.Location
			if tz := e.config.S3Uploader.S3PartitionTimezone; tz != "" {
				loc, err = time.LoadLocation(tz)
				if err != nil {
					return fmt.Errorf("invalid S3 partition timezone: %w", err)
				}
			} else {
				// Default to local time to match PartitionKeyBuilder which defaults
				// PartitionTimeLocation to time.Local when unset.
				loc = time.Local
			}
			timerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			e.timerCancel = cancel
			e.timerWG.Add(1)
			go e.runEvery(timerCtx, e.config.S3Uploader.S3Partition, loc, func() {
				e.flushOnTimer(timerCtx)
			})
		}
	}
	return nil
}

func (e *s3Exporter) flushOnTimer(ctx context.Context) {
	if err := e.flushMarshaler(ctx, "timer"); err != nil {
		// Preserve the last failed timer flush for shutdown reporting. A later
		// successful flush cannot recover an archive lost with recovery disabled.
		e.timerErr = err
		e.logger.Error("Failed to flush S3 exporter", zap.Error(err))
	}
}

func (e *s3Exporter) runEvery(ctx context.Context, s3Partition string, loc *time.Location, task func()) {
	defer e.timerWG.Done()
	var getNextTick func(time.Time) time.Time
	switch s3Partition {
	case "minute":
		getNextTick = func(t time.Time) time.Time { return t.In(loc).Truncate(time.Minute).Add(time.Minute) }
	default:
		getNextTick = func(t time.Time) time.Time { return t.In(loc).Truncate(time.Hour).Add(time.Hour) }
	}

	next := getNextTick(time.Now())
	for {
		sleepCtx, cancel := context.WithTimeout(ctx, time.Until(next))
		select {
		case <-sleepCtx.Done():
			if sleepCtx.Err() == context.DeadlineExceeded {
				cancel()
				task()
			} else {
				cancel()
				return
			}
		case <-e.done:
			cancel()
			return
		}
		// Advance from the previous deadline rather than time.Now() so that a
		// slow flush doesn't cause boundary drift.  If we fell behind, skip
		// forward to the next future boundary.
		next = getNextTick(next)
		if next.Before(time.Now()) {
			next = getNextTick(time.Now())
		}
	}
}

func (e *s3Exporter) flushMarshaler(ctx context.Context, reason string) error {
	return e.withArchiveAdmission(ctx, func() error { return e.flushMarshalerAdmitted(ctx, reason) })
}

func (e *s3Exporter) flushMarshalerAdmitted(ctx context.Context, reason string) error {
	if e.routes != nil {
		return e.flushRoutes(ctx, reason)
	}
	if e.marshaler == nil {
		return nil
	}

	switch flusher := e.marshaler.(type) {
	case logFlusherWithReason:
		buf, err := flusher.FlushLogsWithReason(reason)
		if err != nil {
			return err
		}
		// nil uploadOpts is intentional: timer-based flushes use the default
		// prefix because batching marshalers accumulate data without per-resource
		// context.  Resource-based routing only applies to per-record uploads.
		if len(buf) > 0 {
			if err := e.uploadBuffer(ctx, buf, nil, flushMetadata{reason: reason}); err != nil {
				return err
			}
		}
	case logFlusher:
		buf, err := flusher.FlushLogs()
		if err != nil {
			return err
		}
		if len(buf) > 0 {
			if err := e.uploadBuffer(ctx, buf, nil, flushMetadata{reason: reason}); err != nil {
				return err
			}
		}
	}

	if flusher, ok := e.marshaler.(traceFlusher); ok {
		buf, err := flusher.FlushTraces()
		if err != nil {
			return err
		}
		// nil uploadOpts — same rationale as log flush above.
		if len(buf) > 0 {
			if err := e.uploadBuffer(ctx, buf, nil, flushMetadata{reason: reason}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *s3Exporter) shutdown(ctx context.Context) error {
	return e.shutdownArchives(ctx)
}

func (*s3Exporter) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

func (e *s3Exporter) ConsumeMetrics(ctx context.Context, md pmetric.Metrics) error {
	return e.withArchiveAdmission(ctx, func() error { return e.consumeMetricsAdmitted(ctx, md) })
}

func (e *s3Exporter) consumeMetricsAdmitted(ctx context.Context, md pmetric.Metrics) error {
	buf, err := e.marshaler.MarshalMetrics(md)
	if err != nil {
		return err
	}

	uploadOpts := e.getUploadOpts(md.ResourceMetrics().At(0).Resource())
	return e.uploadBuffer(ctx, buf, uploadOpts, flushMetadata{})
}

func (e *s3Exporter) ConsumeLogs(ctx context.Context, logs plog.Logs) error {
	return e.withArchiveAdmission(ctx, func() error { return e.consumeLogsAdmitted(ctx, logs) })
}

func (e *s3Exporter) consumeLogsAdmitted(ctx context.Context, logs plog.Logs) error {
	if e.routes != nil {
		// One input can produce several objects. Sending it again after a partial
		// failure would upload or buffer the other folders twice.
		return notReplayable(e.consumeRoutedLogs(ctx, logs))
	}
	flushStartedAt := time.Now()
	e.telemetry.recordFlushStart(ctx, e.signalType)

	flushMeta := flushMetadata{}
	var (
		buf []byte
		err error
	)
	if metadataMarshaler, ok := e.marshaler.(marshalerWithFlushMetadata); ok {
		buf, flushMeta, err = metadataMarshaler.MarshalLogsWithFlushMetadata(logs)
	} else {
		buf, err = e.marshaler.MarshalLogs(logs)
	}
	e.telemetry.recordFlushComplete(ctx, e.signalType, flushMeta.reason, time.Since(flushStartedAt), err)
	if err == nil {
		uploadOpts := e.getUploadOpts(logs.ResourceLogs().At(0).Resource())
		err = e.uploadBuffer(ctx, buf, uploadOpts, flushMeta)
	}
	if buffersLogs(e.marshaler) {
		return notReplayable(err)
	}
	return err
}

func (e *s3Exporter) ConsumeTraces(ctx context.Context, traces ptrace.Traces) error {
	return e.withArchiveAdmission(ctx, func() error { return e.consumeTracesAdmitted(ctx, traces) })
}

func (e *s3Exporter) consumeTracesAdmitted(ctx context.Context, traces ptrace.Traces) error {
	buf, err := e.marshaler.MarshalTraces(traces)
	if err == nil {
		uploadOpts := e.getUploadOpts(traces.ResourceSpans().At(0).Resource())
		err = e.uploadBuffer(ctx, buf, uploadOpts, flushMetadata{})
	}
	if buffersTraces(e.marshaler) {
		return notReplayable(err)
	}
	return err
}

// notReplayable marks a failure after the input was handed to the encoder as
// permanent, so that retry_on_failure does not send the same input again. After
// a failed upload the encoder has already drained its buffer: a second attempt
// would only buffer the last input again and report the lost archive as
// delivered. After a failed encode the encoder can still hold the input, and a
// second attempt would store it twice. Use archive_recovery to retry the encoded
// archive itself.
func notReplayable(err error) error {
	if err == nil {
		return nil
	}
	return consumererror.NewPermanent(err)
}

func (e *s3Exporter) uploadBuffer(
	ctx context.Context,
	buf []byte,
	uploadOpts *upload.UploadOptions,
	flushMeta flushMetadata,
) error {
	if len(buf) == 0 {
		return nil
	}

	if e.recovery != nil {
		e.recovery.pending = e.uploader.(upload.PreparingManager).Prepare(ctx, buf, uploadOpts)
		e.recovery.meta = flushMeta
		e.recovery.archiveBytes = int64(len(buf))
		e.telemetry.recordRetainedArchive(ctx, e.signalType, 1, e.recovery.archiveBytes)
		if err := e.attemptArchive(ctx); err != nil {
			return errArchiveRetained
		}
		return nil
	}

	uploadStartedAt := time.Now()
	e.telemetry.recordUploadStart(ctx, e.signalType)
	uploadedBytes, err := e.uploader.Upload(ctx, buf, uploadOpts)
	e.telemetry.recordUploadComplete(
		ctx,
		e.signalType,
		uploadStartedAt,
		time.Since(uploadStartedAt),
		uploadedBytes,
		flushMeta,
		err,
	)
	return err
}

func newExporterTelemetry(settings component.TelemetrySettings, logger *zap.Logger) *exporterTelemetry {
	meterProvider := settings.MeterProvider
	if meterProvider == nil {
		meterProvider = noop.NewMeterProvider()
	}

	meter := meterProvider.Meter(metadata.ScopeName)
	tel := &exporterTelemetry{}
	tel.retainedArchiveTimestamp = mustGauge(meter, "otelcol_exporter_awss3_retained_archive_timestamp", logger, metric.WithUnit("s"))
	tel.retainedArchives = mustGauge(meter, "otelcol_exporter_awss3_retained_archives", logger, metric.WithUnit("{archive}"))
	tel.retainedArchiveBytes = mustGauge(meter, "otelcol_exporter_awss3_retained_archive_bytes", logger, metric.WithUnit("By"))
	tel.flushStart = mustCounter(meter, flushStartMetricName, logger)
	tel.flushComplete = mustCounter(meter, flushCompleteMetricName, logger)
	tel.uploadAttempt = mustCounter(meter, uploadAttemptMetricName, logger, metric.WithUnit("1"))
	tel.uploadStart = mustCounter(meter, uploadStartMetricName, logger)
	tel.uploadComplete = mustCounter(meter, uploadCompleteMetricName, logger)
	tel.uploadFailed = mustCounter(meter, uploadFailedMetricName, logger, metric.WithUnit("1"))
	tel.uploadBytes = mustCounter(meter, uploadBytesMetricName, logger, metric.WithUnit("By"))
	tel.flushDuration = mustHistogram(meter, flushDurationMetricName, logger, metric.WithUnit("ms"))
	tel.uploadDuration = mustHistogram(meter, uploadDurationMetricName, logger, metric.WithUnit("ms"))
	tel.uploadObjectSize = mustHistogram(meter, uploadObjectSizeMetricName, logger, metric.WithUnit("By"))
	tel.flushToUploadDuration = mustHistogram(meter, flushToUploadDurationMetricName, logger, metric.WithUnit("ms"))
	tel.lastSuccessfulUpload = mustGauge(
		meter,
		lastSuccessfulUploadMetricName,
		logger,
		metric.WithUnit("s"),
	)
	tel.routeFolders = mustGauge(meter, routeFoldersMetricName, logger, metric.WithUnit("{folder}"))
	tel.routeOverflowRecords = mustCounter(meter, routeOverflowRecordsMetricName, logger, metric.WithUnit("{record}"))
	return tel
}

func mustCounter(
	meter metric.Meter,
	name string,
	logger *zap.Logger,
	opts ...metric.Int64CounterOption,
) metric.Int64Counter {
	counter, err := meter.Int64Counter(name, opts...)
	if err != nil && logger != nil {
		logger.Warn("failed to create awss3 exporter counter", zap.String("name", name), zap.Error(err))
	}
	return counter
}

func mustHistogram(
	meter metric.Meter,
	name string,
	logger *zap.Logger,
	opts ...metric.Int64HistogramOption,
) metric.Int64Histogram {
	histogram, err := meter.Int64Histogram(name, opts...)
	if err != nil && logger != nil {
		logger.Warn("failed to create awss3 exporter histogram", zap.String("name", name), zap.Error(err))
	}
	return histogram
}

func mustGauge(
	meter metric.Meter,
	name string,
	logger *zap.Logger,
	opts ...metric.Int64GaugeOption,
) metric.Int64Gauge {
	gauge, err := meter.Int64Gauge(name, opts...)
	if err != nil && logger != nil {
		logger.Warn("failed to create awss3 exporter gauge", zap.String("name", name), zap.Error(err))
	}
	return gauge
}

func (t *exporterTelemetry) recordFlushStart(ctx context.Context, signalType string) {
	if t == nil || t.flushStart == nil {
		return
	}
	t.flushStart.Add(ctx, 1, metric.WithAttributes(attribute.String("signal", signalType)))
}

func (t *exporterTelemetry) recordFlushComplete(
	ctx context.Context,
	signalType string,
	reason string,
	duration time.Duration,
	err error,
) {
	if t == nil {
		return
	}

	attrs := flushOutcomeAttrs(signalType, reason, err)
	if t.flushComplete != nil {
		t.flushComplete.Add(ctx, 1, metric.WithAttributes(attrs...))
	}
	if t.flushDuration != nil {
		t.flushDuration.Record(ctx, durationMillis(duration), metric.WithAttributes(attrs...))
	}
}

func (t *exporterTelemetry) recordUploadStart(ctx context.Context, signalType string) {
	if t == nil {
		return
	}
	attrs := metric.WithAttributes(attribute.String("signal", signalType))
	if t.uploadAttempt != nil {
		t.uploadAttempt.Add(ctx, 1, attrs)
	}
	if t.uploadStart != nil {
		t.uploadStart.Add(ctx, 1, attrs)
	}
}

func (t *exporterTelemetry) recordUploadComplete(
	ctx context.Context,
	signalType string,
	uploadStartedAt time.Time,
	duration time.Duration,
	uploadedBytes int64,
	flushMeta flushMetadata,
	err error,
) {
	if t == nil {
		return
	}

	attrs := flushOutcomeAttrs(signalType, flushMeta.reason, err)
	if t.uploadComplete != nil {
		t.uploadComplete.Add(ctx, 1, metric.WithAttributes(attrs...))
	}
	if err != nil && t.uploadFailed != nil {
		t.uploadFailed.Add(ctx, 1, metric.WithAttributes(attrs...))
	}
	if t.uploadDuration != nil {
		t.uploadDuration.Record(ctx, durationMillis(duration), metric.WithAttributes(attrs...))
	}
	if err == nil {
		if t.uploadBytes != nil {
			t.uploadBytes.Add(ctx, uploadedBytes, metric.WithAttributes(attrs...))
		}
		if t.uploadObjectSize != nil {
			t.uploadObjectSize.Record(
				ctx,
				uploadedBytes,
				metric.WithAttributes(attrs...),
			)
		}
		if t.lastSuccessfulUpload != nil {
			t.lastSuccessfulUpload.Record(
				ctx,
				uploadStartedAt.Add(duration).Unix(),
				metric.WithAttributes(attrs...),
			)
		}
	}
	if t.flushToUploadDuration != nil && !flushMeta.flushCompletedAt.IsZero() {
		t.flushToUploadDuration.Record(
			ctx,
			durationMillis(uploadStartedAt.Sub(flushMeta.flushCompletedAt)),
			metric.WithAttributes(attrs...),
		)
	}
}

func flushOutcomeAttrs(signalType, reason string, err error) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("signal", signalType),
		attribute.String("outcome", telemetryOutcome(err)),
	}
	if reason != "" {
		attrs = append(attrs, attribute.String("reason", reason))
	}
	return attrs
}

func telemetryOutcome(err error) string {
	if err != nil {
		return "failure"
	}
	return "success"
}

func durationMillis(duration time.Duration) int64 {
	if duration < 0 {
		return 0
	}
	return duration.Milliseconds()
}

func (t *exporterTelemetry) recordRetainedArchive(ctx context.Context, signal string, count, size int64) {
	if t == nil {
		return
	}
	attrs := metric.WithAttributes(attribute.String("signal", signal), attribute.String("exporter", t.exporterID))
	if t.retainedArchiveTimestamp != nil {
		var since int64
		if count > 0 {
			since = time.Now().Unix()
		}
		t.retainedArchiveTimestamp.Record(ctx, since, attrs)
	}
	if t.retainedArchives != nil {
		t.retainedArchives.Record(ctx, count, attrs)
	}
	if t.retainedArchiveBytes != nil {
		t.retainedArchiveBytes.Record(ctx, size, attrs)
	}
}

func (t *exporterTelemetry) recordRouteFolders(ctx context.Context, signal string, folders int64) {
	if t == nil || t.routeFolders == nil {
		return
	}
	t.routeFolders.Record(ctx, folders, metric.WithAttributes(attribute.String("signal", signal), attribute.String("exporter", t.exporterID)))
}

func (t *exporterTelemetry) recordRouteOverflow(ctx context.Context, signal string, records int64) {
	if t == nil || t.routeOverflowRecords == nil {
		return
	}
	t.routeOverflowRecords.Add(ctx, records, metric.WithAttributes(attribute.String("signal", signal), attribute.String("exporter", t.exporterID)))
}
