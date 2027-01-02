// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:generate make mdatagen

package loadbalancingexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter"

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
	"go.opentelemetry.io/collector/exporter/otlpexporter"
	"go.opentelemetry.io/collector/exporter/xexporter"
	"go.opentelemetry.io/collector/featuregate"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/multierr"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter/internal/metadata"
)

const (
	zapEndpointKey              = "endpoint"
	persistRequestContextGateID = "exporter.PersistRequestContext"
)

// NewFactory creates a factory for the exporter.
func NewFactory() exporter.Factory {
	return xexporter.NewFactory(
		metadata.Type,
		createDefaultConfig,
		xexporter.WithTraces(createTracesExporter, metadata.TracesStability),
		xexporter.WithLogs(createLogsExporter, metadata.LogsStability),
		xexporter.WithMetrics(createMetricsExporter, metadata.MetricsStability),
		xexporter.WithDeprecatedTypeAlias(metadata.DeprecatedType),
	)
}

func createDefaultConfig() component.Config {
	otlpFactory := otlpexporter.NewFactory()
	otlpDefaultCfg := otlpFactory.CreateDefaultConfig().(*otlpexporter.Config)
	otlpDefaultCfg.ClientConfig.Endpoint = "placeholder:4317"

	return &Config{
		// By default we disable resilience options on loadbalancing exporter level
		// to maintain compatibility with workflow in previous versions
		Protocol: Protocol{
			OTLP: *otlpDefaultCfg,
		},
		SendingQueueConfig: SendingQueueConfig{QueueSettings: QueueSettings{
			QueueConfig:        configoptional.None[exporterhelper.QueueBatchConfig](),
			PayloadCompression: QueuePayloadCompressionNone,
		}},
		CentralQueue: CentralQueueConfig{
			Enabled:                      false,
			MaxRetryAge:                  defaultCentralQueueMaxRetryAge,
			PayloadCompression:           QueuePayloadCompressionZstd,
			MaxUncompressedBatchBytes:    defaultCentralQueueMaxUncompressedBatchBytes,
			MaxInflightUncompressedBytes: defaultCentralQueueMaxInflightBytes,
			TargetCompressedBytes:        defaultCentralQueueTargetCompressedBytes,
			MaxBatchDelay:                defaultCentralQueueMaxBatchDelay,
			LaneCount:                    0,
			MinLanes:                     defaultCentralQueueMinLanes,
			MaxLanes:                     defaultCentralQueueMaxLanes,
			BackendLaneMultiplier:        defaultCentralQueueBackendLaneMultiplier,
			TargetLaneFillDuration:       0,
			LaneHysteresisFactor:         defaultCentralQueueLaneHysteresisFactor,
			NumConsumers:                 defaultCentralQueueNumConsumers,
			ActiveLoadBalancerReplicas:   defaultCentralQueueActiveLBReplicas,
		},
		LogBatcher: LogBatcherConfig{
			Enabled:            false,
			MaxRecords:         defaultLogBatchMaxRecords,
			MaxBytes:           defaultLogBatchMaxBytes,
			FlushInterval:      defaultLogBatchFlushTimeout,
			PayloadCompression: QueuePayloadCompressionNone,
		},
		MetricBatcher: MetricBatcherConfig{
			Enabled:                  false,
			MaxDataPoints:            defaultMetricBatchMaxDataPoints,
			MaxBytes:                 defaultMetricBatchMaxBytes,
			FlushInterval:            defaultMetricBatchFlushTimeout,
			MaxRetryBufferMultiplier: defaultMetricBatchRetryBufferMultiplier,
			PayloadCompression:       QueuePayloadCompressionNone,
		},
		EndpointHealth: EndpointHealthConfig{
			Enabled:               false,
			QuarantineDuration:    defaultEndpointHealthQuarantineDuration,
			RerouteOnFailure:      true,
			MaxRerouteAttempts:    1,
			MinEligibleBackends:   defaultEndpointHealthMinEligibleBackends,
			MaxQuarantinedPercent: defaultEndpointHealthMaxQuarantinedPercent,
			ActiveProbe: EndpointHealthActiveProbeConfig{
				Enabled:        false,
				Type:           EndpointHealthActiveProbeTypeTCPConnect,
				Interval:       defaultEndpointHealthActiveProbeInterval,
				Timeout:        defaultEndpointHealthActiveProbeTimeout,
				Jitter:         defaultEndpointHealthActiveProbeJitter,
				MaxConcurrency: defaultEndpointHealthActiveProbeMaxConcurrency,
				Fall:           defaultEndpointHealthActiveProbeFall,
				Rise:           defaultEndpointHealthActiveProbeRise,
			},
		},
		BackendSubset: BackendSubsetConfig{
			Enabled: false,
		},
	}
}

func buildExporterConfig(cfg *Config, endpoint string) otlpexporter.Config {
	oCfg := cfg.Protocol.OTLP
	oCfg.ClientConfig.Endpoint = endpoint
	if cfg.CentralQueue.Enabled {
		oCfg.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()
		oCfg.RetryConfig.Enabled = false
	}

	return oCfg
}

func buildExporterSettings(typ component.Type, params exporter.Settings, endpoint string) exporter.Settings {
	if name := params.ID.Name(); name != "" {
		params.ID = component.NewIDWithName(typ, name)
	} else {
		params.ID = component.NewID(typ)
	}
	telemetry := params.TelemetrySettings
	telemetry.MeterProvider = metricnoop.NewMeterProvider()
	telemetry.TracerProvider = tracenoop.NewTracerProvider()
	params.Logger = params.Logger.With(zap.String(zapEndpointKey, endpoint))
	telemetry.Logger = params.Logger
	params.TelemetrySettings = telemetry
	return params
}

func buildExporterResilienceOptions(
	options []exporterhelper.Option,
	cfg *Config,
	payloadCodec *queuePayloadCodec,
	qbs xexporterhelper.QueueBatchSettings,
) []exporterhelper.Option {
	if cfg.TimeoutSettings.Timeout > 0 {
		options = append(options, exporterhelper.WithTimeout(cfg.TimeoutSettings))
	}
	if queueCfg, ok := queueConfigForExport(cfg); ok {
		if payloadCodec != nil && qbs.Encoding != nil {
			qbs.Encoding = payloadCodecEncoding{
				encoding: qbs.Encoding,
				codec:    payloadCodec,
			}
		}
		options = append(options, xexporterhelper.WithQueueBatch(queueCfg, qbs))
		if cfg.QueueSettings.CompressInMemory {
			options = append(options, exporterhelper.WithQueueBatchInMemoryEncoding(true))
		}
	}
	if cfg.BackOffConfig.Enabled {
		options = append(options, exporterhelper.WithRetry(cfg.BackOffConfig))
	}

	return options
}

func createTracesExporter(ctx context.Context, params exporter.Settings, cfg component.Config) (exporter.Traces, error) {
	c := cfg.(*Config)
	if err := validateInMemoryCompressionContext(c); err != nil {
		return nil, err
	}
	if c.CentralQueue.StorageID != nil {
		return nil, errors.New("durable central queue storage supports logs and metrics only")
	}
	exp, err := newTracesExporter(params, cfg)
	if err != nil {
		return nil, fmt.Errorf("cannot configure loadbalancing traces exporter: %w", err)
	}
	payloadCodec := newQueuePayloadCodecIfEnabled(c)

	options := []exporterhelper.Option{
		exporterhelper.WithStart(exp.Start),
		exporterhelper.WithShutdown(shutdownWithCodec(component.ShutdownFunc(exp.Shutdown), payloadCodec)),
		exporterhelper.WithCapabilities(exp.Capabilities()),
	}
	qbs := xexporterhelper.NewTracesQueueBatchSettings()

	return exporterhelper.NewTraces(
		ctx,
		params,
		cfg,
		exp.ConsumeTraces,
		buildExporterResilienceOptions(options, c, payloadCodec, qbs)...,
	)
}

func createLogsExporter(ctx context.Context, params exporter.Settings, cfg component.Config) (exporter.Logs, error) {
	c := cfg.(*Config)
	if err := validateInMemoryCompressionContext(c); err != nil {
		return nil, err
	}
	exporter, err := newLogsExporter(params, cfg)
	if err != nil {
		return nil, fmt.Errorf("cannot configure loadbalancing logs exporter: %w", err)
	}
	payloadCodec := newQueuePayloadCodecIfEnabled(c)

	options := []exporterhelper.Option{
		exporterhelper.WithStart(exporter.Start),
		exporterhelper.WithShutdown(shutdownWithCodec(component.ShutdownFunc(exporter.Shutdown), payloadCodec)),
		exporterhelper.WithCapabilities(exporter.Capabilities()),
	}
	qbs := xexporterhelper.NewLogsQueueBatchSettings()
	resilienceConfig := c
	if c.CentralQueue.Enabled {
		// The central queue retries admitted delivery. Return admission pressure
		// to the caller without retaining decoded requests outside its budgets.
		logsConfig := *c
		logsConfig.BackOffConfig.Enabled = false
		resilienceConfig = &logsConfig
	}
	options = buildExporterResilienceOptions(options, resilienceConfig, payloadCodec, qbs)

	return exporterhelper.NewLogs(
		ctx,
		params,
		cfg,
		exporter.ConsumeLogs,
		options...,
	)
}

func createMetricsExporter(ctx context.Context, params exporter.Settings, cfg component.Config) (exporter.Metrics, error) {
	c := cfg.(*Config)
	if err := validateInMemoryCompressionContext(c); err != nil {
		return nil, err
	}
	exporter, err := newMetricsExporter(params, cfg)
	if err != nil {
		return nil, fmt.Errorf("cannot configure loadbalancing metrics exporter: %w", err)
	}
	payloadCodec := newQueuePayloadCodecIfEnabled(c)

	options := []exporterhelper.Option{
		exporterhelper.WithStart(exporter.Start),
		exporterhelper.WithShutdown(shutdownWithCodec(component.ShutdownFunc(exporter.Shutdown), payloadCodec)),
		exporterhelper.WithCapabilities(exporter.Capabilities()),
	}
	qbs := xexporterhelper.NewMetricsQueueBatchSettings()

	return exporterhelper.NewMetrics(
		ctx,
		params,
		cfg,
		exporter.ConsumeMetrics,
		buildExporterResilienceOptions(options, c, payloadCodec, qbs)...,
	)
}

func validateInMemoryCompressionContext(cfg *Config) error {
	if !cfg.QueueSettings.CompressInMemory {
		return nil
	}
	var gate *featuregate.Gate
	featuregate.GlobalRegistry().VisitAll(func(candidate *featuregate.Gate) {
		if candidate.ID() == persistRequestContextGateID {
			gate = candidate
		}
	})
	if gate == nil {
		// Newer exporterhelper releases removed the gate and always persist request context.
		return nil
	}
	if !gate.IsEnabled() {
		return fmt.Errorf("sending_queue.compress_in_memory requires the %s feature gate to be enabled", persistRequestContextGateID)
	}
	return nil
}

func newQueuePayloadCodecIfEnabled(cfg *Config) *queuePayloadCodec {
	if !cfg.QueueSettings.QueueConfig.HasValue() {
		return nil
	}
	if cfg.QueueSettings.PayloadCompression == "" {
		return nil
	}

	return newQueuePayloadCodec(cfg.QueueSettings.PayloadCompression, cfg.PayloadCodec.Zstd)
}

func shutdownWithCodec(shutdown component.ShutdownFunc, codec *queuePayloadCodec) component.ShutdownFunc {
	if codec == nil {
		return shutdown
	}
	return func(ctx context.Context) error {
		return multierr.Append(shutdown.Shutdown(ctx), codec.Close())
	}
}

func queueConfigForExport(cfg *Config) (configoptional.Optional[exporterhelper.QueueBatchConfig], bool) {
	if !cfg.QueueSettings.QueueConfig.HasValue() {
		return configoptional.None[exporterhelper.QueueBatchConfig](), false
	}

	queueCfg := *cfg.QueueSettings.QueueConfig.Get()

	return configoptional.Some(queueCfg), true
}
