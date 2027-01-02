// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package loadbalancingexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter"

import (
	"errors"
	"fmt"
	"math"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/servicediscovery/types"
	"github.com/klauspost/compress/zstd"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/otlpexporter"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter/internal/metadata"
)

type routingKey int

const (
	traceIDRouting routingKey = iota
	svcRouting
	metricNameRouting
	resourceRouting
	streamIDRouting
	attrRouting
	randomnessRouting
)

const (
	svcRoutingStr        = "service"
	traceIDRoutingStr    = "traceID"
	metricNameRoutingStr = "metric"
	resourceRoutingStr   = "resource"
	streamIDRoutingStr   = "streamID"
	attrRoutingStr       = "attributes"
	randomnessRoutingStr = "randomness"
)

// Config defines configuration for the exporter.
type Config struct {
	TimeoutSettings exporterhelper.TimeoutConfig `mapstructure:",squash"`
	BackOffConfig   configretry.BackOffConfig    `mapstructure:"retry_on_failure"`
	// SendingQueueConfig provides the "sending_queue" section as cfg.QueueSettings.
	SendingQueueConfig `mapstructure:",squash"`
	CentralQueue       CentralQueueConfig   `mapstructure:"central_queue"`
	LogBatcher         LogBatcherConfig     `mapstructure:"log_batcher"`
	LogRouting         LogRoutingConfig     `mapstructure:"log_routing"`
	MetricBatcher      MetricBatcherConfig  `mapstructure:"metric_batcher"`
	PayloadCodec       PayloadCodecConfig   `mapstructure:"payload_codec"`
	EndpointHealth     EndpointHealthConfig `mapstructure:"endpoint_health"`
	BackendSubset      BackendSubsetConfig  `mapstructure:"backend_subset"`

	Protocol Protocol         `mapstructure:"protocol"`
	Resolver ResolverSettings `mapstructure:"resolver"`

	// RoutingKey is a single routing key value
	RoutingKey string `mapstructure:"routing_key"`

	// RoutingAttributes creates a composite routing key, based on several resource attributes of the application.
	//
	// Supports all attributes available (both resource and span), as well as the pseudo attributes "span.kind" and
	// "span.name".
	// For logs, attributes can come from resource, scope, or log record attributes, plus the pseudo attributes
	// "log.severity" and "log.body".
	// For metrics, attributes can come from resource, scope, or datapoint attributes.
	// Keys are encoded as "name=value|name=value|" in the order configured. Missing attributes are encoded as "name=|".
	// Non-string values are deterministically stringified.
	RoutingAttributes []string `mapstructure:"routing_attributes"`

	protocolOTLPSendingQueueConfigured bool
}

func (cfg *Config) Unmarshal(conf *confmap.Conf) error {
	cfg.protocolOTLPSendingQueueConfigured = false

	type rawConfig Config
	if err := conf.Unmarshal((*rawConfig)(cfg)); err != nil {
		return err
	}

	if !conf.IsSet("protocol::otlp::sending_queue") {
		if cfg.CentralQueue.Enabled {
			cfg.Protocol.OTLP.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()
		}
		return nil
	}

	protocolRaw, ok := conf.ToStringMap()["protocol"].(map[string]any)
	if !ok {
		return nil
	}

	otlpRaw, ok := protocolRaw["otlp"].(map[string]any)
	if !ok {
		return nil
	}

	if rawQueue, ok := otlpRaw["sending_queue"]; ok {
		cfg.protocolOTLPSendingQueueConfigured = rawQueue != nil
		if rawQueue == nil {
			cfg.Protocol.OTLP.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()
		}
	}

	return nil
}

// SendingQueueConfig holds the "sending_queue" section. It is embedded, not a direct Config field,
// because the section adds payload_compression and compress_in_memory to the exporterhelper queue
// settings, and the generated component test rejects a direct "sending_queue" field of any type other
// than configoptional.Optional[exporterhelper.QueueBatchConfig].
type SendingQueueConfig struct {
	QueueSettings QueueSettings `mapstructure:"sending_queue"`

	// prevent unkeyed literal initialization
	_ struct{}
}

type QueueSettings struct {
	Enabled            bool                                                     `mapstructure:"enabled"`
	QueueConfig        configoptional.Optional[exporterhelper.QueueBatchConfig] `mapstructure:",squash"`
	PayloadCompression QueuePayloadCompression                                  `mapstructure:"payload_compression"`
	CompressInMemory   bool                                                     `mapstructure:"compress_in_memory"`
}

type LogBatcherConfig struct {
	Enabled            bool                    `mapstructure:"enabled"`
	MaxRecords         int                     `mapstructure:"max_records"`
	MaxBytes           int                     `mapstructure:"max_bytes"`
	FlushInterval      time.Duration           `mapstructure:"flush_interval"`
	PayloadCompression QueuePayloadCompression `mapstructure:"payload_compression"`
}

type LogRoutingConfig struct {
	IgnoreTraceID         bool `mapstructure:"ignore_trace_id"`
	RecordStripingEnabled bool `mapstructure:"record_striping_enabled"`
	// prevent unkeyed literal initialization
	_ struct{}
}

type BackendSubsetConfig struct {
	Enabled      bool    `mapstructure:"enabled"`
	MaxEndpoints int     `mapstructure:"max_endpoints"`
	Seed         *string `mapstructure:"seed"`
}

type MetricBatcherConfig struct {
	Enabled                  bool                    `mapstructure:"enabled"`
	MaxDataPoints            int                     `mapstructure:"max_datapoints"`
	MaxBytes                 int                     `mapstructure:"max_bytes"`
	FlushInterval            time.Duration           `mapstructure:"flush_interval"`
	MaxRetryBufferMultiplier int                     `mapstructure:"max_retry_buffer_multiplier"`
	PayloadCompression       QueuePayloadCompression `mapstructure:"payload_compression"`
}

type PayloadCodecConfig struct {
	Zstd ZstdPayloadCodecConfig `mapstructure:"zstd"`
	// prevent unkeyed literal initialization
	_ struct{}
}

type ZstdPayloadCodecConfig struct {
	EncoderConcurrency int  `mapstructure:"encoder_concurrency"`
	WindowSize         int  `mapstructure:"window_size"`
	LowerEncoderMem    bool `mapstructure:"lower_encoder_mem"`
	// prevent unkeyed literal initialization
	_ struct{}
}

const (
	defaultEndpointHealthQuarantineDuration    = 30 * time.Second
	defaultEndpointHealthMinEligibleBackends   = 1
	defaultEndpointHealthMaxQuarantinedPercent = 100
)

const (
	defaultEndpointHealthActiveProbeInterval       = 5 * time.Second
	defaultEndpointHealthActiveProbeTimeout        = 250 * time.Millisecond
	defaultEndpointHealthActiveProbeJitter         = "20%"
	defaultEndpointHealthActiveProbeMaxConcurrency = 4
	defaultEndpointHealthActiveProbeFall           = 2
	defaultEndpointHealthActiveProbeRise           = 2
)

type EndpointHealthActiveProbeType string

const (
	EndpointHealthActiveProbeTypeTCPConnect EndpointHealthActiveProbeType = "tcp_connect"
)

type EndpointHealthConfig struct {
	Enabled               bool                            `mapstructure:"enabled"`
	QuarantineDuration    time.Duration                   `mapstructure:"quarantine_duration"`
	RerouteOnFailure      bool                            `mapstructure:"reroute_on_failure"`
	MaxRerouteAttempts    int                             `mapstructure:"max_reroute_attempts"`
	MinEligibleBackends   int                             `mapstructure:"min_eligible_backends"`
	MaxQuarantinedPercent int                             `mapstructure:"max_quarantined_percent"`
	ActiveProbe           EndpointHealthActiveProbeConfig `mapstructure:"active_probe"`
}

type EndpointHealthActiveProbeConfig struct {
	Enabled        bool                          `mapstructure:"enabled"`
	Type           EndpointHealthActiveProbeType `mapstructure:"type"`
	Interval       time.Duration                 `mapstructure:"interval"`
	Timeout        time.Duration                 `mapstructure:"timeout"`
	Jitter         string                        `mapstructure:"jitter"`
	MaxConcurrency int                           `mapstructure:"max_concurrency"`
	Fall           int                           `mapstructure:"fall"`
	Rise           int                           `mapstructure:"rise"`
}

func (q *QueueSettings) Unmarshal(conf *confmap.Conf) error {
	if conf == nil {
		return nil
	}

	queueCfg := conf.ToStringMap()
	payloadRaw, hasPayload := queueCfg["payload_compression"]
	compressRaw, hasCompressInMemory := queueCfg["compress_in_memory"]
	enabledRaw, hasEnabled := queueCfg["enabled"]
	delete(queueCfg, "payload_compression")
	delete(queueCfg, "compress_in_memory")
	delete(queueCfg, "enabled")

	enabled := false
	if hasEnabled {
		enabledVal, ok := enabledRaw.(bool)
		if !ok {
			return errors.New("sending_queue.enabled must be a bool")
		}
		enabled = enabledVal
	}
	q.Enabled = enabled

	if !enabled {
		q.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()
		q.PayloadCompression = ""
		q.CompressInMemory = false
		return nil
	}

	if hasPayload {
		payload, ok := payloadRaw.(string)
		if !ok {
			return errors.New("sending_queue.payload_compression must be a string")
		}
		q.PayloadCompression = QueuePayloadCompression(payload)
	}

	if hasCompressInMemory {
		compressInMemory, ok := compressRaw.(bool)
		if !ok {
			return errors.New("sending_queue.compress_in_memory must be a bool")
		}
		q.CompressInMemory = compressInMemory
	}

	queueConf := confmap.NewFromStringMap(queueCfg)
	queueConfig := exporterhelper.NewDefaultQueueConfig()
	if err := queueConf.Unmarshal(&queueConfig); err != nil {
		return err
	}
	q.QueueConfig = configoptional.Some(queueConfig)

	return nil
}

type QueuePayloadCompression string

const (
	QueuePayloadCompressionNone   QueuePayloadCompression = "none"
	QueuePayloadCompressionSnappy QueuePayloadCompression = "snappy"
	QueuePayloadCompressionZstd   QueuePayloadCompression = "zstd"
)

const (
	defaultCentralQueueMaxUncompressedBatchBytes = 16 << 20
	defaultCentralQueueMaxInflightBytes          = int64(512 << 20)
	defaultCentralQueueTargetCompressedBytes     = int64(256 << 10)
	defaultCentralQueueMaxBatchDelay             = 250 * time.Millisecond
	defaultCentralQueueNumConsumers              = 30
	defaultCentralQueueActiveLBReplicas          = 1
	defaultCentralQueueShutdownTimeout           = 5 * time.Minute
	defaultCentralQueueReconnectAfterTimeouts    = 3
	defaultCentralQueueMaxRetryAge               = 15 * time.Minute
)

type CentralQueueConfig struct {
	Enabled bool `mapstructure:"enabled"`
	// StorageID enables durable logs and metrics admission using file_storage.
	StorageID                 *component.ID           `mapstructure:"storage"`
	MaxCompressedBytes        int64                   `mapstructure:"max_compressed_bytes"`
	PayloadCompression        QueuePayloadCompression `mapstructure:"payload_compression"`
	MaxUncompressedBatchBytes int                     `mapstructure:"max_uncompressed_batch_bytes"`
	// MaxUncompressedLogRecordBytes permits a singleton log record above the
	// batch cap, bounded by the worker transport and shared inflight budget.
	// Zero preserves the batch cap for every log record.
	MaxUncompressedLogRecordBytes int           `mapstructure:"max_uncompressed_log_record_bytes"`
	MaxInflightUncompressedBytes  int64         `mapstructure:"max_inflight_uncompressed_bytes"`
	TargetCompressedBytes         int64         `mapstructure:"target_compressed_bytes"`
	MaxBatchDelay                 time.Duration `mapstructure:"max_batch_delay"`
	// ShutdownTimeout bounds graceful drain. Zero uses five minutes; a caller's
	// earlier deadline still wins. Kubernetes grace must cover the whole drain.
	ShutdownTimeout time.Duration `mapstructure:"shutdown_timeout"`
	// ReconnectAfterTimeouts defaults to three when omitted. Only logs central
	// queue sends use this generation-local connection recovery threshold.
	ReconnectAfterTimeouts *int `mapstructure:"reconnect_after_timeouts"`
	// MaxRetryAge defaults to fifteen minutes. A configured fallback exporter
	// receives expired logs; without one, worker delivery remains unchanged.
	MaxRetryAge                time.Duration        `mapstructure:"max_retry_age"`
	FallbackExporter           *component.ID        `mapstructure:"fallback_exporter"`
	FallbackConfig             map[string]any       `mapstructure:"fallback_config"`
	LaneCount                  int                  `mapstructure:"lane_count"`
	MinLanes                   int                  `mapstructure:"min_lanes"`
	MaxLanes                   int                  `mapstructure:"max_lanes"`
	BackendLaneMultiplier      int                  `mapstructure:"backend_lane_multiplier"`
	TargetLaneFillDuration     time.Duration        `mapstructure:"target_lane_fill_duration"`
	LaneHysteresisFactor       int                  `mapstructure:"lane_hysteresis_factor"`
	NumConsumers               int                  `mapstructure:"num_consumers"`
	ActiveLoadBalancerReplicas int                  `mapstructure:"active_load_balancer_replicas"`
	LoadBalancerService        string               `mapstructure:"load_balancer_service"`
	LoadBalancerDNS            *DNSMembershipConfig `mapstructure:"load_balancer_dns"`
	// ForceScheduleAge bounds how long a fallback candidate (a routing-key
	// lane whose accumulated window is under target_compressed_bytes) may wait
	// before being promoted ahead of fresh target_reached candidates. This
	// prevents indefinite cold-lane starvation when many hot lanes
	// continuously fill the ready-window budget (SAW-7548).
	//
	// Zero (default) means "derive as max_batch_delay × 5". A negative value
	// disables anti-starvation (legacy strict target-first scheduling).
	ForceScheduleAge time.Duration `mapstructure:"force_schedule_age"`
}

type DNSMembershipConfig struct {
	Hostname string        `mapstructure:"hostname"`
	SelfIP   string        `mapstructure:"self_ip"`
	Interval time.Duration `mapstructure:"interval"`
	Timeout  time.Duration `mapstructure:"timeout"`
	MaxAge   time.Duration `mapstructure:"max_age"`
}

func (c DNSMembershipConfig) withDefaults() DNSMembershipConfig {
	if c.Interval == 0 {
		c.Interval = defaultResInterval
	}
	if c.Timeout == 0 {
		c.Timeout = defaultResTimeout
	}
	if c.MaxAge == 0 {
		c.MaxAge = 15 * time.Second
	}
	return c
}

func (c DNSMembershipConfig) validate() error {
	if strings.TrimSpace(c.Hostname) == "" {
		return errors.New("central_queue.load_balancer_dns.hostname is required")
	}
	if c.Hostname != strings.TrimSpace(c.Hostname) {
		return errors.New("central_queue.load_balancer_dns.hostname must not contain surrounding whitespace")
	}
	self, err := netip.ParseAddr(c.SelfIP)
	if err != nil || self.IsUnspecified() {
		return errors.New("central_queue.load_balancer_dns.self_ip must be a workload IP address")
	}
	if c.Interval < 0 {
		return errors.New("central_queue.load_balancer_dns.interval must not be negative")
	}
	if c.Timeout < 0 {
		return errors.New("central_queue.load_balancer_dns.timeout must not be negative")
	}
	if c.MaxAge < 0 {
		return errors.New("central_queue.load_balancer_dns.max_age must not be negative")
	}
	c = c.withDefaults()
	if c.MaxAge < c.Interval || c.MaxAge-c.Interval < c.Timeout {
		return errors.New("central_queue.load_balancer_dns.max_age must cover the lookup interval and timeout")
	}
	return nil
}

func (c CentralQueueConfig) effectiveLaneCount() int {
	if c.LaneCount > 0 {
		return c.LaneCount
	}
	return newCentralQueueLanePolicy(c).compute(centralQueueLaneInputs{
		healthyBackends: c.NumConsumers,
	})
}

func (q QueueSettings) Validate() error {
	if q.QueueConfig.HasValue() {
		queueCfg := *q.QueueConfig.Get()
		if err := queueCfg.Validate(); err != nil {
			return err
		}
	}
	switch q.PayloadCompression {
	case "", QueuePayloadCompressionNone, QueuePayloadCompressionSnappy, QueuePayloadCompressionZstd:
		// Valid payload compression value.
	default:
		return fmt.Errorf("sending_queue.payload_compression must be one of [none, snappy, zstd], found %q", q.PayloadCompression)
	}

	if q.CompressInMemory && !q.QueueConfig.HasValue() {
		return errors.New("sending_queue.compress_in_memory requires sending_queue.enabled=true")
	}
	if q.CompressInMemory && (q.PayloadCompression == "" || q.PayloadCompression == QueuePayloadCompressionNone) {
		return errors.New("sending_queue.compress_in_memory requires sending_queue.payload_compression to be set to snappy or zstd")
	}

	return nil
}

func (cfg *Config) centralQueueByteBatchingEnabled() bool {
	if cfg == nil || !cfg.QueueSettings.QueueConfig.HasValue() {
		return false
	}

	queueCfg := cfg.QueueSettings.QueueConfig.Get()
	if queueCfg == nil || !cfg.QueueSettings.Enabled || !queueCfg.Batch.HasValue() {
		return false
	}

	batchCfg := queueCfg.Batch.Get()
	return batchCfg != nil &&
		queueCfg.Sizer == exporterhelper.RequestSizerTypeBytes &&
		batchCfg.Sizer == exporterhelper.RequestSizerTypeBytes
}

func (cfg *Config) Validate() error {
	// routing_attributes only has meaning when routing_key=attributes.
	if cfg.RoutingKey == attrRoutingStr && len(cfg.RoutingAttributes) == 0 {
		return fmt.Errorf("routing_attributes must be specified when routing_key is %q", attrRoutingStr)
	}
	if cfg.RoutingKey != attrRoutingStr && len(cfg.RoutingAttributes) > 0 {
		return fmt.Errorf("routing_attributes can only be used when routing_key is %q; got %q. Remove routing_attributes or set routing_key to %q", attrRoutingStr, cfg.RoutingKey, attrRoutingStr)
	}
	if err := cfg.PayloadCodec.Validate(); err != nil {
		return err
	}
	if err := cfg.QueueSettings.Validate(); err != nil {
		return err
	}
	if err := cfg.CentralQueue.Validate(); err != nil {
		return err
	}
	if cfg.LogRouting.RecordStripingEnabled && !cfg.LogRouting.IgnoreTraceID {
		return errors.New("log_routing.record_striping_enabled=true requires log_routing.ignore_trace_id=true")
	}
	if cfg.LogRouting.RecordStripingEnabled && !cfg.CentralQueue.Enabled {
		return errors.New("log_routing.record_striping_enabled=true requires central_queue.enabled=true")
	}
	if cfg.CentralQueue.Enabled && cfg.QueueSettings.QueueConfig.HasValue() {
		return errors.New("central_queue.enabled=true is incompatible with sending_queue.enabled=true")
	}
	if cfg.CentralQueue.Enabled && cfg.protocolOTLPSendingQueueConfigured {
		return errors.New("central_queue.enabled=true is incompatible with protocol.otlp.sending_queue")
	}
	if cfg.CentralQueue.Enabled && cfg.LogBatcher.Enabled {
		return errors.New("central_queue.enabled=true is incompatible with log_batcher.enabled=true")
	}
	if cfg.CentralQueue.Enabled && cfg.MetricBatcher.Enabled {
		return errors.New("central_queue.enabled=true is incompatible with metric_batcher.enabled=true")
	}
	if err := cfg.LogBatcher.Validate(); err != nil {
		return err
	}
	if err := cfg.MetricBatcher.Validate(); err != nil {
		return err
	}
	if err := cfg.BackendSubset.Validate(cfg.EndpointHealth, cfg.LogRouting); err != nil {
		return err
	}
	return cfg.EndpointHealth.Validate()
}

func (c PayloadCodecConfig) Validate() error {
	return c.Zstd.Validate()
}

func (c ZstdPayloadCodecConfig) Validate() error {
	if c.EncoderConcurrency < 0 {
		return errors.New("payload_codec.zstd.encoder_concurrency must be greater than or equal to 0")
	}
	if c.WindowSize == 0 {
		return nil
	}
	if c.WindowSize < zstd.MinWindowSize || c.WindowSize > zstd.MaxWindowSize {
		return fmt.Errorf("payload_codec.zstd.window_size must be a power of two between %d and %d", zstd.MinWindowSize, zstd.MaxWindowSize)
	}
	if c.WindowSize&(c.WindowSize-1) != 0 {
		return fmt.Errorf("payload_codec.zstd.window_size must be a power of two between %d and %d", zstd.MinWindowSize, zstd.MaxWindowSize)
	}
	return nil
}

func (c CentralQueueConfig) Validate() error {
	if len(c.FallbackConfig) > 0 && c.FallbackExporter == nil {
		return errors.New("central_queue.fallback_config requires fallback_exporter")
	}
	if c.MaxRetryAge < 0 {
		return errors.New("central_queue.max_retry_age must be greater than or equal to 0")
	}
	if c.FallbackExporter != nil {
		if !c.Enabled {
			return errors.New("central_queue.fallback_exporter requires central_queue.enabled=true")
		}
		if fallbackType := c.FallbackExporter.Type(); fallbackType == metadata.Type || fallbackType == metadata.DeprecatedType {
			return errors.New("central_queue.fallback_exporter must be a destination exporter, not another loadbalancing exporter")
		}
	}
	if c.StorageID != nil && !c.Enabled {
		return errors.New("central_queue.storage requires central_queue.enabled=true")
	}
	if !c.Enabled {
		return nil
	}
	if threshold := c.effectiveReconnectAfterTimeouts(); threshold < 1 || threshold > 100 {
		return errors.New("central_queue.reconnect_after_timeouts must be between 1 and 100")
	}
	if c.LoadBalancerDNS != nil && c.LoadBalancerService != "" {
		return errors.New("central_queue.load_balancer_dns and load_balancer_service are mutually exclusive")
	}
	if c.LoadBalancerDNS != nil {
		if err := c.LoadBalancerDNS.validate(); err != nil {
			return err
		}
	}
	if c.ShutdownTimeout < 0 {
		return errors.New("central_queue.shutdown_timeout must be greater than or equal to 0")
	}
	if c.MaxCompressedBytes <= 0 {
		return errors.New("central_queue.max_compressed_bytes must be greater than 0 when central_queue.enabled=true")
	}
	switch c.PayloadCompression {
	case QueuePayloadCompressionSnappy, QueuePayloadCompressionZstd:
		// Valid central queue payload compression value.
	case "", QueuePayloadCompressionNone:
		return errors.New("central_queue.payload_compression must be set to snappy or zstd when central_queue.enabled=true")
	default:
		return fmt.Errorf("central_queue.payload_compression must be one of [snappy, zstd], found %q", c.PayloadCompression)
	}
	if c.MaxUncompressedBatchBytes <= 0 {
		return errors.New("central_queue.max_uncompressed_batch_bytes must be greater than 0 when central_queue.enabled=true")
	}
	if c.MaxUncompressedLogRecordBytes < 0 {
		return errors.New("central_queue.max_uncompressed_log_record_bytes must be greater than or equal to 0")
	}
	if c.MaxInflightUncompressedBytes <= 0 {
		return errors.New("central_queue.max_inflight_uncompressed_bytes must be greater than 0 when central_queue.enabled=true")
	}
	if int64(c.MaxUncompressedBatchBytes) > c.MaxInflightUncompressedBytes {
		return errors.New("central_queue.max_uncompressed_batch_bytes must be less than or equal to central_queue.max_inflight_uncompressed_bytes")
	}
	if c.TargetCompressedBytes <= 0 {
		return errors.New("central_queue.target_compressed_bytes must be greater than 0 when central_queue.enabled=true")
	}
	if c.MaxBatchDelay <= 0 {
		return errors.New("central_queue.max_batch_delay must be greater than 0 when central_queue.enabled=true")
	}
	if c.NumConsumers <= 0 {
		return errors.New("central_queue.num_consumers must be greater than 0 when central_queue.enabled=true")
	}
	if c.ActiveLoadBalancerReplicas <= 0 {
		return errors.New("central_queue.active_load_balancer_replicas must be greater than 0 when central_queue.enabled=true")
	}
	if c.MaxInflightUncompressedBytes/int64(c.NumConsumers) < int64(c.MaxUncompressedBatchBytes) {
		return errors.New("central_queue.max_inflight_uncompressed_bytes must be greater than or equal to central_queue.num_consumers * central_queue.max_uncompressed_batch_bytes")
	}
	if c.LaneCount < 0 {
		return errors.New("central_queue.lane_count must be greater than or equal to 0 when central_queue.enabled=true")
	}
	if c.MinLanes < 0 {
		return errors.New("central_queue.min_lanes must be greater than or equal to 0 when central_queue.enabled=true")
	}
	if c.MaxLanes < 0 {
		return errors.New("central_queue.max_lanes must be greater than or equal to 0 when central_queue.enabled=true")
	}
	if c.MinLanes > 0 && c.MaxLanes > 0 && c.MaxLanes < c.MinLanes {
		return errors.New("central_queue.max_lanes must be greater than or equal to central_queue.min_lanes when both are set")
	}
	if c.BackendLaneMultiplier < 0 {
		return errors.New("central_queue.backend_lane_multiplier must be greater than or equal to 0 when central_queue.enabled=true")
	}
	if c.TargetLaneFillDuration < 0 {
		return errors.New("central_queue.target_lane_fill_duration must be greater than or equal to 0 when central_queue.enabled=true")
	}
	if c.LaneHysteresisFactor < 0 {
		return errors.New("central_queue.lane_hysteresis_factor must be greater than or equal to 0 when central_queue.enabled=true")
	}
	return nil
}

func (c CentralQueueConfig) effectiveReconnectAfterTimeouts() int {
	if c.ReconnectAfterTimeouts == nil {
		return defaultCentralQueueReconnectAfterTimeouts
	}
	return *c.ReconnectAfterTimeouts
}

func (c LogBatcherConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.MaxRecords <= 0 {
		return errors.New("log_batcher.max_records must be greater than 0 when log_batcher.enabled=true")
	}
	if c.MaxBytes <= 0 {
		return errors.New("log_batcher.max_bytes must be greater than 0 when log_batcher.enabled=true")
	}
	if c.FlushInterval <= 0 {
		return errors.New("log_batcher.flush_interval must be greater than 0 when log_batcher.enabled=true")
	}
	switch c.PayloadCompression {
	case "", QueuePayloadCompressionNone, QueuePayloadCompressionSnappy, QueuePayloadCompressionZstd:
		// Valid payload compression value.
	default:
		return fmt.Errorf("log_batcher.payload_compression must be one of [none, snappy, zstd], found %q", c.PayloadCompression)
	}
	return nil
}

func (c MetricBatcherConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.MaxDataPoints <= 0 {
		return errors.New("metric_batcher.max_datapoints must be greater than 0 when metric_batcher.enabled=true")
	}
	if c.MaxBytes <= 0 {
		return errors.New("metric_batcher.max_bytes must be greater than 0 when metric_batcher.enabled=true")
	}
	if c.FlushInterval <= 0 {
		return errors.New("metric_batcher.flush_interval must be greater than 0 when metric_batcher.enabled=true")
	}
	if c.MaxRetryBufferMultiplier <= 0 {
		return errors.New("metric_batcher.max_retry_buffer_multiplier must be greater than 0 when metric_batcher.enabled=true")
	}
	switch c.PayloadCompression {
	case "", QueuePayloadCompressionNone, QueuePayloadCompressionSnappy, QueuePayloadCompressionZstd:
		// Valid payload compression value.
	default:
		return fmt.Errorf("metric_batcher.payload_compression must be one of [none, snappy, zstd], found %q", c.PayloadCompression)
	}
	return nil
}

func (c BackendSubsetConfig) Validate(endpointHealth EndpointHealthConfig, logRouting LogRoutingConfig) error {
	if !c.Enabled {
		return nil
	}
	if c.MaxEndpoints <= 0 {
		return errors.New("backend_subset.max_endpoints must be greater than 0 when backend_subset.enabled=true")
	}
	if c.Seed != nil && strings.TrimSpace(*c.Seed) == "" {
		return errors.New("backend_subset.seed must be non-empty when set")
	}
	if !endpointHealth.Enabled {
		return errors.New("backend_subset requires endpoint_health.enabled=true")
	}
	if !logRouting.IgnoreTraceID {
		return errors.New("backend_subset requires log_routing.ignore_trace_id=true")
	}
	return nil
}

func (c EndpointHealthConfig) Validate() error {
	if c.ActiveProbe.Enabled && !c.Enabled {
		return errors.New("endpoint_health.active_probe requires endpoint_health.enabled=true")
	}
	if !c.Enabled {
		return nil
	}
	if c.QuarantineDuration <= 0 {
		return errors.New("endpoint_health.quarantine_duration must be greater than 0 when endpoint_health.enabled=true")
	}
	if c.MaxRerouteAttempts < 0 {
		return errors.New("endpoint_health.max_reroute_attempts must be greater than or equal to 0")
	}
	if c.MinEligibleBackends <= 0 {
		return errors.New("endpoint_health.min_eligible_backends must be greater than 0")
	}
	if c.MaxQuarantinedPercent <= 0 || c.MaxQuarantinedPercent > 100 {
		return errors.New("endpoint_health.max_quarantined_percent must be from 1 through 100")
	}
	return c.ActiveProbe.Validate()
}

func (c EndpointHealthActiveProbeConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.Type != EndpointHealthActiveProbeTypeTCPConnect {
		return fmt.Errorf("endpoint_health.active_probe.type must be %q, found %q", EndpointHealthActiveProbeTypeTCPConnect, c.Type)
	}
	if c.Interval <= 0 {
		return errors.New("endpoint_health.active_probe.interval must be greater than 0")
	}
	if c.Timeout <= 0 {
		return errors.New("endpoint_health.active_probe.timeout must be greater than 0")
	}
	if c.Timeout >= c.Interval {
		return errors.New("endpoint_health.active_probe.timeout must be shorter than endpoint_health.active_probe.interval")
	}
	if _, err := parseEndpointHealthActiveProbeJitter(c.Jitter); err != nil {
		return err
	}
	if c.MaxConcurrency <= 0 {
		return errors.New("endpoint_health.active_probe.max_concurrency must be greater than 0")
	}
	if c.Fall <= 0 {
		return errors.New("endpoint_health.active_probe.fall must be greater than 0")
	}
	if c.Rise <= 0 {
		return errors.New("endpoint_health.active_probe.rise must be greater than 0")
	}
	return nil
}

func parseEndpointHealthActiveProbeJitter(jitter string) (float64, error) {
	value := strings.TrimSpace(jitter)
	if value == "" {
		value = "0%"
	}
	if !strings.HasSuffix(value, "%") {
		return 0, errors.New("endpoint_health.active_probe.jitter must be a percentage from 0% through 100%")
	}
	percentage, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(value, "%")), 64)
	if err != nil || math.IsNaN(percentage) || math.IsInf(percentage, 0) || percentage < 0 || percentage > 100 {
		return 0, errors.New("endpoint_health.active_probe.jitter must be a percentage from 0% through 100%")
	}
	return percentage / 100, nil
}

// Protocol holds the individual protocol-specific settings. Only OTLP is supported at the moment.
type Protocol struct {
	OTLP otlpexporter.Config `mapstructure:"otlp"`
	// prevent unkeyed literal initialization
	_ struct{}
}

// ResolverSettings defines the configurations for the backend resolver
type ResolverSettings struct {
	Static      configoptional.Optional[StaticResolver]      `mapstructure:"static"`
	DNS         configoptional.Optional[DNSResolver]         `mapstructure:"dns"`
	K8sSvc      configoptional.Optional[K8sSvcResolver]      `mapstructure:"k8s"`
	AWSCloudMap configoptional.Optional[AWSCloudMapResolver] `mapstructure:"aws_cloud_map"`
	// prevent unkeyed literal initialization
	_ struct{}
}

// StaticResolver defines the configuration for the resolver providing a fixed list of backends
type StaticResolver struct {
	Hostnames []string `mapstructure:"hostnames"`
	// prevent unkeyed literal initialization
	_ struct{}
}

// DNSResolver defines the configuration for the DNS resolver
type DNSResolver struct {
	Hostname string        `mapstructure:"hostname"`
	Port     string        `mapstructure:"port"`
	Interval time.Duration `mapstructure:"interval"`
	Timeout  time.Duration `mapstructure:"timeout"`
	// prevent unkeyed literal initialization
	_ struct{}
}

// K8sSvcResolver defines the configuration for the DNS resolver
type K8sSvcResolver struct {
	Service         string        `mapstructure:"service"`
	Ports           []int32       `mapstructure:"ports"`
	Timeout         time.Duration `mapstructure:"timeout"`
	ReturnHostnames bool          `mapstructure:"return_hostnames"`
	// prevent unkeyed literal initialization
	_ struct{}
}

type AWSCloudMapResolver struct {
	NamespaceName string                   `mapstructure:"namespace"`
	ServiceName   string                   `mapstructure:"service_name"`
	HealthStatus  types.HealthStatusFilter `mapstructure:"health_status"`
	Interval      time.Duration            `mapstructure:"interval"`
	Timeout       time.Duration            `mapstructure:"timeout"`
	Port          *uint16                  `mapstructure:"port"`
	OwnerAccount  *string                  `mapstructure:"owner_account"`
}
