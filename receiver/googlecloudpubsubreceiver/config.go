// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package googlecloudpubsubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/googlecloudpubsubreceiver"

import (
	"fmt"
	"regexp"
	"time"

	"go.opentelemetry.io/collector/exporter/exporterhelper"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/googlecloudpubsubreceiver/internal"
)

var subscriptionMatcher = regexp.MustCompile(`projects/[a-z][a-z0-9\-]*(:[a-z0-9\-]+)?/subscriptions/`)

const (
	// defaultAckDeadlineSeconds is the StreamingPull ack deadline requested per stream. Pub/Sub
	// allows 10-600s; the receiver defaults to the maximum.
	//
	// Tradeoff: a high deadline is the safer default because the dominant production failure mode is
	// successful messages whose acks arrive late under high volume (the response loop pushes messages
	// one at a time, so a backlog delays their acks); missing the deadline triggers redelivery and
	// Pub/Sub then throttles delivery to the whole subscription. The cost is slower recovery of the
	// error path: when pushMessage returns an error the message is left unacked, so Pub/Sub keeps it
	// leased until the deadline before redelivering it. That path is exceptional (pipeline failure),
	// whereas the throttle it prevents degrades the steady state, so the maximum is preferred.
	// Operators sensitive to error-path redelivery latency can lower ack_deadline_seconds.
	defaultAckDeadlineSeconds int32 = 600
	minAckDeadlineSeconds     int32 = 10
	maxAckDeadlineSeconds     int32 = 600
	// defaultAckBatchWait is how long the acknowledge loop batches acks before flushing them.
	defaultAckBatchWait = 5 * time.Second
)

type Config struct {
	// Google Cloud Project ID where the Pubsub client will connect to
	ProjectID string `mapstructure:"project"`
	// User agent that will be used by the Pubsub client to connect to the service
	UserAgent string `mapstructure:"user_agent"`
	// Override of the Pubsub Endpoint, leave empty for the default endpoint
	Endpoint string `mapstructure:"endpoint"`
	// Only has effect if Endpoint is not ""
	Insecure bool `mapstructure:"insecure"`
	// UniverseDomain is the universe domain for the Pubsub service.
	// Defaults to "googleapis.com". Set to support Sovereign Cloud regions.
	// See https://pkg.go.dev/google.golang.org/api/option#WithUniverseDomain
	UniverseDomain string `mapstructure:"universe_domain"`
	// Timeout for all API calls. If not set, defaults to 12 seconds.
	TimeoutSettings exporterhelper.TimeoutConfig `mapstructure:",squash"` // squash ensures fields are correctly decoded in embedded struct.

	// The fully qualified resource name of the Pubsub subscription
	Subscription string `mapstructure:"subscription"`
	// Lock down the encoding of the payload, leave empty for attribute based detection
	Encoding string `mapstructure:"encoding"`
	// Lock down the compression of the payload, leave empty for attribute based detection
	Compression string `mapstructure:"compression"`

	// Ignore errors when the configured encoder fails to decoding a PubSub messages
	IgnoreEncodingError bool `mapstructure:"ignore_encoding_error"`

	// The client id that will be used by Pubsub to make load balancing decisions
	ClientID string `mapstructure:"client_id"`

	// AckDeadlineSeconds is the per-stream StreamingPull ack deadline requested from Pub/Sub, in
	// the range 10-600. A high deadline prevents messages from expiring before the collector can
	// acknowledge them under high volume; expiry causes redelivery and Pub/Sub throttles delivery
	// to the subscription. It also bounds error-path recovery: a message whose pushMessage errors
	// stays leased until this deadline before Pub/Sub redelivers it. Defaults to 600; see
	// defaultAckDeadlineSeconds for the tradeoff.
	AckDeadlineSeconds int32 `mapstructure:"ack_deadline_seconds"`
	// AckBatchWait is how long the acknowledge loop batches acks before flushing them to Pub/Sub.
	// Keep it well below AckDeadlineSeconds. Defaults to 5s.
	AckBatchWait time.Duration `mapstructure:"ack_batch_wait"`

	// FlowControlConfig tunes the Pub/Sub stream flow control. When set, stream_ack_deadline and
	// trigger_ack_batch_duration take precedence over ack_deadline_seconds and ack_batch_wait.
	FlowControlConfig FlowControlConfig `mapstructure:"flow_control"`
}

// FlowControlConfig defines the flow control configuration for the receiver. This is used to
// tune the internal flow control implementation, along with the Pub/Sub flow control settings
// documented at https://cloud.google.com/pubsub/docs/flow-control and
// https://cloud.google.com/pubsub/docs/reference/rpc/google.pubsub.v1#streamingpullrequest
type FlowControlConfig struct {
	// The maximum duration the acknowledgement loop waits before sending the acknowledgements.
	// Zero means use ack_batch_wait.
	TriggerAckBatchDuration time.Duration `mapstructure:"trigger_ack_batch_duration"`

	// The ack deadline to use for the Pub/Sub stream. Zero means use ack_deadline_seconds.
	StreamAckDeadline time.Duration `mapstructure:"stream_ack_deadline"`
	// Pub/Sub flow control settings for the maximum number of outstanding messages.
	MaxOutstandingMessages int64 `mapstructure:"max_outstanding_messages"`
	// Pub/Sub flow control settings for the maximum number of outstanding bytes.
	MaxOutstandingBytes int64 `mapstructure:"max_outstanding_bytes"`
}

// resolvedAckDeadlineSeconds returns the effective ack deadline: flow_control.stream_ack_deadline if
// set, else ack_deadline_seconds, else the default. A zero-valued Config still behaves sensibly.
func (config *Config) resolvedAckDeadlineSeconds() int32 {
	if config.FlowControlConfig.StreamAckDeadline > 0 {
		return int32(config.FlowControlConfig.StreamAckDeadline / time.Second)
	}
	if config.AckDeadlineSeconds == 0 {
		return defaultAckDeadlineSeconds
	}
	return config.AckDeadlineSeconds
}

// resolvedAckBatchWait returns the effective ack batch wait: flow_control.trigger_ack_batch_duration
// if set, else ack_batch_wait, else the default.
func (config *Config) resolvedAckBatchWait() time.Duration {
	if config.FlowControlConfig.TriggerAckBatchDuration > 0 {
		return config.FlowControlConfig.TriggerAckBatchDuration
	}
	if config.AckBatchWait <= 0 {
		return defaultAckBatchWait
	}
	return config.AckBatchWait
}

func (config *Config) getInternalFlowControlConfig() *internal.FlowControlConfig {
	return &internal.FlowControlConfig{
		TriggerAckBatchDuration: config.resolvedAckBatchWait(),
		StreamAckDeadline:       time.Duration(config.resolvedAckDeadlineSeconds()) * time.Second,
		MaxOutstandingMessages:  config.FlowControlConfig.MaxOutstandingMessages,
		MaxOutstandingBytes:     config.FlowControlConfig.MaxOutstandingBytes,
	}
}

func (config *Config) validate() error {
	if !subscriptionMatcher.MatchString(config.Subscription) {
		return fmt.Errorf("subscription '%s' is not a valid format, use 'projects/<project_id>/subscriptions/<name>'", config.Subscription)
	}
	switch config.Compression {
	case "":
	case "gzip":
	default:
		return fmt.Errorf("compression %v is not supported.  supported compression formats include [gzip]", config.Compression)
	}
	if config.AckDeadlineSeconds != 0 && (config.AckDeadlineSeconds < minAckDeadlineSeconds || config.AckDeadlineSeconds > maxAckDeadlineSeconds) {
		return fmt.Errorf("ack_deadline_seconds %d is out of range, must be between %d and %d", config.AckDeadlineSeconds, minAckDeadlineSeconds, maxAckDeadlineSeconds)
	}
	if sad := config.FlowControlConfig.StreamAckDeadline; sad != 0 && (sad < time.Duration(minAckDeadlineSeconds)*time.Second || sad > time.Duration(maxAckDeadlineSeconds)*time.Second) {
		return fmt.Errorf("flow_control.stream_ack_deadline %s is out of range, must be between %ds and %ds", sad, minAckDeadlineSeconds, maxAckDeadlineSeconds)
	}
	if config.FlowControlConfig.TriggerAckBatchDuration < 0 {
		return fmt.Errorf("flow_control.trigger_ack_batch_duration %s must not be negative", config.FlowControlConfig.TriggerAckBatchDuration)
	}
	if config.AckBatchWait < 0 {
		return fmt.Errorf("ack_batch_wait %s must not be negative", config.AckBatchWait)
	}
	// The ack loop only flushes AckIds once per ack_batch_wait, so it must be safely below the
	// resolved deadline or acks are held until after messages have already expired and been
	// redelivered. Compare against the resolved values so the defaults are covered too.
	deadline := time.Duration(config.resolvedAckDeadlineSeconds()) * time.Second
	if config.resolvedAckBatchWait() >= deadline {
		return fmt.Errorf("ack_batch_wait %s must be less than the ack deadline (%s)", config.resolvedAckBatchWait(), deadline)
	}
	return nil
}
