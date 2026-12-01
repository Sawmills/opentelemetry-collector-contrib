// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package datadogexporter

import (
	"context"
	"net/http"
	"sync"

	ddtelemetry "github.com/DataDog/datadog-agent/pkg/telemetry"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

const authResponseMetricName = "otelcol_exporter_auth_responses"

type authResponseMetrics struct {
	once      sync.Once
	mu        sync.RWMutex
	bridgeSDK bool
	native    map[component.ID]authResponseCounts
}

type authResponseCounts struct {
	unauthorized int64
	forbidden    int64
}

func (m *authResponseMetrics) enable(set exporter.Settings, bridgeSDK bool) {
	m.mu.Lock()
	if bridgeSDK {
		m.bridgeSDK = true
	} else {
		if m.native == nil {
			m.native = make(map[component.ID]authResponseCounts)
		}
		if _, found := m.native[set.ID]; !found {
			m.native[set.ID] = authResponseCounts{}
		}
	}
	m.mu.Unlock()

	// The Agent owns one transaction counter per process.
	m.once.Do(func() {
		provider := set.MeterProvider
		// The callback covers multiple components and signals. The exporter attribute
		// on each observation carries the native component ID.
		if scoped, ok := provider.(interface {
			DropInjectedAttributes(...string) metric.MeterProvider
		}); ok {
			provider = scoped.DropInjectedAttributes("otelcol.component.id", "otelcol.component.kind", "otelcol.signal")
		}
		_, err := provider.Meter("github.com/open-telemetry/opentelemetry-collector-contrib/exporter/datadogexporter").
			Int64ObservableCounter(authResponseMetricName,
				metric.WithDescription("Number of HTTP 401 and 403 responses received by the exporter."),
				metric.WithInt64Callback(m.observe))
		if err != nil {
			set.Logger.Warn("Failed to register Datadog auth response metrics", zap.Error(err))
		}
	})
}

func (m *authResponseMetrics) record(id component.ID, response *http.Response) {
	if response != nil {
		m.recordStatus(id, response.StatusCode)
	}
}

func (m *authResponseMetrics) recordStatus(id component.ID, status int) {
	if m == nil || (status != http.StatusUnauthorized && status != http.StatusForbidden) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	counts := m.native[id]
	if status == http.StatusUnauthorized {
		counts.unauthorized++
	} else {
		counts.forbidden++
	}
	m.native[id] = counts
}

func (m *authResponseMetrics) observe(_ context.Context, observer metric.Int64Observer) error {
	m.mu.RLock()
	for id, counts := range m.native {
		counts.observe(observer, attribute.String("exporter", id.String()))
	}
	bridgeSDK := m.bridgeSDK
	m.mu.RUnlock()

	if !bridgeSDK {
		return nil
	}
	counts, err := sdkAuthResponseCounts()
	if err != nil {
		return err
	}
	counts.observe(observer)
	return nil
}

func (counts authResponseCounts) observe(observer metric.Int64Observer, labels ...attribute.KeyValue) {
	exporterLabels := metric.WithAttributes(labels...)
	observer.Observe(counts.unauthorized, exporterLabels, metric.WithAttributes(attribute.Int("status_code", http.StatusUnauthorized)))
	observer.Observe(counts.forbidden, exporterLabels, metric.WithAttributes(attribute.Int("status_code", http.StatusForbidden)))
}

func sdkAuthResponseCounts() (authResponseCounts, error) {
	families, err := ddtelemetry.GetCompatComponent().Gather(false)
	if err != nil {
		return authResponseCounts{}, err
	}
	var counts authResponseCounts
	for _, family := range families {
		if family.GetName() != "transactions__http_errors" {
			continue
		}
		for _, point := range family.GetMetric() {
			for _, label := range point.GetLabel() {
				if label.GetName() != "code" {
					continue
				}
				switch label.GetValue() {
				case "401":
					counts.unauthorized += int64(point.GetCounter().GetValue())
				case "403":
					counts.forbidden += int64(point.GetCounter().GetValue())
				}
			}
		}
		break
	}
	return counts, nil
}
