// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package datadogexporter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/featuregate"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/datadogexporter/internal/metadata"
	datadogconfig "github.com/open-telemetry/opentelemetry-collector-contrib/pkg/datadog/config"
)

func TestSerializerAuthResponseMetrics(t *testing.T) {
	var sends atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/series", "/api/v2/series":
			sends.Add(1)
			w.WriteHeader(http.StatusForbidden)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"valid":true}`))
		}
	}))
	t.Cleanup(server.Close)

	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*datadogconfig.Config)
	cfg.API.Key = configopaque.String(strings.Repeat("z", 32))
	cfg.API.FailOnInvalidKey = false
	cfg.Hostname = "auth-response-test"
	cfg.HostMetadata.Enabled = false
	cfg.Metrics.Endpoint = server.URL
	cfg.Traces.Endpoint = server.URL

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	var primary exporter.Metrics
	for _, name := range []string{"serializer", "second-serializer"} {
		set := exportertest.NewNopSettings(metadata.Type)
		set.ID = component.NewIDWithName(metadata.Type, name)
		set.MeterProvider = provider
		exp, err := factory.CreateMetrics(t.Context(), set, cfg)
		require.NoError(t, err)
		require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))
		t.Cleanup(func() { require.NoError(t, exp.Shutdown(context.Background())) })
		if name == "serializer" {
			primary = exp
		}
	}

	ctx := t.Context()
	initial := authResponseCount(t, ctx, reader, "", http.StatusForbidden)
	require.NoError(t, primary.ConsumeMetrics(ctx, authResponseTestPayload()))
	require.Eventually(t, func() bool { return sends.Load() == 1 }, 8*time.Second, 50*time.Millisecond)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Equal(c, initial+1, authResponseCount(c, ctx, reader, "", http.StatusForbidden))
	}, 3*time.Second, 50*time.Millisecond)
}

func TestNativeAuthResponseMetrics(t *testing.T) {
	registry := featuregate.GlobalRegistry()
	gate := metricExportSerializerClientFeatureGate
	original := gate.IsEnabled()
	require.NoError(t, registry.Set(gate.ID(), false))
	t.Cleanup(func() { require.NoError(t, registry.Set(gate.ID(), original)) })

	var sends atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/series" {
			if sends.Add(1) == 1 {
				w.WriteHeader(http.StatusUnauthorized)
			} else {
				w.WriteHeader(http.StatusForbidden)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"valid":true}`))
	}))
	t.Cleanup(server.Close)

	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*datadogconfig.Config)
	cfg.API.Key = configopaque.String(strings.Repeat("z", 32))
	cfg.API.FailOnInvalidKey = false
	cfg.Hostname = "auth-response-test"
	cfg.HostMetadata.Enabled = false
	cfg.Metrics.Endpoint = server.URL
	cfg.Traces.Endpoint = server.URL
	cfg.BackOffConfig.Enabled = true
	cfg.BackOffConfig.InitialInterval = 5 * time.Millisecond
	cfg.BackOffConfig.MaxInterval = 10 * time.Millisecond
	cfg.BackOffConfig.MaxElapsedTime = time.Second

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	ctx := t.Context()
	set := exportertest.NewNopSettings(metadata.Type)
	set.ID = component.NewIDWithName(metadata.Type, "native")
	set.MeterProvider = provider
	exp, err := factory.CreateMetrics(ctx, set, cfg)
	require.NoError(t, err)
	require.NoError(t, exp.Start(ctx, componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, exp.Shutdown(context.Background())) })

	// The native path retries 401 and stops at the subsequent permanent 403.
	_ = exp.ConsumeMetrics(ctx, authResponseTestPayload())
	require.Eventually(t, func() bool { return sends.Load() == 2 }, 5*time.Second, 25*time.Millisecond)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.EqualValues(c, 1, authResponseCount(c, ctx, reader, set.ID.String(), http.StatusUnauthorized))
		require.EqualValues(c, 1, authResponseCount(c, ctx, reader, set.ID.String(), http.StatusForbidden))
	}, 3*time.Second, 25*time.Millisecond)
	require.EqualValues(t, 2, sends.Load())
}

func authResponseTestPayload() pmetric.Metrics {
	md := pmetric.NewMetrics()
	m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	m.SetName("auth_response_test")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	dp.SetIntValue(1)
	return md
}

func authResponseCount(t require.TestingT, ctx context.Context, reader *sdkmetric.ManualReader, exporterID string, code int) int64 {
	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &metrics))
	var value int64
	for _, scope := range metrics.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "otelcol_exporter_auth_responses" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			require.True(t, data.IsMonotonic)
			for _, point := range data.DataPoints {
				status, _ := point.Attributes.Value(attribute.Key("status_code"))
				exporter, _ := point.Attributes.Value(attribute.Key("exporter"))
				if status.AsInt64() == int64(code) && exporter.AsString() == exporterID {
					value += point.Value
				}
			}
		}
	}
	return value
}
