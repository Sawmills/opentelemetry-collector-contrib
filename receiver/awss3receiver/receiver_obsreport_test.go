// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package awss3receiver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/awss3receiver/internal/metadata"
)

// CloudWatch metric-stream objects carry many data points per metric. The
// accepted-points counter must count the data points read from S3, not the
// metrics, and not what is left after downstream consumers (SAW-15367).
func Test_receiveBytes_metrics_countsReceivedDataPoints(t *testing.T) {
	dropAllPoints, err := consumer.NewMetrics(func(_ context.Context, md pmetric.Metrics) error {
		md.ResourceMetrics().RemoveIf(func(pmetric.ResourceMetrics) bool { return true })
		return nil
	})
	require.NoError(t, err)

	tests := []struct {
		name     string
		consumer consumer.Metrics
	}{
		{name: "consumer keeps the batch", consumer: new(consumertest.MetricsSink)},
		{name: "consumer drops every point", consumer: dropAllPoints},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			md := pmetric.NewMetrics()
			metrics := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics()
			for name, points := range map[string]int{"CPUUtilization": 3, "NetworkIn": 2} {
				gauge := metrics.AppendEmpty()
				gauge.SetName(name)
				dps := gauge.SetEmptyGauge().DataPoints()
				for i := range points {
					dps.AppendEmpty().SetDoubleValue(float64(i))
				}
			}
			require.Equal(t, 2, md.MetricCount())
			require.Equal(t, 5, md.DataPointCount())
			data, err := (&pmetric.JSONMarshaler{}).MarshalMetrics(md)
			require.NoError(t, err)

			tel := componenttest.NewTelemetry()
			t.Cleanup(func() { require.NoError(t, tel.Shutdown(context.Background())) }) //nolint:usetesting
			settings := receivertest.NewNopSettings(metadata.Type)
			settings.TelemetrySettings = tel.NewTelemetrySettings()
			obsrecv, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
				ReceiverID:             settings.ID,
				Transport:              "s3",
				ReceiverCreateSettings: settings,
			})
			require.NoError(t, err)
			r := &awss3Receiver{
				logger:        zap.NewNop(),
				obsrecv:       obsrecv,
				dataProcessor: &metricsReceiver{consumer: tt.consumer},
			}

			require.NoError(t, r.receiveBytes(t.Context(), "cloudwatch.json", data))

			got, err := tel.GetMetric("otelcol_receiver_accepted_metric_points")
			require.NoError(t, err)
			sum, ok := got.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			var accepted int64
			for _, dp := range sum.DataPoints {
				accepted += dp.Value
			}
			require.Equal(t, int64(5), accepted)
		})
	}
}
