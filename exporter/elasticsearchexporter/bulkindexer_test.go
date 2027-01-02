// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package elasticsearchexporter

import (
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/elastic/go-docappender/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/client"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/elasticsearchexporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/elasticsearchexporter/internal/metadatatest"
)

var defaultRoundTripFunc = func(*http.Request) (*http.Response, error) {
	return &http.Response{
		Body: io.NopCloser(strings.NewReader("{}")),
	}, nil
}

type mockTransport struct {
	RoundTripFunc func(*http.Request) (*http.Response, error)
}

func (t *mockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.RoundTripFunc == nil {
		return defaultRoundTripFunc(req)
	}
	return t.RoundTripFunc(req)
}

type fakeElasticTransport struct {
	request *http.Request
}

func (t *fakeElasticTransport) Perform(req *http.Request) (*http.Response, error) {
	t.request = req
	return &http.Response{
		Body:       io.NopCloser(strings.NewReader("{}")),
		StatusCode: http.StatusOK,
	}, nil
}

const successResp = `{
  "took": 30,
  "errors": false,
  "items": [
    {
      "create": {
        "_index": "foo",
        "status": 201
      }
    }
  ]
}`

func TestSyncBulkIndexer(t *testing.T) {
	tests := []struct {
		name         string
		responseBody string
		wantMessage  string
		wantFields   []zap.Field
	}{
		{
			name:         "success",
			responseBody: successResp,
		},
		{
			name:         "document_error_with_metadata",
			responseBody: `{"items":[{"create":{"_index":"foo","status":400,"error":{"type":"version_conflict_engine_exception","reason":"document already exists"}}}]}`,
			wantMessage:  "failed to index document",
			wantFields:   []zap.Field{zap.Strings("x-test", []string{"test"})},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var reqCnt atomic.Int64
			cfg := Config{
				QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{
					NumConsumers: 1,
				}),
				MetadataKeys: []string{"x-test"},
			}
			esClient, err := elastictransport.New(elastictransport.Config{
				URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
				Transport: &mockTransport{
					RoundTripFunc: func(r *http.Request) (*http.Response, error) {
						if r.URL.Path == "/_bulk" {
							reqCnt.Add(1)
						}
						return &http.Response{
							Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
							Body:       io.NopCloser(strings.NewReader(tt.responseBody)),
							StatusCode: http.StatusOK,
						}, nil
					},
				},
			})
			require.NoError(t, err)

			ct := componenttest.NewTelemetry()
			tb, err := metadata.NewTelemetryBuilder(
				metadatatest.NewSettings(ct).TelemetrySettings,
			)
			require.NoError(t, err)

			core, observed := observer.New(zap.NewAtomicLevelAt(zapcore.DebugLevel))
			bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.New(core), nil, "")

			info := client.Info{Metadata: client.NewMetadata(map[string][]string{"x-test": {"test"}})}
			ctx := client.NewContext(t.Context(), info)
			session := bi.StartSession(ctx)
			assert.NoError(t, session.Add(ctx, "foo", "", "", strings.NewReader(`{"foo": "bar"}`), nil, docappender.ActionCreate, 0))
			assert.Equal(t, int64(0), reqCnt.Load()) // requests will not flush unless flush is called explicitly
			assert.NoError(t, session.Flush(ctx))
			assert.Equal(t, int64(1), reqCnt.Load())
			session.End()
			assert.NoError(t, bi.Close(ctx))

			metadatatest.AssertEqualElasticsearchBulkRequestsCount(t, ct, []metricdata.DataPoint[int64]{
				{
					Value: 1,
					Attributes: attribute.NewSet(
						attribute.String("outcome", "success"), // bulk request itself is successful
						attribute.StringSlice("x-test", []string{"test"}),
						attribute.Int("http.response.status_code", http.StatusOK),
					),
				},
			}, metricdatatest.IgnoreTimestamp())
			metadatatest.AssertEqualElasticsearchDocsReceived(t, ct, []metricdata.DataPoint[int64]{
				{
					Value: 1,
					Attributes: attribute.NewSet(
						attribute.StringSlice("x-test", []string{"test"}),
					),
				},
			}, metricdatatest.IgnoreTimestamp())

			// For failure cases, verify error.type attribute is present
			attrs := []attribute.KeyValue{
				attribute.StringSlice("x-test", []string{"test"}),
				attribute.String("outcome", "success"),
				attribute.Int("http.response.status_code", http.StatusOK),
			}
			if tt.wantMessage != "" {
				attrs = []attribute.KeyValue{
					attribute.StringSlice("x-test", []string{"test"}),
					attribute.String("outcome", "failed_client"),
					attribute.Int("http.response.status_code", http.StatusBadRequest),
					attribute.String("error.type", "version_conflict_engine_exception"),
				}
			}
			metadatatest.AssertEqualElasticsearchDocsProcessed(t, ct, []metricdata.DataPoint[int64]{
				{
					Value:      1,
					Attributes: attribute.NewSet(attrs...),
				},
			}, metricdatatest.IgnoreTimestamp())
			metadatatest.AssertEqualElasticsearchFlushedBytes(t, ct, []metricdata.DataPoint[int64]{
				{
					Value: 43, // hard-coding the flush bytes since the input is fixed
					Attributes: attribute.NewSet(
						attribute.StringSlice("x-test", []string{"test"}),
					),
				},
			}, metricdatatest.IgnoreTimestamp())
			metadatatest.AssertEqualElasticsearchFlushedUncompressedBytes(t, ct, []metricdata.DataPoint[int64]{
				{
					Value: 43, // hard-coding the flush bytes since the input is fixed
					Attributes: attribute.NewSet(
						attribute.StringSlice("x-test", []string{"test"}),
					),
				},
			}, metricdatatest.IgnoreTimestamp())

			// Assert logs
			if tt.wantMessage != "" {
				messages := observed.FilterMessage(tt.wantMessage)
				require.Equal(t, 1, messages.Len(), "message not found; observed.All()=%v", observed.All())
				for _, wantField := range tt.wantFields {
					assert.Equal(t, 1, messages.FilterField(wantField).Len(), "message with field not found; observed.All()=%v", observed.All())
				}
			}
		})
	}
}

func TestSyncBulkIndexerFailedDocumentsByExporter(t *testing.T) {
	const failedMetric = "otelcol.elasticsearch.docs.failed"

	tests := []struct {
		name          string
		exporterID    string
		responseBody  string
		responseCode  int
		docs          int
		retryOnStatus []int
		maxRetries    int
		wantAttempts  int64
		wantFailures  int64
		wantFlushErr  bool
	}{
		{
			name:         "success exposes zero",
			exporterID:   "elasticsearch/bigid",
			responseBody: successResp,
			responseCode: http.StatusOK,
		},
		{
			name:         "partial item rejection",
			exporterID:   "elasticsearch/bigid",
			responseBody: `{"errors":true,"items":[{"create":{"_index":"foo","status":201}},{"create":{"_index":"foo","status":400,"error":{"type":"mapper_parsing_exception","reason":"bad field"}}}]}`,
			responseCode: http.StatusOK,
			docs:         2,
			wantFailures: 1,
		},
		{
			name:          "retryable backend failure",
			exporterID:    "elasticsearch/blackhawk",
			responseBody:  `{}`,
			responseCode:  http.StatusServiceUnavailable,
			docs:          2,
			retryOnStatus: []int{http.StatusServiceUnavailable},
			maxRetries:    2,
			wantAttempts:  3,
			wantFailures:  2,
			wantFlushErr:  true,
		},
		{
			name:         "partial response decoding failure",
			exporterID:   "elasticsearch/bigid",
			responseBody: `{"errors":false,"items":[{"create":{"_index":"foo","status":201}},`,
			responseCode: http.StatusOK,
			docs:         2,
			wantFailures: 1,
			wantFlushErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{NumConsumers: 1})}
			var requestCount atomic.Int64
			esClient, err := elastictransport.New(elastictransport.Config{
				URLs:          []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
				RetryOnStatus: tt.retryOnStatus,
				MaxRetries:    tt.maxRetries,
				DisableRetry:  tt.maxRetries == 0,
				Transport: &mockTransport{RoundTripFunc: func(*http.Request) (*http.Response, error) {
					requestCount.Add(1)
					return &http.Response{
						Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
						Body:       io.NopCloser(strings.NewReader(tt.responseBody)),
						StatusCode: tt.responseCode,
					}, nil
				}},
			})
			require.NoError(t, err)

			ct := componenttest.NewTelemetry()
			tb, err := metadata.NewTelemetryBuilder(metadatatest.NewSettings(ct).TelemetrySettings)
			require.NoError(t, err)
			bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.NewNop(), nil, tt.exporterID)
			ctx := t.Context()
			session := bi.StartSession(ctx)
			for range max(tt.docs, 1) {
				require.NoError(t, session.Add(ctx, "foo", "", "", strings.NewReader(`{"foo":"bar"}`), nil, docappender.ActionCreate, 0))
			}
			flushErr := session.Flush(ctx)
			if tt.wantFlushErr {
				require.Error(t, flushErr)
			} else {
				require.NoError(t, flushErr)
			}
			if tt.wantAttempts != 0 {
				require.Equal(t, tt.wantAttempts, requestCount.Load())
			}
			session.End()

			metric, err := ct.GetMetric(failedMetric)
			require.NoError(t, err)
			sum := metric.Data.(metricdata.Sum[int64])
			require.Len(t, sum.DataPoints, 1)
			dp := sum.DataPoints[0]
			require.Equal(t, tt.wantFailures, dp.Value)
			require.Equal(t, attribute.String("exporter", tt.exporterID), dp.Attributes.ToSlice()[0])

			time.Sleep(10 * time.Millisecond)
			quietMetric, err := ct.GetMetric(failedMetric)
			require.NoError(t, err)
			quietDataPoint := quietMetric.Data.(metricdata.Sum[int64]).DataPoints[0]
			require.Equal(t, dp.Value, quietDataPoint.Value)
			require.Equal(t, dp.Attributes, quietDataPoint.Attributes)
		})
	}
}

func TestSyncBulkIndexerFailedDocumentsKeepExporterSeriesIsolated(t *testing.T) {
	ct := componenttest.NewTelemetry()
	cfg := Config{QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{NumConsumers: 1})}

	newClient := func(response string) elastictransport.Interface {
		client, err := elastictransport.New(elastictransport.Config{
			URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
			Transport: &mockTransport{RoundTripFunc: func(*http.Request) (*http.Response, error) {
				return &http.Response{
					Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
					Body:       io.NopCloser(strings.NewReader(response)),
					StatusCode: http.StatusOK,
				}, nil
			}},
		})
		require.NoError(t, err)
		return client
	}

	for _, test := range []struct {
		exporterID string
		response   string
		want       int64
	}{
		{exporterID: "elasticsearch/bigid", response: successResp, want: 0},
		{exporterID: "elasticsearch/blackhawk", response: `{"errors":true,"items":[{"create":{"_index":"foo","status":400,"error":{"type":"mapper_parsing_exception"}}}]}`, want: 1},
	} {
		tb, err := metadata.NewTelemetryBuilder(metadatatest.NewSettings(ct).TelemetrySettings)
		require.NoError(t, err)
		bi := newSyncBulkIndexer(newClient(test.response), &cfg, false, tb, zap.NewNop(), nil, test.exporterID)
		session := bi.StartSession(t.Context())
		require.NoError(t, session.Add(t.Context(), "foo", "", "", strings.NewReader(`{"foo":"bar"}`), nil, docappender.ActionCreate, 0))
		require.NoError(t, session.Flush(t.Context()))
		session.End()
	}

	metric, err := ct.GetMetric("otelcol.elasticsearch.docs.failed")
	require.NoError(t, err)
	dataPoints := metric.Data.(metricdata.Sum[int64]).DataPoints
	require.Len(t, dataPoints, 2)
	for _, dataPoint := range dataPoints {
		exporterID, ok := dataPoint.Attributes.Value("exporter")
		require.True(t, ok)
		if exporterID.AsString() == "elasticsearch/bigid" {
			require.Equal(t, int64(0), dataPoint.Value)
		} else {
			require.Equal(t, int64(1), dataPoint.Value)
		}
	}
}

func TestSyncBulkIndexerRequestRetriesMetric(t *testing.T) {
	tests := []struct {
		name               string
		retryOnStatus      []int
		responseStatusCode int
		docsCount          int
		retryCount         int
	}{
		{
			name:               "retry_on_429_should_increment_retried_count",
			retryOnStatus:      []int{429},
			responseStatusCode: http.StatusTooManyRequests,
			docsCount:          3,
			retryCount:         6,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var reqCnt atomic.Int64
			cfg := Config{
				QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{
					NumConsumers: 1,
				}),
				MetadataKeys: []string{"x-test"},
				Retry: RetrySettings{
					Enabled:       true,
					RetryOnStatus: tt.retryOnStatus,
					MaxRetries:    tt.retryCount,
				},
			}

			esClient, err := elastictransport.New(elastictransport.Config{
				EnableMetrics: true,
				URLs:          []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
				RetryOnStatus: cfg.Retry.RetryOnStatus,
				MaxRetries:    cfg.Retry.MaxRetries,
				DisableRetry:  !cfg.Retry.Enabled,
				Interceptors: []elastictransport.InterceptorFunc{
					countRetriesInterceptor(),
				},
				Transport: &mockTransport{
					RoundTripFunc: func(r *http.Request) (*http.Response, error) {
						if r.URL.Path == "/_bulk" {
							reqCnt.Add(1)

							if reqCnt.Load() <= int64(tt.retryCount) {
								return &http.Response{
									Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
									Body:       io.NopCloser(strings.NewReader("{}")),
									StatusCode: tt.responseStatusCode,
								}, nil
							}
						}

						return &http.Response{
							Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
							Body:       io.NopCloser(strings.NewReader(successResp)),
							StatusCode: http.StatusOK,
						}, nil
					},
				},
			})
			require.NoError(t, err)

			expectedRequestCount := int64(tt.retryCount + 1) // retry attempts + success

			ct := componenttest.NewTelemetry()
			tb, err := metadata.NewTelemetryBuilder(
				metadatatest.NewSettings(ct).TelemetrySettings,
			)
			require.NoError(t, err)

			core, _ := observer.New(zap.NewAtomicLevelAt(zapcore.DebugLevel))
			bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.New(core), nil, "")

			info := client.Info{Metadata: client.NewMetadata(map[string][]string{"x-test": {"test"}})}
			ctx := client.NewContext(t.Context(), info)
			session := bi.StartSession(ctx)

			// Add multiple documents to test batch retry count
			for i := 0; i < tt.docsCount; i++ {
				assert.NoError(t, session.Add(ctx, "foo", "", "", strings.NewReader(`{"foo": "bar"}`), nil, docappender.ActionCreate, 0))
			}

			assert.Equal(t, int64(0), reqCnt.Load()) // requests will not flush unless flush is called explicitly
			assert.NoError(t, session.Flush(ctx))    // After retries, flush should succeed
			assert.Equal(t, expectedRequestCount, reqCnt.Load())
			session.End()
			assert.NoError(t, bi.Close(ctx))

			// Assert elasticsearch docs retried metric
			metadatatest.AssertEqualElasticsearchDocsRetriedHTTPRequest(t, ct, []metricdata.DataPoint[int64]{
				{
					Value: int64(tt.retryCount * tt.docsCount), // all docs in the batch are retried for each retry attempt
					Attributes: attribute.NewSet(
						attribute.StringSlice("x-test", []string{"test"}),
					),
				},
			}, metricdatatest.IgnoreTimestamp())
		})
	}
}

func TestSyncBulkIndexerFlushErrorPermanence(t *testing.T) {
	tests := []struct {
		name               string
		responseStatusCode int
		retryOnStatus      []int
		wantPermanent      bool
	}{
		{
			name:               "non-retryable status is permanent",
			responseStatusCode: http.StatusUnauthorized,
			retryOnStatus:      []int{http.StatusTooManyRequests},
			wantPermanent:      true,
		},
		{
			name:               "retryable status is not permanent",
			responseStatusCode: http.StatusTooManyRequests,
			retryOnStatus:      []int{http.StatusTooManyRequests},
			wantPermanent:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{
				QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{NumConsumers: 1}),
				Retry: RetrySettings{
					Enabled:       false,
					RetryOnStatus: tt.retryOnStatus,
				},
			}

			esClient, err := elastictransport.New(elastictransport.Config{
				URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
				Transport: &mockTransport{RoundTripFunc: func(*http.Request) (*http.Response, error) {
					return &http.Response{
						Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
						Body:       io.NopCloser(strings.NewReader(`{"error":"boom"}`)),
						StatusCode: tt.responseStatusCode,
					}, nil
				}},
			})
			require.NoError(t, err)

			ct := componenttest.NewTelemetry()
			tb, err := metadata.NewTelemetryBuilder(
				metadatatest.NewSettings(ct).TelemetrySettings,
			)
			require.NoError(t, err)

			bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.NewNop(), nil, "")

			session := bi.StartSession(t.Context())
			require.NoError(t, session.Add(t.Context(), "foo", "", "", strings.NewReader(`{"foo":"bar"}`), nil, docappender.ActionCreate, 0))

			err = session.Flush(t.Context())
			require.Error(t, err)
			assert.Equal(t, tt.wantPermanent, consumererror.IsPermanent(err))

			var flushErr docappender.ErrorFlushFailed
			assert.ErrorAs(t, err, &flushErr)

			session.End()
			assert.NoError(t, bi.Close(t.Context()))
		})
	}
}

func TestBulkIndexerLogsStatusCode(t *testing.T) {
	responseBody := `{"errors": true, "items":[
		{"create":{"_index":"foo-200","status":200}},
		{"create":{"_index":"foo-400","status":400,"error":{"type":"error_400","reason":"status 400"}}},
		{"create":{"_index":"foo-401","status":401,"error":{"type":"error_401","reason":"status 401"}}},
		{"create":{"_index":"foo-429","status":429,"error":{"type":"error_429","reason":"status 429"}}},
		{"create":{"_index":"foo-500","status":500,"error":{"type":"error_500","reason":"status 500"}}}
	]}`
	statuses := []int{400, 401, 429, 500}

	cfg := Config{
		QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{
			NumConsumers: 1,
		}),
	}
	esClient, err := elastictransport.New(elastictransport.Config{
		URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
		Transport: &mockTransport{
			RoundTripFunc: func(*http.Request) (*http.Response, error) {
				return &http.Response{
					Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
					Body:       io.NopCloser(strings.NewReader(responseBody)),
					StatusCode: http.StatusOK,
				}, nil
			},
		},
	})
	require.NoError(t, err)

	ct := componenttest.NewTelemetry()
	tb, err := metadata.NewTelemetryBuilder(
		metadatatest.NewSettings(ct).TelemetrySettings,
	)
	require.NoError(t, err)

	core, observed := observer.New(zap.NewAtomicLevelAt(zapcore.DebugLevel))
	bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.New(core), nil, "")

	ctx := t.Context()
	session := bi.StartSession(ctx)
	// Add initial document to ensure we have at least one document to process.
	require.NoError(t, session.Add(ctx, "foo", "", "", strings.NewReader(`{"foo": "bar"}`), nil, docappender.ActionCreate, 0))
	for range statuses {
		require.NoError(t, session.Add(ctx, "foo", "", "", strings.NewReader(`{"foo": "bar"}`), nil, docappender.ActionCreate, 0))
	}
	require.NoError(t, session.Flush(ctx))
	session.End()
	assert.NoError(t, bi.Close(ctx))

	messages := observed.FilterMessage("failed to index document").FilterFieldKey("http.response.status_code")
	require.Equal(t, len(statuses), messages.Len(), "message not found; observed.All()=%v", observed.All())
	for i, status := range statuses {
		if i >= messages.Len() {
			t.Errorf("expected at least %d log messages, got %d", i+1, messages.Len())
			continue
		}
		msg := messages.All()[i]
		statusCode, ok := msg.ContextMap()["http.response.status_code"]
		if !ok {
			t.Errorf("http.response.status_code missing in log at index %d; msg: %+v", i, msg.ContextMap())
			continue
		}
		assert.Equal(t, int64(status), statusCode, "http.response.status_code does not match at index %d; msg: %s", i, msg.Message)
	}
}

func TestBulkIndexerLogsFailedDocsInputWithoutDebugLevel(t *testing.T) {
	responseBody := `{"errors": true, "items":[
		{"create":{"_index":"logs-bhn-default","status":400,"error":{"type":"mapper_parsing_exception","reason":"failed to parse field [http.response.status_code] of type [long] in document with id 'abc'"}}}
	]}`

	cfg := Config{
		QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{
			NumConsumers: 1,
		}),
		TelemetrySettings: TelemetrySettings{
			LogFailedDocsInput:          true,
			LogFailedDocsInputRateLimit: time.Second,
			PreserveErrorReason:         true,
		},
	}
	esClient, err := elastictransport.New(elastictransport.Config{
		URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
		Transport: &mockTransport{
			RoundTripFunc: func(*http.Request) (*http.Response, error) {
				return &http.Response{
					Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
					Body:       io.NopCloser(strings.NewReader(responseBody)),
					StatusCode: http.StatusOK,
				}, nil
			},
		},
	})
	require.NoError(t, err)

	ct := componenttest.NewTelemetry()
	tb, err := metadata.NewTelemetryBuilder(
		metadatatest.NewSettings(ct).TelemetrySettings,
	)
	require.NoError(t, err)

	core, observed := observer.New(zap.NewAtomicLevelAt(zapcore.InfoLevel))
	bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.New(core), nil, "")

	ctx := t.Context()
	session := bi.StartSession(ctx)
	require.NoError(t, session.Add(ctx, "logs-bhn-default", "", "", strings.NewReader(`{"http.response.status_code":"not-a-number"}`), nil, docappender.ActionCreate, 0))
	require.NoError(t, session.Flush(ctx))
	session.End()
	assert.NoError(t, bi.Close(ctx))

	inputLogs := observed.FilterMessage("failed to index document; sampled input")
	require.Equal(t, 1, inputLogs.Len(), "input log not found; observed.All()=%v", observed.All())
	contextMap := inputLogs.All()[0].ContextMap()
	assert.Contains(t, contextMap["input"], `"http.response.status_code":"not-a-number"`)
	assert.NotEmpty(t, contextMap["document.hash"])
	assert.Equal(t, "http.response.status_code", contextMap["error.field"])
	assert.Equal(t, "long", contextMap["error.expected_type"])
}

func TestBulkIndexerSamplesFailedDocsInputByIndex(t *testing.T) {
	responseBody := `{"errors": true, "items":[
		{"create":{"_index":"logs-a","status":400,"error":{"type":"mapper_parsing_exception","reason":"failed to parse field [status] of type [long]"}}},
		{"create":{"_index":"logs-b","status":400,"error":{"type":"mapper_parsing_exception","reason":"failed to parse field [status] of type [long]"}}},
		{"create":{"_index":"logs-a","status":400,"error":{"type":"mapper_parsing_exception","reason":"failed to parse field [status] of type [long]"}}}
	]}`

	cfg := Config{
		QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{
			NumConsumers: 1,
		}),
		TelemetrySettings: TelemetrySettings{
			LogFailedDocsInput:          true,
			LogFailedDocsInputRateLimit: time.Hour,
			PreserveErrorReason:         true,
		},
	}
	esClient, err := elastictransport.New(elastictransport.Config{
		URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
		Transport: &mockTransport{
			RoundTripFunc: func(*http.Request) (*http.Response, error) {
				return &http.Response{
					Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
					Body:       io.NopCloser(strings.NewReader(responseBody)),
					StatusCode: http.StatusOK,
				}, nil
			},
		},
	})
	require.NoError(t, err)

	ct := componenttest.NewTelemetry()
	tb, err := metadata.NewTelemetryBuilder(
		metadatatest.NewSettings(ct).TelemetrySettings,
	)
	require.NoError(t, err)

	core, observed := observer.New(zap.NewAtomicLevelAt(zapcore.InfoLevel))
	bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.New(core), nil, "")

	ctx := t.Context()
	session := bi.StartSession(ctx)
	for range 3 {
		require.NoError(t, session.Add(ctx, "logs-a", "", "", strings.NewReader(`{"status":"bad"}`), nil, docappender.ActionCreate, 0))
	}
	require.NoError(t, session.Flush(ctx))
	session.End()
	assert.NoError(t, bi.Close(ctx))

	inputLogs := observed.FilterMessage("failed to index document; sampled input")
	require.Equal(t, 2, inputLogs.Len(), "expected one sampled input per index; observed.All()=%v", observed.All())
	assert.Equal(t, 1, inputLogs.FilterField(zap.String("index", "logs-a")).Len())
	assert.Equal(t, 1, inputLogs.FilterField(zap.String("index", "logs-b")).Len())

	failureLogs := observed.FilterMessage("failed to index document")
	require.Equal(t, 3, failureLogs.Len(), "expected all failures to keep normal error logs; observed.All()=%v", observed.All())
	for _, entry := range failureLogs.All() {
		var indexFields int
		for _, field := range entry.Context {
			if field.Key == "index" {
				indexFields++
			}
		}
		assert.Equal(t, 1, indexFields, "failed-doc fields should not accumulate between log entries")
	}
}

func TestBulkIndexerFailedDocLogFieldsDoNotAccumulate(t *testing.T) {
	responseBody := `{"errors": true, "items":[
		{"create":{"_index":"foo-1","status":400,"error":{"type":"error_1","reason":"reason 1"}}},
		{"create":{"_index":"foo-2","status":400,"error":{"type":"error_2","reason":"reason 2"}}},
		{"create":{"_index":"foo-3","status":400,"error":{"type":"error_3","reason":"reason 3"}}}
	]}`
	bodies := []string{`{"doc":1}`, `{"doc":2}`, `{"doc":3}`}

	cfg := Config{
		QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{
			NumConsumers: 1,
		}),
	}
	cfg.TelemetrySettings.LogFailedDocsInput = true
	cfg.TelemetrySettings.LogFailedDocsInputRateLimit = 0 // disable rate limiting
	esClient, err := elastictransport.New(elastictransport.Config{
		URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
		Transport: &mockTransport{
			RoundTripFunc: func(*http.Request) (*http.Response, error) {
				return &http.Response{
					Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
					Body:       io.NopCloser(strings.NewReader(responseBody)),
					StatusCode: http.StatusOK,
				}, nil
			},
		},
	})
	require.NoError(t, err)

	ct := componenttest.NewTelemetry()
	tb, err := metadata.NewTelemetryBuilder(
		metadatatest.NewSettings(ct).TelemetrySettings,
	)
	require.NoError(t, err)

	core, observed := observer.New(zap.NewAtomicLevelAt(zapcore.DebugLevel))
	bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.New(core), nil, "")

	ctx := t.Context()
	session := bi.StartSession(ctx)
	for _, b := range bodies {
		require.NoError(t, session.Add(ctx, "foo", "", "", strings.NewReader(b), nil, docappender.ActionCreate, 0))
	}
	require.NoError(t, session.Flush(ctx))
	session.End()
	assert.NoError(t, bi.Close(ctx))

	countKey := func(entry observer.LoggedEntry, key string) (n int, val any) {
		for _, f := range entry.Context {
			if f.Key == key {
				n++
				val = f.String
			}
		}
		return n, val
	}

	errs := observed.FilterMessage("failed to index document").All()
	require.Len(t, errs, len(bodies), "observed.All()=%v", observed.All())
	// Sawmills logs sampled input at ERROR level instead of the upstream DEBUG message.
	debugs := observed.FilterMessage("failed to index document; sampled input").All()
	require.Len(t, debugs, len(bodies), "observed.All()=%v", observed.All())

	for i, entry := range errs {
		n, val := countKey(entry, "index")
		assert.Equal(t, 1, n, "ERROR log %d: index field count", i)
		assert.Equal(t, fmt.Sprintf("foo-%d", i+1), val, "ERROR log %d: index value", i)
		n, _ = countKey(entry, "input")
		assert.Equal(t, 0, n, "ERROR log %d must not contain input", i)
	}
	for i, entry := range debugs {
		n, val := countKey(entry, "index")
		assert.Equal(t, 1, n, "sampled input log %d: index field count", i)
		assert.Equal(t, fmt.Sprintf("foo-%d", i+1), val, "sampled input log %d: index value", i)
		n, val = countKey(entry, "input")
		assert.Equal(t, 1, n, "sampled input log %d: input field count", i)
		// input is the action line plus the document body.
		assert.Equal(t, "{\"create\":{\"_index\":\"foo\"}}\n"+bodies[i]+"\n", val, "sampled input log %d: input value", i)
	}
}

func TestQueryParamsParsedFromEndpoints(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoints = []string{"http://localhost:9200?pipeline=test-pipeline&pretty=false&require_data_stream=true"}

	client, err := newElasticsearchClient(t.Context(), cfg, componenttest.NewNopHost(), componenttest.NewTelemetry().NewTelemetrySettings(), "")
	require.NoError(t, err)

	bi := bulkIndexerConfig(client, cfg, true, zaptest.NewLogger(t))
	require.Equal(t, map[string][]string{
		"pipeline":            {"test-pipeline"},
		"pretty":              {"false"},
		"require_data_stream": {"true"},
	}, bi.QueryParams)
}

func TestBulkIndexerIncludeSourceOnError(t *testing.T) {
	falsePtr := func() *bool {
		v := false
		return &v
	}
	truePtr := func() *bool {
		v := true
		return &v
	}

	tests := []struct {
		name       string
		cfg        func(*Config)
		wantValue  docappender.Value
		wantStrip  bool
		wantClient any
	}{
		{
			name:       "default preserves reason for opensearch compatibility",
			wantValue:  docappender.False,
			wantStrip:  true,
			wantClient: stripIncludeSourceOnErrorTransport{},
		},
		{
			name: "disabled leaves docappender default behavior",
			cfg: func(cfg *Config) {
				cfg.TelemetrySettings.PreserveErrorReason = false
			},
			wantValue: docappender.Unset,
		},
		{
			name: "explicit include source false keeps upstream request parameter",
			cfg: func(cfg *Config) {
				cfg.IncludeSourceOnError = falsePtr()
			},
			wantValue: docappender.False,
		},
		{
			name: "explicit include source true keeps upstream request parameter",
			cfg: func(cfg *Config) {
				cfg.IncludeSourceOnError = truePtr()
			},
			wantValue: docappender.True,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			if tt.cfg != nil {
				tt.cfg(cfg)
			}

			assert.Equal(t, tt.wantValue, bulkIndexerIncludeSourceOnError(cfg))
			client := bulkIndexerClient(&fakeElasticTransport{}, cfg)
			if tt.wantStrip {
				assert.IsType(t, tt.wantClient, client)
			} else {
				assert.IsType(t, &fakeElasticTransport{}, client)
			}
		})
	}
}

func TestStripIncludeSourceOnErrorTransport(t *testing.T) {
	next := &fakeElasticTransport{}
	transport := stripIncludeSourceOnErrorTransport{next: next}
	req := httptest.NewRequest(http.MethodPost, "http://localhost:9200/_bulk?include_source_on_error=false&filter_path=items.*.error&pipeline=test", http.NoBody)

	resp, err := transport.Perform(req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	q := next.request.URL.Query()
	_, ok := q["include_source_on_error"]
	assert.False(t, ok)
	assert.Equal(t, []string{"items.*.error"}, q["filter_path"])
	assert.Equal(t, []string{"test"}, q["pipeline"])
}

func TestBulkIndexerConfigRetryOnDocumentStatus(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoints = []string{"http://localhost:9200"}
	cfg.Retry.RetryOnStatus = []int{http.StatusTooManyRequests}
	cfg.Retry.RetryOnDocumentStatus = []int{http.StatusTeapot}

	client, err := newElasticsearchClient(t.Context(), cfg, componenttest.NewNopHost(), componenttest.NewTelemetry().NewTelemetrySettings(), "")
	require.NoError(t, err)

	bi := bulkIndexerConfig(client, cfg, false, zaptest.NewLogger(t))
	assert.Equal(t, []int{http.StatusTeapot}, bi.RetryOnDocumentStatus)
}

func TestNewBulkIndexer(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoints = []string{"http://localhost:9200"}

	client, err := newElasticsearchClient(t.Context(), cfg, componenttest.NewNopHost(), componenttest.NewTelemetry().NewTelemetrySettings(), "")
	require.NoError(t, err)

	bi := newBulkIndexer(client, cfg, true, nil, nil, nil, "", nil, nil)
	t.Cleanup(func() { bi.Close(t.Context()) })
}

func TestRequireDataStreamForSignalMappingMode(t *testing.T) {
	boolPtr := func(v bool) *bool {
		return &v
	}

	tests := []struct {
		name string
		cfg  func(*Config)
		want map[MappingMode]bool
	}{
		{
			name: "default",
			want: map[MappingMode]bool{
				MappingNone:    false,
				MappingECS:     true,
				MappingOTel:    true,
				MappingRaw:     false,
				MappingBodyMap: false,
			},
		},
		{
			name: "explicit false",
			cfg: func(cfg *Config) {
				cfg.Mapping.RequireDataStream = boolPtr(false)
			},
			want: map[MappingMode]bool{
				MappingNone:    false,
				MappingECS:     false,
				MappingOTel:    false,
				MappingRaw:     false,
				MappingBodyMap: false,
			},
		},
		{
			name: "explicit true",
			cfg: func(cfg *Config) {
				cfg.Mapping.RequireDataStream = boolPtr(true)
			},
			want: map[MappingMode]bool{
				MappingNone:    true,
				MappingECS:     true,
				MappingOTel:    true,
				MappingRaw:     true,
				MappingBodyMap: true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			if tt.cfg != nil {
				tt.cfg(cfg)
			}

			for mode, want := range tt.want {
				assert.Equal(t, want, requireDataStreamForSignalMappingMode(cfg, mode), mode.String())
			}
		})
	}
}

func TestBulkResponseFilterPath(t *testing.T) {
	tests := []struct {
		name                   string
		bulkResponseFilterPath string
		wantFilterPath         string
	}{
		{
			name:                   "default filter_path when not set",
			bulkResponseFilterPath: "",
			wantFilterPath:         docappender.DefaultFilterPath,
		},
		{
			name:                   "custom filter_path when set",
			bulkResponseFilterPath: "items.*.status,items.*.error",
			wantFilterPath:         "items.*.status,items.*.error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			cfg.Endpoints = []string{"http://localhost:9200"}
			cfg.BulkResponseFilterPath = tt.bulkResponseFilterPath

			client, err := newElasticsearchClient(t.Context(), cfg, componenttest.NewNopHost(), componenttest.NewTelemetry().NewTelemetrySettings(), "")
			require.NoError(t, err)

			// Verify the FilterPath is correctly set in the BulkIndexerConfig.
			bi := bulkIndexerConfig(client, cfg, false, zaptest.NewLogger(t))
			require.Equal(t, tt.bulkResponseFilterPath, bi.FilterPath)

			// Verify the filter_path query param is sent correctly in the HTTP request.
			var gotFilterPath string
			esClient, err := elastictransport.New(elastictransport.Config{
				URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
				Transport: &mockTransport{
					RoundTripFunc: func(r *http.Request) (*http.Response, error) {
						if r.URL.Path == "/_bulk" {
							gotFilterPath = r.URL.Query().Get("filter_path")
						}
						return &http.Response{
							Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
							Body:       io.NopCloser(strings.NewReader(successResp)),
							StatusCode: http.StatusOK,
						}, nil
					},
				},
			})
			require.NoError(t, err)

			ct := componenttest.NewTelemetry()
			tb, err := metadata.NewTelemetryBuilder(metadatatest.NewSettings(ct).TelemetrySettings)
			require.NoError(t, err)

			syncBI := newSyncBulkIndexer(esClient, cfg, false, tb, zaptest.NewLogger(t), nil, "")
			ctx := t.Context()
			session := syncBI.StartSession(ctx)
			require.NoError(t, session.Add(ctx, "foo", "", "", strings.NewReader(`{"foo": "bar"}`), nil, docappender.ActionCreate, 0))
			require.NoError(t, session.Flush(ctx))
			session.End()
			require.NoError(t, syncBI.Close(ctx))

			assert.Equal(t, tt.wantFilterPath, gotFilterPath)
		})
	}
}

func TestGetErrorHint(t *testing.T) {
	tests := []struct {
		name      string
		mode      MappingMode
		index     string
		errorType string
		want      string
	}{
		{
			name:      "version_conflict_engine_exception with .ds-metrics- prefix",
			mode:      MappingNone,
			index:     ".ds-metrics-foo",
			errorType: "version_conflict_engine_exception",
			want:      errorHintKnownIssues,
		},
		{
			name:      "illegal_argument_exception in OTel mode",
			mode:      MappingOTel,
			index:     "logs-generic.otel-default",
			errorType: "illegal_argument_exception",
			want:      errorHintOTelMappingMode,
		},
		{
			name:      "other error type in OTel mode",
			mode:      MappingOTel,
			index:     "logs-generic.otel-default",
			errorType: "mapper_parsing_exception",
			want:      "",
		},
		{
			name:      "version_conflict_engine_exception without .ds-metrics- prefix",
			mode:      MappingNone,
			index:     "logs-foo",
			errorType: "version_conflict_engine_exception",
			want:      "",
		},
		{
			name:      "empty index and error type",
			mode:      MappingNone,
			index:     "",
			errorType: "",
			want:      "",
		},
		{
			name:      "illegal_argument_exception in ECS mode",
			mode:      MappingECS,
			index:     "metrics.apm.app-default",
			errorType: "illegal_argument_exception",
			want:      errorHintECSMappingMode,
		},
		{
			name:      "illegal_argument_exception in none mode",
			mode:      MappingNone,
			index:     "logs-generic-default",
			errorType: "illegal_argument_exception",
			want:      "",
		},
		{
			name:      "illegal_argument_exception in raw mode",
			mode:      MappingRaw,
			index:     "logs-generic-default",
			errorType: "illegal_argument_exception",
			want:      "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getErrorHint(tt.mode, tt.index, tt.errorType)
			assert.Equal(t, tt.want, got)
		})
	}
}

// BenchmarkRequireDataStreamPayloadOverhead benchmarks the payload size
// overhead of encoding require_data_stream at the document level vs
// omitting it, and reports compression impact on payload size.
func BenchmarkRequireDataStreamPayloadOverhead(b *testing.B) {
	for _, tc := range []struct {
		name              string
		requireDataStream bool
		numItems          int
		compressionLevel  int
	}{
		{name: "no_compression/without_rds/10_items", requireDataStream: false, numItems: 10},
		{name: "no_compression/with_rds/10_items", requireDataStream: true, numItems: 10},
		{name: "no_compression/without_rds/100_items", requireDataStream: false, numItems: 100},
		{name: "no_compression/with_rds/100_items", requireDataStream: true, numItems: 100},
		{name: "no_compression/without_rds/1000_items", requireDataStream: false, numItems: 1000},
		{name: "no_compression/with_rds/1000_items", requireDataStream: true, numItems: 1000},
		{name: "gzip_best_speed/without_rds/1000_items", requireDataStream: false, numItems: 1000, compressionLevel: gzip.BestSpeed},
		{name: "gzip_best_speed/with_rds/1000_items", requireDataStream: true, numItems: 1000, compressionLevel: gzip.BestSpeed},
		{name: "gzip_best_compression/without_rds/1000_items", requireDataStream: false, numItems: 1000, compressionLevel: gzip.BestCompression},
		{name: "gzip_best_compression/with_rds/1000_items", requireDataStream: true, numItems: 1000, compressionLevel: gzip.BestCompression},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				biCfg := newBenchBulkIndexerConfig(b, tc.compressionLevel)
				bi, err := docappender.NewBulkIndexer(biCfg)
				require.NoError(b, err)
				for range tc.numItems {
					doc := strings.NewReader(`{"@timestamp":"2024-01-01T00:00:00Z","message":"test log message with some realistic content"}`)
					err := bi.Add(docappender.BulkIndexerItem{
						Index:             "logs-generic-default",
						Body:              doc,
						Action:            "create",
						RequireDataStream: tc.requireDataStream,
					})
					require.NoError(b, err)
				}
				b.ReportMetric(float64(bi.UncompressedLen()), "uncompressed_payload_bytes")
				b.ReportMetric(float64(bi.Len()), "payload_bytes")
			}
		})
	}
}

func newBenchBulkIndexerConfig(tb testing.TB, compressionLevel int) docappender.BulkIndexerConfig {
	tb.Helper()
	client, err := elastictransport.New(elastictransport.Config{
		URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
		Transport: &mockTransport{
			RoundTripFunc: func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
					Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
					StatusCode: http.StatusOK,
				}, nil
			},
		},
	})
	require.NoError(tb, err)
	return docappender.BulkIndexerConfig{
		Client:           client,
		CompressionLevel: compressionLevel,
	}
}

func TestRejectionDiagnosticsFailedAddIsNotAnItemFailure(t *testing.T) {
	var requests atomic.Int64
	server := newESTestServerBulkHandlerFunc(t, "", func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, err := io.WriteString(w, `{"items":[{"create":{"status":400,"error":{"type":"mapper_parsing_exception","reason":"failed to parse field [error] of type [text]"}}}]}`)
		require.NoError(t, err)
	})
	telemetry := componenttest.NewTelemetry()
	settings := metadatatest.NewSettings(telemetry)
	tb, err := metadata.NewTelemetryBuilder(settings.TelemetrySettings)
	require.NoError(t, err)
	t.Cleanup(tb.Shutdown)
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	cfg.Endpoints = []string{server.URL}
	cfg.Retry.Enabled = false
	esClient, err := newElasticsearchClient(t.Context(), cfg, componenttest.NewNopHost(), settings.TelemetrySettings, "")
	require.NoError(t, err)
	indexer := newBulkIndexer(esClient, cfg, true, tb, zap.NewNop(), nil, "elasticsearch/fixture", newRejectionDiagnostics(tb, "elasticsearch/fixture", 1), nil)
	session := indexer.StartSession(t.Context())
	defer session.End()
	require.ErrorContains(t, session.Add(t.Context(), "logs-fixture", "", "", strings.NewReader(`{"error":"synthetic"}`), nil, "invalid-action", 0), "not a valid action")
	require.NoError(t, session.Add(t.Context(), "logs-fixture", "", "", strings.NewReader(`{"error":"synthetic"}`), nil, docappender.ActionCreate, 0))
	require.NoError(t, session.Flush(t.Context()))
	require.Equal(t, int64(1), requests.Load())
	collected, err := telemetry.GetMetric("otelcol.elasticsearch.docs.failed_by_field")
	require.NoError(t, err)
	sum, ok := collected.Data.(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1)
	assertRejectionTuple(t, sum.DataPoints[0], "400", "error", "text", "unknown", "unknown", 1)
}

func TestSyncBulkIndexer_SuppressConflictErrors(t *testing.T) {
	for _, tt := range []struct {
		name                   string
		index                  string
		suppressConflictErrors bool
		wantLogs               int
	}{
		{name: "logged by default", index: "foo", wantLogs: 1},
		{name: "suppress_conflict_errors", index: "foo", suppressConflictErrors: true},
		{name: "ecs profiling index", index: ".profiling-stackframes-000001"},
		{name: "otel profiling data stream", index: ".ds-profiling-stackframes.otel-default-2026.09.18-000001"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			responseBody := `{"items":[{"create":{"_index":"` + tt.index + `","status":409,"error":{"type":"version_conflict_engine_exception","reason":"document already exists"}}}]}`

			cfg := Config{
				QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{
					NumConsumers: 1,
				}),
				SuppressConflictErrors: tt.suppressConflictErrors,
			}

			esClient, err := elastictransport.New(elastictransport.Config{
				URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
				Transport: &mockTransport{
					RoundTripFunc: func(*http.Request) (*http.Response, error) {
						return &http.Response{
							Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
							Body:       io.NopCloser(strings.NewReader(responseBody)),
							StatusCode: http.StatusOK,
						}, nil
					},
				},
			})
			require.NoError(t, err)

			ct := componenttest.NewTelemetry()
			tb, err := metadata.NewTelemetryBuilder(
				metadatatest.NewSettings(ct).TelemetrySettings,
			)
			require.NoError(t, err)

			core, observed := observer.New(zap.NewAtomicLevelAt(zapcore.DebugLevel))
			bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.New(core), nil, "")

			ctx := t.Context()
			session := bi.StartSession(ctx)
			require.NoError(t, session.Add(ctx, tt.index, "", "", strings.NewReader(`{"foo": "bar"}`), nil, docappender.ActionCreate, 0))

			require.NoError(t, session.Flush(ctx))
			session.End()
			require.NoError(t, bi.Close(ctx))

			messages := observed.FilterMessage("failed to index document")
			assert.Equal(t, tt.wantLogs, messages.Len())
		})
	}
}

func TestAppendDestinationIndex(t *testing.T) {
	for index, want := range map[string]string{
		".ds-logs-app-default-2026.10.13-000001":              "logs-app-default",
		".ds-logs-app-default-2026.10.13-1234567":             "logs-app-default", // generation with more than 6 digits
		".fs-logs-app-default-2026.10.13-000001":              "logs-app-default", // failure store
		".ds-logs-app-2026.10.13-x-default-2026.10.14-000002": "logs-app-2026.10.13-x-default",
		".ds-logs-app-default-2026.10.13":                     ".ds-logs-app-default-2026.10.13",                 // no generation
		".ds-2026.10.13-000001":                               ".ds-2026.10.13-000001",                           // no name
		".ds-.alerts-default-2026.10.13-000001":               ".alerts-default",                                 // data stream name starting with "."
		".migrated-ds-logs-app-default-2026.10.13-000001":     ".migrated-ds-logs-app-default-2026.10.13-000001", // data stream reindex, never a write target
		"logs-app-default":                                    "logs-app-default",
		"logs-000001":                                         "logs-000001",
	} {
		t.Run(index, func(t *testing.T) {
			attrs := appendDestinationIndex(nil, index)
			require.Equal(t, []attribute.KeyValue{attribute.String("db.collection.name", want)}, attrs)
		})
	}

	t.Run("unknown index", func(t *testing.T) {
		assert.Empty(t, appendDestinationIndex(nil, ""))
	})
}

func TestSyncBulkIndexerDestinationIndex(t *testing.T) {
	const resp = `{"items":[
		{"create":{"_index":".ds-logs-app-default-2026.10.13-000001","status":201}},
		{"create":{"_index":".ds-logs-app-default-2026.10.14-000002","status":201}},
		{"create":{"_index":"plain","status":201}},
		{"create":{"_index":".ds-logs-bad-default-2026.10.14-000002","status":400,"error":{"type":"mapper_parsing_exception","reason":"boom"}}},
		{"create":{"_index":".fs-logs-app-default-2026.10.14-000002","status":201,"failure_store":"used"}}
	]}`

	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%v", enabled), func(t *testing.T) {
			cfg := Config{
				QueueBatchConfig: configoptional.Default(exporterhelper.QueueBatchConfig{NumConsumers: 1}),
				// Absent keys leave spare capacity in the metadata attributes, which
				// must not be shared by the series built from them.
				MetadataKeys:      []string{"x-test", "x-absent1", "x-absent2"},
				TelemetrySettings: TelemetrySettings{IncludeDestinationIndex: enabled},
			}
			esClient, err := elastictransport.New(elastictransport.Config{
				URLs: []*url.URL{{Scheme: "http", Host: "localhost:9200"}},
				Transport: &mockTransport{
					RoundTripFunc: func(*http.Request) (*http.Response, error) {
						return &http.Response{
							Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
							Body:       io.NopCloser(strings.NewReader(resp)),
							StatusCode: http.StatusOK,
						}, nil
					},
				},
			})
			require.NoError(t, err)

			ct := componenttest.NewTelemetry()
			tb, err := metadata.NewTelemetryBuilder(metadatatest.NewSettings(ct).TelemetrySettings)
			require.NoError(t, err)

			bi := newSyncBulkIndexer(esClient, &cfg, false, tb, zap.NewNop(), nil, "")
			ctx := client.NewContext(t.Context(), client.Info{
				Metadata: client.NewMetadata(map[string][]string{"x-test": {"test"}}),
			})
			session := bi.StartSession(ctx)
			for range 5 {
				require.NoError(t, session.Add(ctx, "foo", "", "", strings.NewReader(`{}`), nil, docappender.ActionCreate, 0))
			}
			require.NoError(t, session.Flush(ctx))

			success := func(count int64, index string) metricdata.DataPoint[int64] {
				attrs := []attribute.KeyValue{
					attribute.StringSlice("x-test", []string{"test"}),
					attribute.String("outcome", "success"),
					attribute.Int("http.response.status_code", http.StatusOK),
				}
				if index != "" {
					attrs = append(attrs, attribute.String("db.collection.name", index))
				}
				return metricdata.DataPoint[int64]{Value: count, Attributes: attribute.NewSet(attrs...)}
			}
			failureStore := func(index string) metricdata.DataPoint[int64] {
				attrs := []attribute.KeyValue{
					attribute.StringSlice("x-test", []string{"test"}),
					attribute.String("outcome", "failure_store"),
					attribute.String("failure_store", "used"),
				}
				if index != "" {
					attrs = append(attrs, attribute.String("db.collection.name", index))
				}
				return metricdata.DataPoint[int64]{Value: 1, Attributes: attribute.NewSet(attrs...)}
			}
			failed := attribute.NewSet(
				attribute.StringSlice("x-test", []string{"test"}),
				attribute.String("outcome", "failed_client"),
				attribute.Int("http.response.status_code", http.StatusBadRequest),
				attribute.String("error.type", "mapper_parsing_exception"),
			)
			failedWithIndex := attribute.NewSet(append(failed.ToSlice(), attribute.String("db.collection.name", "logs-bad-default"))...)

			want := []metricdata.DataPoint[int64]{
				success(4, ""), // includes the document indexed to the failure store
				failureStore(""),
				{Value: 1, Attributes: failed},
			}
			if enabled {
				want = []metricdata.DataPoint[int64]{
					// The rolled over indices and the failure store index are counted
					// as one destination index. failure_store tells them apart.
					success(3, "logs-app-default"),
					failureStore("logs-app-default"),
					success(1, "plain"),
					{Value: 1, Attributes: failedWithIndex},
				}
			}
			metadatatest.AssertEqualElasticsearchDocsProcessed(t, ct, want, metricdatatest.IgnoreTimestamp())
		})
	}
}
