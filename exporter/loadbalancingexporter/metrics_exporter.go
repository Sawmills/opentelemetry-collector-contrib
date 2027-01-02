// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package loadbalancingexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter"

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configmiddleware"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/otlpexporter"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/otel/metric"
	conventions "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.uber.org/multierr"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/exp/metrics"
	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/exp/metrics/identity"
)

var _ exporter.Metrics = (*metricExporterImp)(nil)

const metricBatcherEnqueueBackoff = 2 * time.Millisecond

type metricExporterImp struct {
	loadBalancer           *loadBalancer
	batcher                *metricBatcher
	centralQueue           *centralQueue
	centralQueueMembership *centralQueueMembership
	centralCodec           *queuePayloadCodec
	centralStorageID       *component.ID
	centralExporterID      component.ID
	centralStorage         *centralQueueStorage
	centralCompression     QueuePayloadCompression
	routingKey             routingKey
	routingAttrs           []string

	logger                       *zap.Logger
	started                      atomic.Bool
	telemetry                    *metadata.TelemetryBuilder
	centralQueueLaneCount        int
	centralQueueLanes            *centralQueueLaneController
	centralQueueConsumers        *centralQueueConsumerController
	centralQueueBackendLimiter   *centralQueueBackendLimiter
	centralQueueNumConsumers     int
	centralQueueActiveLBReplicas int
	centralActiveConsumers       atomic.Int64
	centralCancel                context.CancelFunc
	centralWG                    sync.WaitGroup
}

func newMetricsExporter(params exporter.Settings, cfg component.Config) (*metricExporterImp, error) {
	if cfg.(*Config).CentralQueue.FallbackExporter != nil {
		return nil, errors.New("central_queue.fallback_exporter is only supported for logs")
	}
	if cfg.(*Config).BackendSubset.Enabled {
		return nil, errors.New("backend_subset is only supported for logs")
	}
	telemetry, err := metadata.NewTelemetryBuilder(params.TelemetrySettings)
	if err != nil {
		return nil, err
	}
	exporterFactory := otlpexporter.NewFactory()
	cfFunc := func(ctx context.Context, endpoint string) (component.Component, error) {
		oCfg := buildExporterConfig(cfg.(*Config), endpoint)
		oParams := buildExporterSettings(exporterFactory.Type(), params, endpoint)

		if cfg.(*Config).CentralQueue.StorageID == nil {
			return exporterFactory.CreateMetrics(ctx, oParams, &oCfg)
		}
		oCfg.ClientConfig.Middlewares = append(append([]configmiddleware.Config(nil), oCfg.ClientConfig.Middlewares...), configmiddleware.Config{ID: centralQueueAckMiddlewareID})
		child, createErr := exporterFactory.CreateMetrics(ctx, oParams, &oCfg)
		if createErr != nil {
			return nil, createErr
		}
		return centralQueueAckMetricsExporter{Metrics: child}, nil
	}

	lb, err := newLoadBalancerForSignal(params.Logger, cfg, cfFunc, telemetry, backendRequestSignalMetrics)
	if err != nil {
		return nil, err
	}

	metricExporter := metricExporterImp{
		centralStorageID:             cfg.(*Config).CentralQueue.StorageID,
		centralExporterID:            params.ID,
		centralCompression:           cfg.(*Config).CentralQueue.PayloadCompression,
		loadBalancer:                 lb,
		routingKey:                   svcRouting,
		telemetry:                    telemetry,
		logger:                       params.Logger,
		centralQueueLaneCount:        cfg.(*Config).CentralQueue.LaneCount,
		centralQueueLanes:            newCentralQueueLaneController(cfg.(*Config).CentralQueue),
		centralQueueConsumers:        newCentralQueueConsumerController(cfg.(*Config).CentralQueue.NumConsumers, cfg.(*Config).CentralQueue.TargetCompressedBytes, cfg.(*Config).CentralQueue.ActiveLoadBalancerReplicas),
		centralQueueBackendLimiter:   newCentralQueueBackendLimiter(),
		centralQueueNumConsumers:     cfg.(*Config).CentralQueue.NumConsumers,
		centralQueueActiveLBReplicas: cfg.(*Config).CentralQueue.ActiveLoadBalancerReplicas,
	}
	if cfg.(*Config).CentralQueue.Enabled {
		centralCfg := cfg.(*Config).CentralQueue
		metricExporter.centralQueueConsumers.legacyOnUnknownMembership = centralCfg.LoadBalancerDNS != nil
		metricExporter.centralQueueMembership, err = centralQueueMembershipFromConfig(centralCfg, params.Logger)
		if err != nil {
			return nil, err
		}
		centralTelemetry, telemetryErr := newCentralQueueTelemetry(params.TelemetrySettings, signalKindMetrics)
		if telemetryErr != nil {
			return nil, telemetryErr
		}
		metricExporter.centralQueue = newCentralQueue(centralQueueSettings{
			maxCompressedBytes:           centralCfg.MaxCompressedBytes,
			maxInflightUncompressedBytes: centralCfg.MaxInflightUncompressedBytes,
			maxUncompressedBatchBytes:    centralCfg.MaxUncompressedBatchBytes,
			targetCompressedBytes:        centralCfg.TargetCompressedBytes,
			maxBatchDelay:                centralCfg.MaxBatchDelay,
			shutdownTimeout:              centralCfg.ShutdownTimeout,
			maxReadyWindows:              centralQueueReadyWindowLimit(centralCfg.NumConsumers),
			forceScheduleAge:             centralCfg.ForceScheduleAge,
			telemetry:                    centralTelemetry,
			logger:                       params.Logger,
		})
		metricExporter.centralCodec = newQueuePayloadCodec(centralCfg.PayloadCompression, cfg.(*Config).PayloadCodec.Zstd)
	}

	switch cfg.(*Config).RoutingKey {
	case svcRoutingStr, "":
		// default case for empty routing key
		metricExporter.routingKey = svcRouting
	case resourceRoutingStr:
		metricExporter.routingKey = resourceRouting
	case metricNameRoutingStr:
		metricExporter.routingKey = metricNameRouting
	case streamIDRoutingStr:
		metricExporter.routingKey = streamIDRouting
	case attrRoutingStr:
		metricExporter.routingKey = attrRouting
		metricExporter.routingAttrs = cfg.(*Config).RoutingAttributes
	default:
		return nil, fmt.Errorf("unsupported routing_key: %q", cfg.(*Config).RoutingKey)
	}

	if cfg.(*Config).MetricBatcher.Enabled {
		metricExporter.batcher, err = newMetricBatcher(
			params.Logger,
			params.TelemetrySettings,
			metricBatcherSettings{
				maxDataPoints:            cfg.(*Config).MetricBatcher.MaxDataPoints,
				maxBytes:                 cfg.(*Config).MetricBatcher.MaxBytes,
				flushInterval:            cfg.(*Config).MetricBatcher.FlushInterval,
				maxRetryBufferMultiplier: cfg.(*Config).MetricBatcher.MaxRetryBufferMultiplier,
				payloadCompression:       cfg.(*Config).MetricBatcher.PayloadCompression,
				zstd:                     cfg.(*Config).PayloadCodec.Zstd,
			},
			metricExporter.consumeBatch,
			metricExporter.rerouteDrainBatch,
		)
		if err != nil {
			return nil, err
		}
		lb.onExporterRemove = func(ctx context.Context, endpoint string, exp *wrappedExporter) error {
			return metricExporter.batcher.Remove(ctx, endpoint, exp)
		}
	}

	return &metricExporter, nil
}

func (*metricExporterImp) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: true}
}

func (e *metricExporterImp) Start(ctx context.Context, host component.Host) error {
	if e.centralStorageID != nil {
		var err error
		e.centralStorage, err = openCentralQueueStorage(ctx, host, *e.centralStorageID, e.centralExporterID, signalKindMetrics, e.centralQueue.settings.telemetry, e.logger)
		if err != nil {
			return err
		}
		items, loadErr := e.centralStorage.load(ctx, e.centralCompression, e.centralQueue.settings.maxCompressedBytes)
		if loadErr == nil {
			limit := centralQueueEffectiveUncompressedItemLimit(e.centralQueue.settings)
			for i := range items {
				if items[i].uncompressedBytes > limit {
					loadErr = e.centralStorage.pause("replay", "capacity", errors.New("retained durable payload exceeds configured decode capacity"))
					break
				}
				if _, decodeErr := decodeCentralQueueMetricsItem(items[i], e.centralCodec); decodeErr != nil {
					loadErr = e.centralStorage.pause("replay", "decode", fmt.Errorf("invalid durable central queue payload: %w", decodeErr))
					break
				}
			}
		}
		if loadErr == nil {
			loadErr = e.centralQueue.enqueueAll(items)
		}
		if loadErr != nil {
			return errors.Join(loadErr, e.centralStorage.client.Close(ctx), e.centralCodec.Close())
		}
		e.centralQueue.storage = e.centralStorage
	}
	if err := e.loadBalancer.Start(ctx, host); err != nil {
		if e.centralStorage != nil {
			_ = e.centralStorage.client.Close(ctx)
		}
		return err
	}
	e.started.Store(true)
	if e.centralQueue != nil {
		dispatchCtx, cancel := context.WithCancel(context.Background())
		e.centralCancel = cancel
		e.startCentralQueueConsumers(dispatchCtx)
	}
	return nil
}

func (e *metricExporterImp) startCentralQueueConsumers(ctx context.Context) {
	consumers := e.centralQueueNumConsumers
	if consumers <= 0 {
		consumers = defaultCentralQueueNumConsumers
	}
	if e.centralQueueConsumers == nil && e.centralQueue != nil {
		e.centralQueueConsumers = newCentralQueueConsumerController(consumers, e.centralQueue.settings.targetCompressedBytes, e.centralQueueActiveLBReplicas)
	}
	if e.centralQueueBackendLimiter == nil {
		e.centralQueueBackendLimiter = newCentralQueueBackendLimiter()
	}
	e.centralQueueMembership.bind(ctx, e.centralQueueConsumers, e.centralQueue.settings.telemetry, e.telemetry)
	e.centralQueue.settings.telemetry.observeBackendInflightAge(e.centralQueueBackendLimiter.oldestInflightAges)
	e.centralQueue.settings.telemetry.recordConfiguredConsumers(ctx, int64(consumers))
	if e.centralQueueMembership == nil {
		e.centralQueue.settings.telemetry.recordActiveLoadBalancerReplicas(ctx, int64(configuredCentralQueueActiveLBReplicas(e.centralQueueActiveLBReplicas)))
	}
	e.centralQueue.settings.telemetry.recordActiveConsumers(ctx, e.centralActiveConsumers.Load())
	e.centralQueue.settings.telemetry.recordConfiguredLanes(ctx, int64(e.centralQueueLaneCount))
	e.centralQueue.settings.telemetry.recordEffectiveLanes(ctx, int64(e.effectiveCentralQueueLaneCount(time.Now())))
	for i := 0; i < consumers; i++ {
		e.centralWG.Add(1)
		go e.runCentralQueue(ctx)
	}
}

func (e *metricExporterImp) Shutdown(ctx context.Context) error {
	if !e.started.Swap(false) {
		return nil
	}
	var err error
	if e.batcher != nil {
		err = e.batcher.Shutdown(ctx)
	}
	if e.centralQueue != nil {
		drainCtx, drainCancel := context.WithTimeout(ctx, e.centralQueue.shutdownTimeout())
		err = errors.Join(err, e.centralQueue.drain(drainCtx))
		drainCancel()
		discarded := e.centralQueue.stopAndDiscard()
		if e.centralCancel != nil {
			e.centralCancel()
		}
		// Wake the queue and cancel delivery before potentially slow warning I/O.
		e.centralQueue.recordShutdownDiscard(discarded)
		// Bound cleanup by the caller deadline. Never close the codec while
		// a consumer can still use it.
		waitCtx, cancel := context.WithTimeout(ctx, time.Second)
		waitErr := waitForInflight(waitCtx, &e.centralWG)
		if waitErr == nil {
			waitErr = waitForInflight(waitCtx, &e.centralQueue.admissions)
		}
		cancel()
		err = errors.Join(err, waitErr)
		if waitErr == nil {
			err = errors.Join(err, e.centralCodec.Close())
			if e.centralStorage != nil {
				err = errors.Join(err, e.centralStorage.client.Close(context.WithoutCancel(ctx)))
			}
		} else {
			go func() {
				e.centralWG.Wait()
				e.centralQueue.admissions.Wait()
				if closeErr := e.centralCodec.Close(); closeErr != nil {
					e.logger.Warn("failed to close central queue codec", zap.Error(closeErr))
				}
				if e.centralStorage != nil {
					if closeErr := e.centralStorage.client.Close(context.Background()); closeErr != nil {
						e.logger.Warn("failed to close central queue storage", zap.Error(closeErr))
					}
				}
			}()
		}
	}
	err = errors.Join(err, e.loadBalancer.Shutdown(ctx))
	if e.centralQueueMembership != nil {
		e.centralQueueMembership.shutdown()
	}
	return err
}

func (e *metricExporterImp) ConsumeMetrics(ctx context.Context, md pmetric.Metrics) error {
	if !e.started.Load() {
		return errExporterIsStopping
	}

	batches, err := e.splitMetricsByRouting(md)
	if err != nil {
		return err
	}

	if e.centralQueue != nil {
		err := e.consumeMetricsCentralQueue(batches)
		if errors.Is(err, errCentralQueueRequestTooLarge) {
			return consumererror.NewPermanent(err)
		}
		return err
	}

	if e.batcher != nil {
		endpointBatches, err := e.groupRoutedMetricsByEndpoint(batches)
		if err != nil {
			return err
		}
		return e.enqueueEndpointBatches(ctx, endpointBatches, true)
	}

	return e.consumeMetricsByExporter(ctx, batches)
}

func (e *metricExporterImp) consumeMetricsCentralQueue(batches map[string]pmetric.Metrics) error {
	now := time.Now()
	laneCount := e.effectiveCentralQueueLaneCount(now)
	// Build every per-routing-key item first, then commit them all-or-nothing —
	// see consumeLogsCentralQueue / enqueueAll (SAW-10951): committing item-by-item
	// let a full queue partially accept a request while still returning an error,
	// which a retrying client re-delivers as duplicates.
	items := make([]centralQueueItem, 0, len(batches))
	for routingKey, md := range batches {
		// Durable entries must be replayable. Keep the existing memory-only
		// behavior for empty routing batches when storage is not selected.
		if e.centralStorageID != nil && md.DataPointCount() == 0 {
			continue
		}
		queueRoutingKey := centralQueueLaneRoutingKey(signalKindMetrics, []byte(routingKey), laneCount)
		item, err := newCentralQueueMetricsItem(queueRoutingKey, md, e.centralCodec, now)
		if err != nil {
			return err
		}
		items = append(items, item)
	}
	if err := e.centralQueue.enqueueAll(items); err != nil {
		return err
	}
	for i := range items {
		e.observeCentralQueueLaneBytes(items[i].compressedBytes, now)
	}
	return nil
}

func (e *metricExporterImp) effectiveCentralQueueLaneCount(now time.Time) int {
	consumerCount, consumerKnown := centralQueueEffectiveConsumersForLanes(e.centralQueueConsumers, e.centralQueueNumConsumers, centralQueueRoutableBackendCount(e.loadBalancer))
	return centralQueueEffectiveLaneCount(e.centralQueueLanes, e.centralQueueLaneCount, e.loadBalancer, consumerCount, consumerKnown, now)
}

func (e *metricExporterImp) observeCentralQueueLaneBytes(compressedBytes int, now time.Time) {
	if e.centralQueue == nil {
		return
	}
	observeCentralQueueLaneBytes(e.centralQueue.settings.telemetry, e.centralQueueLanes, e.centralQueueLaneCount, compressedBytes, now)
}

func (e *metricExporterImp) runCentralQueue(ctx context.Context) {
	defer e.centralWG.Done()
	for {
		if e.centralStorage != nil {
			select {
			case <-e.centralStorage.failedWrites:
				// An uncertain commit requires reopening the store. Retain
				// the queue and stop resending to an already-accepting backend.
				<-ctx.Done()
				return
			default:
			}
		}
		lease, err := e.centralQueue.leaseWithAcquire(ctx, func(queueCompressedBytes int64, _ centralQueueWindow) (func(), bool) {
			if !tryAcquireCentralQueueConsumer(ctx, &e.centralActiveConsumers, e.centralQueueConsumers, e.centralQueue, e.loadBalancer, queueCompressedBytes) {
				return nil, false
			}
			return func() {
				releaseCentralQueueConsumer(ctx, &e.centralActiveConsumers, e.centralQueue)
			}, true
		})
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, errCentralQueueStopped) {
				return
			}
			if errors.Is(err, errCentralQueueInflightFull) {
				select {
				case <-ctx.Done():
					return
				case <-time.After(centralQueueLeasePollInterval):
					continue
				}
			}
			e.logger.Warn("failed to lease central metric queue item", zap.Error(err))
			continue
		}

		if e.centralStorage != nil {
			select {
			case <-e.centralStorage.failedWrites:
				// Leasing may have blocked while another worker lost its
				// acknowledgement commit. Return ownership before parking.
				_ = lease.requeue(time.Now())
				lease.releaseConsumer()
				<-ctx.Done()
				return
			default:
			}
		}

		acquiredBackend, backendAvailable := tryAcquireCentralQueueBackendForWindow(e.loadBalancer, e.centralQueueBackendLimiter, lease.window, false)
		if !backendAvailable {
			lease.releaseConsumer()
			if deferErr := lease.deferReady(time.Now()); deferErr != nil {
				e.logger.Warn("failed to defer central metric queue item while backend send slot is full", zap.Error(deferErr))
			}
			continue
		}
		attemptCtx := ctx
		var acknowledgement centralQueueOTLPAck
		if e.centralStorage != nil {
			attemptCtx = context.WithValue(ctx, centralQueueAckContextKey{}, &acknowledgement)
		}
		err = e.consumeCentralQueueMetricWindowWithBackend(attemptCtx, lease.window, acquiredBackend)
		switch {
		case e.centralStorage != nil && acknowledgement.localErr != nil:
			err = e.centralStorage.pause("acknowledge", "response", acknowledgement.localErr)
		case e.centralStorage != nil && consumererror.IsPermanent(err):
			err = e.centralStorage.acknowledge(ctx, lease.window.items, int64(lease.window.count), "permanent_error")
		case err == nil && e.centralStorage != nil:
			if !acknowledgement.observed {
				err = e.centralStorage.pause("acknowledge", "response", errors.New("durable central queue OTLP acknowledgement was not observed"))
			} else {
				err = e.centralStorage.acknowledge(ctx, lease.window.items, acknowledgement.rejected, "partial_success")
			}
		}
		if err == nil {
			lease.done()
			lease.releaseConsumer()
			continue
		}
		if ctx.Err() != nil {
			lease.discardOnShutdown()
			lease.releaseConsumer()
			return
		}
		if consumererror.IsPermanent(err) && e.centralStorage == nil {
			e.logger.Warn("dropping central metric queue item after permanent export error", zap.Error(err))
			lease.done()
			lease.releaseConsumer()
			continue
		}
		if requeueErr := lease.requeue(time.Now()); requeueErr != nil {
			e.logger.Warn("failed to requeue central metric queue item", zap.Error(requeueErr), zap.Error(err))
		}
		lease.releaseConsumer()
	}
}

func (e *metricExporterImp) consumeCentralQueueMetricItem(ctx context.Context, item centralQueueItem) error {
	return e.consumeCentralQueueMetricWindow(ctx, centralQueueWindow{
		routingKey:        item.routingKey,
		items:             []centralQueueItem{item},
		compressedBytes:   item.compressedBytes,
		uncompressedBytes: item.uncompressedBytes,
		count:             item.count,
	})
}

func (e *metricExporterImp) consumeCentralQueueMetricWindow(ctx context.Context, window centralQueueWindow) error {
	return e.consumeCentralQueueMetricWindowWithBackend(ctx, window, nil)
}

func (e *metricExporterImp) consumeCentralQueueMetricWindowWithBackend(ctx context.Context, window centralQueueWindow, acquiredBackend *centralQueueAcquiredBackend) error {
	return e.consumeCentralQueueMetricWindowAttempt(ctx, window, 0, acquiredBackend)
}

func (e *metricExporterImp) consumeCentralQueueMetricWindowAttempt(ctx context.Context, window centralQueueWindow, rerouteAttempt int, acquiredBackend *centralQueueAcquiredBackend) error {
	var exp *wrappedExporter
	var backendLease *centralQueueBackendLease
	if acquiredBackend != nil {
		exp = acquiredBackend.exporter
		backendLease = acquiredBackend.lease
	} else {
		var err error
		var endpoint string
		exp, endpoint, err = e.loadBalancer.exporterAndEndpointForQueueAttempt(window.routingKey, window.maxAttempt)
		if err != nil {
			return err
		}
		backendLease, err = e.centralQueueBackendLimiter.acquire(ctx, endpoint, window.oldestEnqueuedAt)
		if err != nil {
			return err
		}
	}

	md := pmetric.NewMetrics()
	decodedAny := false
	corruptPayloads := 0
	droppedItems := 0
	var firstDecodeErr error
	for i := range window.items {
		item := window.items[i]
		itemMetrics, err := decodeCentralQueueMetricsItem(item, e.centralCodec)
		if err != nil {
			if e.centralStorage != nil {
				backendLease.release()
				return e.centralStorage.pause("dispatch", "decode", fmt.Errorf("invalid durable central queue payload: %w", err))
			}
			corruptPayloads++
			droppedItems += item.count
			if firstDecodeErr == nil {
				firstDecodeErr = err
			}
			continue
		}
		mergeMetricChunksByMove(md, itemMetrics)
		decodedAny = true
	}
	if corruptPayloads > 0 {
		e.logger.Error(
			"dropping invalid central metric queue payloads",
			zap.Int("dropped_items", droppedItems),
			zap.Int("corrupt_payloads", corruptPayloads),
			zap.Int("window_items", window.count),
			zap.Int("window_payloads", len(window.items)),
			zap.Error(firstDecodeErr),
		)
		if e.centralQueue != nil {
			e.centralQueue.settings.telemetry.recordDecodeFailure(ctx, int64(droppedItems))
		}
	}
	if !decodedAny {
		backendLease.release()
		return nil
	}

	if !exp.forceStartConsume() {
		backendLease.release()
		if directRerouteAttemptAllowed(e.loadBalancer, rerouteAttempt) {
			rerouteErr := e.consumeCentralQueueMetricWindowAttempt(ctx, window, rerouteAttempt+1, nil)
			e.loadBalancer.recordBackendReroute(ctx, "metrics", endpointFailureExporterStopping, rerouteErr)
			return rerouteErr
		}
		return errExporterIsStopping
	}
	defer exp.doneConsume()

	recordMetricBackendRequest(ctx, e.telemetry, exp.metricSignalAttr, exp.metricRequestAttr, md)
	hasData := md.DataPointCount() > 0
	start := time.Now()
	err := exp.ConsumeMetrics(ctx, md)
	duration := time.Since(start)
	if hasData || err != nil {
		recordBackendFailedOutcome(ctx, e.telemetry, exp.metricFailureSignalAttr, err)
	}
	decision := e.recordBackendResultWithoutDrain(ctx, exp, duration, err, true)
	backendLease.release()
	if err != nil && shouldRerouteDirectFailure(e.loadBalancer, exp.endpoint, decision, rerouteAttempt) {
		rerouteErr := e.consumeCentralQueueMetricWindowAttempt(ctx, window, rerouteAttempt+1, nil)
		e.loadBalancer.recordBackendReroute(ctx, "metrics", decision.reason, rerouteErr)
		return rerouteErr
	}
	return err
}

type endpointMetricsBatch struct {
	metrics pmetric.Metrics
	exp     *wrappedExporter
}

func (e *metricExporterImp) splitMetricsByRouting(md pmetric.Metrics) (map[string]pmetric.Metrics, error) {
	var batches map[string]pmetric.Metrics

	switch e.routingKey {
	case svcRouting:
		var errs []error
		batches, errs = splitMetricsByResourceServiceName(md)
		if len(errs) > 0 {
			for _, ee := range errs {
				e.logger.Error("failed to export metric", zap.Error(ee))
			}
			if len(batches) == 0 {
				return nil, consumererror.NewPermanent(errors.Join(errs...))
			}
		}
	case resourceRouting:
		batches = splitMetricsByResourceID(md)
	case metricNameRouting:
		batches = splitMetricsByMetricName(md)
	case streamIDRouting:
		batches = splitMetricsByStreamID(md)
	case attrRouting:
		batches = splitMetricsByAttributes(md, e.routingAttrs)
	}

	return batches, nil
}

func (e *metricExporterImp) groupRoutedMetricsByEndpoint(
	batches map[string]pmetric.Metrics,
) (map[string]*endpointMetricsBatch, error) {
	endpointBatches := make(map[string]*endpointMetricsBatch)

	for routingID, mds := range batches {
		exp, endpoint, err := e.loadBalancer.exporterAndEndpoint([]byte(routingID))
		if err != nil {
			return endpointBatches, err
		}

		ep := endpointWithPort(endpoint)
		batch, ok := endpointBatches[ep]
		if !ok {
			batch = &endpointMetricsBatch{metrics: pmetric.NewMetrics(), exp: exp}
			endpointBatches[ep] = batch
		}
		batch.exp = exp
		mergeMetricChunksByMove(batch.metrics, mds)
	}

	return endpointBatches, nil
}

func (e *metricExporterImp) enqueueEndpointBatches(
	ctx context.Context,
	batches map[string]*endpointMetricsBatch,
	retryOnStopping bool,
) error {
	var errs error
	failed := pmetric.NewMetrics()
	if len(batches) == 0 {
		return nil
	}

	pending := make(map[string]*endpointMetricsBatch, len(batches))
	maps.Copy(pending, batches)

	for len(pending) > 0 {
		madeProgress := false

		for ep, batch := range pending {
			// TryEnqueue is non-blocking; false,nil means queue is currently full.
			// On enqueued=true, ownership of batch.metrics is transferred to the batcher.
			// Do not read or mutate batch.metrics after successful enqueue.
			enqueued, err := e.batcher.TryEnqueue(ep, batch.exp, batch.metrics)

			if errors.Is(err, errMetricBatcherExporterStopping) && retryOnStopping {
				// Reroute once when endpoint exporter is stopping.
				rerouted, rerouteErr := e.splitMetricsByRouting(batch.metrics)
				errs = multierr.Append(errs, rerouteErr)
				if rerouteErr != nil {
					metrics.Merge(failed, batch.metrics)
				} else {
					reroutedBatches, groupErr := e.groupRoutedMetricsByEndpoint(rerouted)
					errs = multierr.Append(errs, groupErr)
					if groupErr != nil {
						for _, batch := range reroutedBatches {
							metrics.Merge(failed, batch.metrics)
						}
						for _, mds := range rerouted {
							metrics.Merge(failed, mds)
						}
					} else {
						rerouteErr = e.enqueueEndpointBatches(ctx, reroutedBatches, false)
						if rerouteErr != nil {
							var mErr consumererror.Metrics
							if errors.As(rerouteErr, &mErr) {
								metrics.Merge(failed, mErr.Data())
								rerouteErr = errors.Unwrap(mErr)
							}
							errs = multierr.Append(errs, rerouteErr)
						}
					}
				}
				delete(pending, ep)
				continue
			}
			if err != nil {
				errs = multierr.Append(errs, err)
				metrics.Merge(failed, batch.metrics)
				delete(pending, ep)
				continue
			}
			if enqueued {
				madeProgress = true
				delete(pending, ep)
			}
		}

		if len(pending) == 0 {
			break
		}

		if madeProgress {
			continue
		}

		// Back off when all pending endpoint queues are currently full.
		timer := time.NewTimer(metricBatcherEnqueueBackoff)
		select {
		case <-ctx.Done():
			// If context was canceled or timed out we send out failed & pending metrics for a retry
			for _, batch := range pending {
				metrics.Merge(failed, batch.metrics)
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			errs = multierr.Append(errs, ctx.Err())
			if failed.DataPointCount() > 0 {
				return consumererror.NewMetrics(errs, failed)
			}
			return errs
		case <-timer.C:
		}
	}

	if failed.DataPointCount() > 0 {
		return consumererror.NewMetrics(errs, failed)
	}

	return errs
}

func (e *metricExporterImp) consumeMetricsByExporter(
	ctx context.Context,
	batches map[string]pmetric.Metrics,
) error {
	return e.consumeMetricsByExporterAttempt(ctx, batches, 0)
}

func (e *metricExporterImp) consumeMetricsByExporterAttempt(
	ctx context.Context,
	batches map[string]pmetric.Metrics,
	rerouteAttempt int,
) error {
	// Now assign each batch to an exporter, and merge as we go
	metricsByExporter := map[*wrappedExporter]*metrics.Merger{}
	needsCleanup := true
	defer func() {
		if !needsCleanup {
			return
		}
		for exp := range metricsByExporter {
			exp.doneConsume()
		}
	}()

	for routingID, mds := range batches {
		exp, _, err := e.loadBalancer.exporterAndEndpoint([]byte(routingID))
		if err != nil {
			return err
		}

		merger, ok := metricsByExporter[exp]
		if !ok {
			if !exp.tryStartConsume() {
				return errExporterIsStopping
			}
			merger = metrics.NewMerger(pmetric.NewMetrics())
			metricsByExporter[exp] = merger
		}

		merger.Merge(mds)
	}

	needsCleanup = false
	var errs error
	failed := pmetric.NewMetrics()
	for exp, merger := range metricsByExporter {
		mds := merger.Metrics()
		var preservedMetrics pmetric.Metrics
		preservedMetricsValid := false
		if exp.metricsMutatesData() {
			preservedMetrics = pmetric.NewMetrics()
			mds.CopyTo(preservedMetrics)
			preservedMetricsValid = true
		}

		recordMetricBackendRequest(ctx, e.telemetry, exp.metricSignalAttr, exp.metricRequestAttr, mds)
		hasData := mds.DataPointCount() > 0
		start := time.Now()
		err := exp.ConsumeMetrics(ctx, mds)
		duration := time.Since(start)

		exp.doneConsume()
		if hasData || err != nil {
			recordBackendFailedOutcome(ctx, e.telemetry, exp.metricFailureSignalAttr, err)
		}
		decision := e.recordBackendResult(ctx, exp, duration, err, true)
		if err != nil && shouldRerouteDirectFailure(e.loadBalancer, exp.endpoint, decision, rerouteAttempt) {
			retryMetrics := metricFailureSubset(mds, preservedMetrics, preservedMetricsValid)
			failedMetrics := metricFailureSubset(mds, preservedMetrics, preservedMetricsValid)
			rerouted, splitErr := e.splitMetricsByRouting(retryMetrics)
			if splitErr != nil {
				e.loadBalancer.recordBackendReroute(ctx, "metrics", decision.reason, splitErr)
				err = consumererror.NewMetrics(splitErr, failedMetrics)
			} else {
				rerouteErr := e.consumeMetricsByExporterAttempt(ctx, rerouted, rerouteAttempt+1)
				e.loadBalancer.recordBackendReroute(ctx, "metrics", decision.reason, rerouteErr)
				err = wrapDirectMetricsRerouteError(rerouteErr, failedMetrics)
			}
		} else if err != nil {
			failedMetrics := metricFailureSubset(mds, preservedMetrics, preservedMetricsValid)
			err = wrapDirectMetricsRerouteError(err, failedMetrics)
		}
		appendMetricErrorData(failed, err)
		errs = multierr.Append(errs, err)
	}

	if failed.DataPointCount() > 0 {
		return consumererror.NewMetrics(errs, failed)
	}
	return errs
}

func appendMetricErrorData(dest pmetric.Metrics, err error) {
	if err == nil {
		return
	}
	if unwrapper, ok := err.(interface{ Unwrap() []error }); ok {
		for _, wrappedErr := range unwrapper.Unwrap() {
			appendMetricErrorData(dest, wrappedErr)
		}
		return
	}
	var metricsErr consumererror.Metrics
	if errors.As(err, &metricsErr) {
		metrics.Merge(dest, metricsErr.Data())
		return
	}
	if unwrapper, ok := err.(interface{ Unwrap() error }); ok {
		appendMetricErrorData(dest, unwrapper.Unwrap())
	}
}

func metricFailureSubset(md, preserved pmetric.Metrics, preservedValid bool) pmetric.Metrics {
	failedMetrics := pmetric.NewMetrics()
	if preservedValid {
		preserved.CopyTo(failedMetrics)
	} else {
		md.CopyTo(failedMetrics)
	}
	return failedMetrics
}

func (e *metricExporterImp) consumeBatch(ctx context.Context, we *wrappedExporter, md pmetric.Metrics, reason string) error {
	var retryMetrics pmetric.Metrics
	retryAllowed := reason != metricFlushReasonShutdown && directRerouteAttemptAllowed(e.loadBalancer, 0)
	if retryAllowed {
		retryMetrics = pmetric.NewMetrics()
		md.CopyTo(retryMetrics)
	}
	var started bool
	if reason == metricFlushReasonResolverChange || reason == metricFlushReasonShutdown {
		started = we.forceStartConsume()
	} else {
		started = we.tryStartConsume()
	}
	if !started {
		if retryAllowed {
			return metricBatcherRerouteableError{
				err:  errMetricBatcherExporterStopping,
				data: retryMetrics,
				recordReroute: func(ctx context.Context, rerouteErr error) {
					e.loadBalancer.recordBackendReroute(ctx, "metrics", endpointFailureExporterStopping, rerouteErr)
				},
			}
		}
		return errMetricBatcherExporterStopping
	}
	defer we.doneConsume()

	recordMetricBackendRequest(ctx, e.telemetry, we.metricSignalAttr, we.metricRequestAttr, md)
	hasData := md.DataPointCount() > 0
	start := time.Now()
	err := we.ConsumeMetrics(ctx, md)
	duration := time.Since(start)
	if hasData || err != nil {
		recordBackendFailedOutcome(ctx, e.telemetry, we.metricFailureSignalAttr, err)
	}
	decision := e.recordBackendResultHealthOnly(ctx, we, duration, err, reason != metricFlushReasonShutdown)
	if err != nil && shouldRerouteDirectFailure(e.loadBalancer, we.endpoint, decision, 0) {
		e.loadBalancer.cleanupBackendWithoutDrain(ctx, we.endpoint)
		return metricBatcherRerouteableError{
			err:  err,
			data: retryMetrics,
			recordReroute: func(ctx context.Context, rerouteErr error) {
				e.loadBalancer.recordBackendReroute(ctx, "metrics", decision.reason, rerouteErr)
			},
		}
	}

	return err
}

type metricBatcherRerouteableError struct {
	err           error
	data          pmetric.Metrics
	recordReroute func(context.Context, error)
}

func (e metricBatcherRerouteableError) Error() string {
	return e.err.Error()
}

func (e metricBatcherRerouteableError) Unwrap() error {
	return e.err
}

func (e metricBatcherRerouteableError) Data() pmetric.Metrics {
	return e.data
}

func (e metricBatcherRerouteableError) RecordReroute(ctx context.Context, err error) {
	if e.recordReroute != nil {
		e.recordReroute(ctx, err)
	}
}

func (e *metricExporterImp) rerouteDrainBatch(ctx context.Context, md pmetric.Metrics, _ string) error {
	batches, err := e.splitMetricsByRouting(md)
	if err != nil {
		return err
	}

	metricsByExporter := map[*wrappedExporter]pmetric.Metrics{}
	needsCleanup := true
	defer func() {
		if !needsCleanup {
			return
		}
		for exp := range metricsByExporter {
			exp.doneConsume()
		}
	}()

	routingIDs := make([]string, 0, len(batches))
	for routingID := range batches {
		routingIDs = append(routingIDs, routingID)
	}
	sort.Strings(routingIDs)

	for _, routingID := range routingIDs {
		mds := batches[routingID]
		exp, _, lookupErr := e.loadBalancer.exporterAndEndpoint([]byte(routingID))
		if lookupErr != nil {
			return consumererror.NewMetrics(lookupErr, mergeMetricsMapValues(batches))
		}

		expMetrics, ok := metricsByExporter[exp]
		if !ok {
			if !exp.tryStartConsume() {
				return consumererror.NewMetrics(errExporterIsStopping, mergeMetricsMapValues(batches))
			}
			expMetrics = pmetric.NewMetrics()
			metricsByExporter[exp] = expMetrics
		}

		metrics.Merge(expMetrics, mds)
	}

	failed := pmetric.NewMetrics()
	var errs error
	needsCleanup = false
	for exp, mds := range metricsByExporter {
		recordMetricBackendRequest(ctx, e.telemetry, exp.metricSignalAttr, exp.metricRequestAttr, mds)
		hasData := mds.DataPointCount() > 0
		start := time.Now()
		err = exp.ConsumeMetrics(ctx, mds)
		duration := time.Since(start)

		exp.doneConsume()
		if hasData || err != nil {
			recordBackendFailedOutcome(ctx, e.telemetry, exp.metricFailureSignalAttr, err)
		}
		decision := e.recordBackendResultHealthOnly(ctx, exp, duration, err, true)
		if err != nil && decision.endpointLocal && !decision.failOpen && !endpointListContains(decision.eligible, exp.endpoint) {
			e.loadBalancer.cleanupBackendWithoutDrain(ctx, exp.endpoint)
		}
		if err == nil {
			continue
		}

		errs = errors.Join(errs, err)
		metrics.Merge(failed, mds)
	}

	if failed.DataPointCount() > 0 {
		return consumererror.NewMetrics(errs, failed)
	}

	return errs
}

func (e *metricExporterImp) recordBackendResult(ctx context.Context, we *wrappedExporter, duration time.Duration, err error, updateEndpointHealth bool) endpointHealthFailureDecision {
	return e.recordBackendResultWithDrain(ctx, we, duration, err, updateEndpointHealth, true)
}

func (e *metricExporterImp) recordBackendResultWithoutDrain(ctx context.Context, we *wrappedExporter, duration time.Duration, err error, updateEndpointHealth bool) endpointHealthFailureDecision {
	return e.recordBackendResultWithDrain(ctx, we, duration, err, updateEndpointHealth, false)
}

func (e *metricExporterImp) recordBackendResultWithDrain(ctx context.Context, we *wrappedExporter, duration time.Duration, err error, updateEndpointHealth, drainRemoved bool) endpointHealthFailureDecision {
	recordBackendTimeout(ctx, e.telemetry, we.metricRequestAttr, err)
	e.telemetry.LoadbalancerBackendLatency.Record(ctx, duration.Milliseconds(), metric.WithAttributeSet(we.endpointAttr))
	if err == nil {
		e.telemetry.LoadbalancerBackendOutcome.Add(ctx, 1, metric.WithAttributeSet(we.metricSuccessAttr))
		if updateEndpointHealth {
			e.loadBalancer.handleBackendSuccess(we.endpoint)
		}
		return endpointHealthFailureDecision{}
	}

	e.telemetry.LoadbalancerBackendOutcome.Add(ctx, 1, metric.WithAttributeSet(we.metricFailureAttr))
	e.logger.Debug("failed to export metrics", zap.Error(err))
	if !updateEndpointHealth {
		return endpointHealthFailureDecision{}
	}
	if drainRemoved {
		return e.loadBalancer.handleBackendFailure(ctx, we.endpoint, err)
	}
	return e.loadBalancer.handleBackendFailureWithoutDrain(ctx, we.endpoint, err)
}

func (e *metricExporterImp) recordBackendResultHealthOnly(ctx context.Context, we *wrappedExporter, duration time.Duration, err error, updateEndpointHealth bool) endpointHealthFailureDecision {
	recordBackendTimeout(ctx, e.telemetry, we.metricRequestAttr, err)
	e.telemetry.LoadbalancerBackendLatency.Record(ctx, duration.Milliseconds(), metric.WithAttributeSet(we.endpointAttr))
	if err == nil {
		e.telemetry.LoadbalancerBackendOutcome.Add(ctx, 1, metric.WithAttributeSet(we.metricSuccessAttr))
		if updateEndpointHealth {
			e.loadBalancer.handleBackendSuccess(we.endpoint)
		}
		return endpointHealthFailureDecision{}
	}

	e.telemetry.LoadbalancerBackendOutcome.Add(ctx, 1, metric.WithAttributeSet(we.metricFailureAttr))
	e.logger.Debug("failed to export metrics", zap.Error(err))
	if !updateEndpointHealth {
		return endpointHealthFailureDecision{}
	}
	return e.loadBalancer.handleBackendFailureHealthOnly(ctx, we.endpoint, err)
}

func wrapDirectMetricsRerouteError(err error, md pmetric.Metrics) error {
	if err == nil {
		return nil
	}
	var metricsErr consumererror.Metrics
	if errors.As(err, &metricsErr) {
		failed := pmetric.NewMetrics()
		appendMetricErrorData(failed, err)
		// A non-empty consumererror.Metrics payload is the authoritative failed subset.
		// Fall back to this batch only when the nested retryable error has no payload.
		if failed.DataPointCount() == 0 {
			metrics.Merge(failed, md)
			return consumererror.NewMetrics(err, failed)
		}
		return err
	}
	return consumererror.NewMetrics(err, md)
}

func splitMetricsByResourceServiceName(md pmetric.Metrics) (map[string]pmetric.Metrics, []error) {
	results := map[string]pmetric.Metrics{}
	var errs []error

	for i := 0; i < md.ResourceMetrics().Len(); i++ {
		rm := md.ResourceMetrics().At(i)

		svc, ok := rm.Resource().Attributes().Get(string(conventions.ServiceNameKey))
		if !ok {
			errs = append(errs, fmt.Errorf("unable to get service name from resource metric with attributes: %v", rm.Resource().Attributes().AsRaw()))
			continue
		}

		newMD := pmetric.NewMetrics()
		rmClone := newMD.ResourceMetrics().AppendEmpty()
		rm.CopyTo(rmClone)

		key := svc.Str()
		existing, ok := results[key]
		if ok {
			metrics.Merge(existing, newMD)
		} else {
			results[key] = newMD
		}
	}

	return results, errs
}

func splitMetricsByResourceID(md pmetric.Metrics) map[string]pmetric.Metrics {
	results := map[string]pmetric.Metrics{}

	for i := 0; i < md.ResourceMetrics().Len(); i++ {
		rm := md.ResourceMetrics().At(i)

		newMD := pmetric.NewMetrics()
		rmClone := newMD.ResourceMetrics().AppendEmpty()
		rm.CopyTo(rmClone)

		key := identity.OfResource(rm.Resource()).String()
		existing, ok := results[key]
		if ok {
			metrics.Merge(existing, newMD)
		} else {
			results[key] = newMD
		}
	}

	return results
}

// splitMetricsByMetricName moves metric payloads out of md into per-name results.
// Callers must treat md as consumed after this returns.
func splitMetricsByMetricName(md pmetric.Metrics) map[string]pmetric.Metrics {
	results := map[string]pmetric.Metrics{}

	for i := 0; i < md.ResourceMetrics().Len(); i++ {
		rm := md.ResourceMetrics().At(i)

		for j := 0; j < rm.ScopeMetrics().Len(); j++ {
			sm := rm.ScopeMetrics().At(j)

			for k := 0; k < sm.Metrics().Len(); k++ {
				m := sm.Metrics().At(k)
				key := m.Name()

				newMD, mClone := cloneMetricWithoutType(rm, sm, m)
				m.MoveTo(mClone)

				existing, ok := results[key]
				if ok {
					mergeMetricChunksByMove(existing, newMD)
				} else {
					results[key] = newMD
				}
			}
		}
	}

	return results
}

func splitMetricsByStreamID(md pmetric.Metrics) map[string]pmetric.Metrics {
	results := map[string]pmetric.Metrics{}

	for i := 0; i < md.ResourceMetrics().Len(); i++ {
		rm := md.ResourceMetrics().At(i)
		res := rm.Resource()

		for j := 0; j < rm.ScopeMetrics().Len(); j++ {
			sm := rm.ScopeMetrics().At(j)
			scope := sm.Scope()

			for k := 0; k < sm.Metrics().Len(); k++ {
				m := sm.Metrics().At(k)
				metricID := identity.OfResourceMetric(res, scope, m)

				forEachMetricDataPoint(rm, sm, m, func(dp attrPoint, newMD pmetric.Metrics) {
					key := identity.OfStream(metricID, dp).String()
					appendMetricsByKey(results, key, newMD)
				})
			}
		}
	}

	return results
}

func splitMetricsByAttributes(md pmetric.Metrics, attrs []string) map[string]pmetric.Metrics {
	results := map[string]pmetric.Metrics{}

	for i := 0; i < md.ResourceMetrics().Len(); i++ {
		rm := md.ResourceMetrics().At(i)
		resourceAttrs := rm.Resource().Attributes()

		var baseResourceKeyBuilder strings.Builder
		pendingResourceAttrs := make([]string, 0, len(attrs))
		for _, attr := range attrs {
			if val, ok := resourceAttrs.Get(attr); ok {
				baseResourceKeyBuilder.WriteString(buildAttributeRoutingKeyValue(attr, val))
				continue
			}

			pendingResourceAttrs = append(pendingResourceAttrs, attr)
		}
		baseResourceKey := baseResourceKeyBuilder.String()

		if len(pendingResourceAttrs) == 0 {
			// All split attributes are on resource, so no per-scope/datapoint keying.
			newMD := pmetric.NewMetrics()
			rmClone := newMD.ResourceMetrics().AppendEmpty()
			rm.CopyTo(rmClone)
			appendMetricsByKey(results, baseResourceKey, newMD)
			continue
		}

		for j := 0; j < rm.ScopeMetrics().Len(); j++ {
			sm := rm.ScopeMetrics().At(j)
			scopeAttrs := sm.Scope().Attributes()

			var baseScopeKeyBuilder strings.Builder
			baseScopeKeyBuilder.WriteString(baseResourceKey)
			pendingScopeAttrs := make([]string, 0, len(pendingResourceAttrs))
			for _, attr := range pendingResourceAttrs {
				if val, ok := scopeAttrs.Get(attr); ok {
					baseScopeKeyBuilder.WriteString(buildAttributeRoutingKeyValue(attr, val))
					continue
				}

				pendingScopeAttrs = append(pendingScopeAttrs, attr)
			}
			baseScopeKey := baseScopeKeyBuilder.String()

			if len(pendingScopeAttrs) == 0 {
				// All split attributes are on resource/scope, so no per-datapoint keying.
				newMD := pmetric.NewMetrics()
				rmClone := newMD.ResourceMetrics().AppendEmpty()
				rm.Resource().CopyTo(rmClone.Resource())
				rmClone.SetSchemaUrl(rm.SchemaUrl())

				smClone := rmClone.ScopeMetrics().AppendEmpty()
				sm.CopyTo(smClone)

				appendMetricsByKey(results, baseScopeKey, newMD)
				continue
			}

			for k := 0; k < sm.Metrics().Len(); k++ {
				m := sm.Metrics().At(k)

				forEachMetricDataPoint(rm, sm, m, func(dp attrPoint, newMD pmetric.Metrics) {
					var key strings.Builder
					key.WriteString(baseScopeKey)
					dpAttrs := dp.Attributes()
					for _, attr := range pendingScopeAttrs {
						if val, ok := dpAttrs.Get(attr); ok {
							key.WriteString(buildAttributeRoutingKeyValue(attr, val))
						} else {
							key.WriteString(buildAttributeRoutingKey(attr))
						}
					}

					appendMetricsByKey(results, key.String(), newMD)
				})
			}
		}
	}

	return results
}

func forEachMetricDataPoint(rm pmetric.ResourceMetrics, sm pmetric.ScopeMetrics, m pmetric.Metric, fn func(dp attrPoint, md pmetric.Metrics)) {
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		gauge := m.Gauge()
		for i := 0; i < gauge.DataPoints().Len(); i++ {
			dp := gauge.DataPoints().At(i)

			newMD, mClone := cloneMetricWithoutType(rm, sm, m)
			gaugeClone := mClone.SetEmptyGauge()

			dpClone := gaugeClone.DataPoints().AppendEmpty()
			dp.CopyTo(dpClone)

			fn(dp, newMD)
		}
	case pmetric.MetricTypeSum:
		sum := m.Sum()
		for i := 0; i < sum.DataPoints().Len(); i++ {
			dp := sum.DataPoints().At(i)

			newMD, mClone := cloneMetricWithoutType(rm, sm, m)
			sumClone := mClone.SetEmptySum()
			sumClone.SetIsMonotonic(sum.IsMonotonic())
			sumClone.SetAggregationTemporality(sum.AggregationTemporality())

			dpClone := sumClone.DataPoints().AppendEmpty()
			dp.CopyTo(dpClone)

			fn(dp, newMD)
		}
	case pmetric.MetricTypeHistogram:
		histogram := m.Histogram()
		for i := 0; i < histogram.DataPoints().Len(); i++ {
			dp := histogram.DataPoints().At(i)

			newMD, mClone := cloneMetricWithoutType(rm, sm, m)
			histogramClone := mClone.SetEmptyHistogram()
			histogramClone.SetAggregationTemporality(histogram.AggregationTemporality())

			dpClone := histogramClone.DataPoints().AppendEmpty()
			dp.CopyTo(dpClone)

			fn(dp, newMD)
		}
	case pmetric.MetricTypeExponentialHistogram:
		expHistogram := m.ExponentialHistogram()
		for i := 0; i < expHistogram.DataPoints().Len(); i++ {
			dp := expHistogram.DataPoints().At(i)

			newMD, mClone := cloneMetricWithoutType(rm, sm, m)
			expHistogramClone := mClone.SetEmptyExponentialHistogram()
			expHistogramClone.SetAggregationTemporality(expHistogram.AggregationTemporality())

			dpClone := expHistogramClone.DataPoints().AppendEmpty()
			dp.CopyTo(dpClone)

			fn(dp, newMD)
		}
	case pmetric.MetricTypeSummary:
		summary := m.Summary()
		for i := 0; i < summary.DataPoints().Len(); i++ {
			dp := summary.DataPoints().At(i)

			newMD, mClone := cloneMetricWithoutType(rm, sm, m)
			sumClone := mClone.SetEmptySummary()

			dpClone := sumClone.DataPoints().AppendEmpty()
			dp.CopyTo(dpClone)

			fn(dp, newMD)
		}
	}
}

type attrPoint interface {
	Attributes() pcommon.Map
}

func appendMetricsByKey(results map[string]pmetric.Metrics, key string, mds pmetric.Metrics) {
	if existing, ok := results[key]; ok {
		metrics.Merge(existing, mds)
	} else {
		results[key] = mds
	}
}

func cloneMetricWithoutType(rm pmetric.ResourceMetrics, sm pmetric.ScopeMetrics, m pmetric.Metric) (md pmetric.Metrics, mClone pmetric.Metric) {
	md = pmetric.NewMetrics()

	rmClone := md.ResourceMetrics().AppendEmpty()
	rm.Resource().CopyTo(rmClone.Resource())
	rmClone.SetSchemaUrl(rm.SchemaUrl())

	smClone := rmClone.ScopeMetrics().AppendEmpty()
	sm.Scope().CopyTo(smClone.Scope())
	smClone.SetSchemaUrl(sm.SchemaUrl())

	mClone = smClone.Metrics().AppendEmpty()
	mClone.SetName(m.Name())
	mClone.SetDescription(m.Description())
	mClone.SetUnit(m.Unit())

	return md, mClone
}

func mergeMetricsMapValues(batches map[string]pmetric.Metrics) pmetric.Metrics {
	merged := pmetric.NewMetrics()
	for _, md := range batches {
		metrics.Merge(merged, md)
	}
	return merged
}
