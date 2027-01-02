// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package loadbalancingexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter"

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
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
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/metric"
	conventions "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.uber.org/multierr"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/exp/metrics/identity"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/batchpersignal"
)

const (
	pseudoAttrLogSeverity = "log.severity"
	pseudoAttrLogBody     = "log.body"
)

var _ exporter.Logs = (*logExporterImp)(nil)

type logExporterImp struct {
	loadBalancer           *loadBalancer
	batcher                *logBatcher
	centralQueue           *centralQueue
	centralQueueMembership *centralQueueMembership
	centralCodec           *queuePayloadCodec
	centralStorageID       *component.ID
	centralExporterID      component.ID
	centralStorage         *centralQueueStorage
	centralCompression     QueuePayloadCompression
	maxRetryAge            time.Duration
	fallbackExporterID     *component.ID
	fallbackConfig         map[string]any
	fallbackSettings       exporter.Settings
	fallback               exporter.Logs
	fallbackOTLPAck        bool
	routingKey             routingKey
	routingAttrs           []string

	logger                       *zap.Logger
	started                      atomic.Bool
	telemetry                    *metadata.TelemetryBuilder
	ignoreTraceID                bool
	recordStripingEnabled        bool
	randomTraceID                func() pcommon.TraceID
	centralQueueByteBatching     bool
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

// Create new logs exporter
func newLogsExporter(params exporter.Settings, cfg component.Config) (*logExporterImp, error) {
	if c := cfg.(*Config); c.BackendSubset.Enabled && !c.LogRouting.IgnoreTraceID {
		return nil, errors.New("backend_subset requires log_routing.ignore_trace_id=true")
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
			return exporterFactory.CreateLogs(ctx, oParams, &oCfg)
		}
		oCfg.ClientConfig.Middlewares = append(append([]configmiddleware.Config(nil), oCfg.ClientConfig.Middlewares...), configmiddleware.Config{ID: centralQueueAckMiddlewareID})
		child, createErr := exporterFactory.CreateLogs(ctx, oParams, &oCfg)
		if createErr != nil {
			return nil, createErr
		}
		return centralQueueAckLogsExporter{Logs: child}, nil
	}

	lb, err := newLoadBalancerForSignal(params.Logger, cfg, cfFunc, telemetry, backendRequestSignalLogs)
	if err != nil {
		return nil, err
	}

	logExporter := &logExporterImp{
		centralStorageID:             cfg.(*Config).CentralQueue.StorageID,
		centralExporterID:            params.ID,
		centralCompression:           cfg.(*Config).CentralQueue.PayloadCompression,
		maxRetryAge:                  cfg.(*Config).CentralQueue.MaxRetryAge,
		fallbackExporterID:           cfg.(*Config).CentralQueue.FallbackExporter,
		fallbackConfig:               cfg.(*Config).CentralQueue.FallbackConfig,
		fallbackSettings:             params,
		loadBalancer:                 lb,
		telemetry:                    telemetry,
		logger:                       params.Logger,
		ignoreTraceID:                cfg.(*Config).LogRouting.IgnoreTraceID,
		recordStripingEnabled:        cfg.(*Config).LogRouting.RecordStripingEnabled,
		randomTraceID:                random,
		centralQueueByteBatching:     cfg.(*Config).centralQueueByteBatchingEnabled(),
		centralQueueLaneCount:        cfg.(*Config).CentralQueue.LaneCount,
		centralQueueLanes:            newCentralQueueLaneController(cfg.(*Config).CentralQueue),
		centralQueueConsumers:        newCentralQueueConsumerController(cfg.(*Config).CentralQueue.NumConsumers, cfg.(*Config).CentralQueue.TargetCompressedBytes, cfg.(*Config).CentralQueue.ActiveLoadBalancerReplicas),
		centralQueueBackendLimiter:   newCentralQueueBackendLimiter(),
		centralQueueNumConsumers:     cfg.(*Config).CentralQueue.NumConsumers,
		centralQueueActiveLBReplicas: cfg.(*Config).CentralQueue.ActiveLoadBalancerReplicas,
	}
	switch cfg.(*Config).RoutingKey {
	case traceIDRoutingStr, "":
		// Logs keep trace ID routing by default; other keys are opt-in.
		logExporter.routingKey = traceIDRouting
	case svcRoutingStr:
		logExporter.routingKey = svcRouting
	case resourceRoutingStr:
		logExporter.routingKey = resourceRouting
	case attrRoutingStr:
		logExporter.routingKey = attrRouting
		logExporter.routingAttrs = cfg.(*Config).RoutingAttributes
	default:
		return nil, fmt.Errorf("unsupported routing_key: %q", cfg.(*Config).RoutingKey)
	}
	if logExporter.routingKey != traceIDRouting && cfg.(*Config).CentralQueue.Enabled {
		return nil, fmt.Errorf("routing_key %q is not supported for logs with central_queue enabled", cfg.(*Config).RoutingKey)
	}
	if logExporter.routingKey != traceIDRouting && cfg.(*Config).BackendSubset.Enabled {
		return nil, fmt.Errorf("routing_key %q is not supported for logs with backend_subset enabled", cfg.(*Config).RoutingKey)
	}
	if logExporter.maxRetryAge == 0 {
		logExporter.maxRetryAge = defaultCentralQueueMaxRetryAge
	}
	if cfg.(*Config).CentralQueue.Enabled {
		centralCfg := cfg.(*Config).CentralQueue
		logExporter.centralQueueConsumers.legacyOnUnknownMembership = centralCfg.LoadBalancerDNS != nil
		logExporter.centralQueueMembership, err = centralQueueMembershipFromConfig(centralCfg, params.Logger)
		if err != nil {
			return nil, err
		}
		centralTelemetry, telemetryErr := newCentralQueueTelemetry(params.TelemetrySettings, signalKindLogs)
		if telemetryErr != nil {
			return nil, telemetryErr
		}
		lb.recoveryTelemetry = centralTelemetry
		logExporter.centralQueue = newCentralQueue(centralQueueSettings{
			maxCompressedBytes:            centralCfg.MaxCompressedBytes,
			maxInflightUncompressedBytes:  centralCfg.MaxInflightUncompressedBytes,
			maxUncompressedBatchBytes:     centralCfg.MaxUncompressedBatchBytes,
			maxUncompressedLogRecordBytes: centralCfg.MaxUncompressedLogRecordBytes,
			targetCompressedBytes:         centralCfg.TargetCompressedBytes,
			maxBatchDelay:                 centralCfg.MaxBatchDelay,
			shutdownTimeout:               centralCfg.ShutdownTimeout,
			maxReadyWindows:               centralQueueReadyWindowLimit(centralCfg.NumConsumers),
			forceScheduleAge:              centralCfg.ForceScheduleAge,
			telemetry:                     centralTelemetry,
			logger:                        params.Logger,
		})
		logExporter.centralCodec = newQueuePayloadCodec(centralCfg.PayloadCompression, cfg.(*Config).PayloadCodec.Zstd)
	}
	if cfg.(*Config).LogBatcher.Enabled {
		logBatcherCfg := cfg.(*Config).LogBatcher
		logExporter.batcher, err = newLogBatcher(
			params.Logger,
			params.TelemetrySettings,
			logBatcherSettings{
				maxRecords:         logBatcherCfg.MaxRecords,
				maxBytes:           logBatcherCfg.MaxBytes,
				flushInterval:      logBatcherCfg.FlushInterval,
				payloadCompression: logBatcherCfg.PayloadCompression,
				zstd:               cfg.(*Config).PayloadCodec.Zstd,
			},
			logExporter.consumeBatcherFlush,
			logExporter.rerouteDrainBatch,
		)
		if err != nil {
			return nil, err
		}
		lb.onExporterRemove = func(ctx context.Context, endpoint string, exp *wrappedExporter) error {
			return logExporter.batcher.Remove(ctx, endpoint, exp)
		}
	}

	return logExporter, nil
}

func (*logExporterImp) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

func (e *logExporterImp) Start(ctx context.Context, host component.Host) (resultErr error) {
	defer func() {
		if resultErr != nil && e.fallback != nil {
			resultErr = errors.Join(resultErr, e.fallback.Shutdown(ctx))
			e.fallback = nil
		}
	}()
	if err := e.startFallback(ctx, host); err != nil {
		if e.centralCodec != nil {
			err = errors.Join(err, e.centralCodec.Close())
		}
		return err
	}
	if e.centralStorageID != nil {
		var err error
		e.centralStorage, err = openCentralQueueStorage(ctx, host, *e.centralStorageID, e.centralExporterID, signalKindLogs, e.centralQueue.settings.telemetry, e.logger)
		if err != nil {
			return err
		}
		items, loadErr := e.centralStorage.load(ctx, e.centralCompression, e.centralQueue.settings.maxCompressedBytes)
		if loadErr == nil {
			for i := range items {
				if e.centralQueue.itemExceedsUncompressedLimit(items[i]) {
					loadErr = e.centralStorage.pause("replay", "capacity", errors.New("retained durable payload exceeds configured decode capacity"))
					break
				}
				if _, decodeErr := decodeCentralQueueLogsItem(items[i], e.centralCodec); decodeErr != nil {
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

func (e *logExporterImp) startCentralQueueConsumers(ctx context.Context) {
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

func (e *logExporterImp) Shutdown(ctx context.Context) error {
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
			if e.fallback != nil {
				err = errors.Join(err, e.fallback.Shutdown(ctx))
			}
			err = errors.Join(err, e.centralCodec.Close())
			if e.centralStorage != nil {
				err = errors.Join(err, e.centralStorage.client.Close(context.WithoutCancel(ctx)))
			}
		} else {
			go func() {
				e.centralWG.Wait()
				e.centralQueue.admissions.Wait()
				if e.fallback != nil {
					if closeErr := e.fallback.Shutdown(context.Background()); closeErr != nil {
						e.logger.Warn("failed to shut down central queue fallback", zap.Error(closeErr))
					}
				}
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

func (e *logExporterImp) ConsumeLogs(ctx context.Context, ld plog.Logs) error {
	if !e.started.Load() {
		return errExporterIsStopping
	}
	if e.centralQueue != nil {
		return e.consumeLogsCentralQueue(ctx, ld)
	}
	if e.batcher == nil {
		if e.routingKey != traceIDRouting {
			return e.consumeLogDirect(ctx, ld, 0)
		}
		if e.ignoreTraceID && e.centralQueueByteBatching {
			return e.consumeLog(ctx, ld)
		}

		var errs error
		batches := batchpersignal.SplitLogs(ld)
		for _, batch := range batches {
			errs = multierr.Append(errs, e.consumeLog(ctx, batch))
		}
		return errs
	}

	return e.consumeLogsBatched(ctx, ld)
}

func (e *logExporterImp) consumeLogsCentralQueue(ctx context.Context, ld plog.Logs) error {
	splitter, err := newCentralQueueLogSplitter(e, centralQueueEffectiveLogsBatchLimit(e.centralQueue.settings), time.Now())
	if err != nil {
		e.centralQueue.settings.telemetry.recordRoutingKeyFailure(ctx)
		e.logger.Warn("failed to build central log queue routing snapshot", zap.Error(err))
		return err
	}
	err = splitter.consume(ctx, ld)
	if errors.Is(err, errCentralQueueBalancedLaneRoutingKeySearch) {
		e.centralQueue.settings.telemetry.recordRoutingKeyFailure(ctx)
		if splitter.routingSnapshot == nil {
			// No-affinity snapshot failures already warn once per immutable ring.
			e.logger.Warn("failed to route central log queue batch", zap.Error(err))
		}
	}
	if errors.Is(err, errCentralQueueRequestTooLarge) {
		return consumererror.NewPermanent(err)
	}
	return err
}

func (e *logExporterImp) effectiveCentralQueueLaneCount(now time.Time) int {
	if e.ignoreTraceID && e.loadBalancer != nil {
		if count, ok := e.loadBalancer.centralQueueLogRoutingEndpointCount(); ok {
			return count
		}
	}
	if !e.ignoreTraceID {
		return centralQueueStableLaneCount(e.centralQueueLanes, e.centralQueueLaneCount)
	}
	consumerCount, consumerKnown := centralQueueEffectiveConsumersForLanes(e.centralQueueConsumers, e.centralQueueNumConsumers, centralQueueRoutableBackendCount(e.loadBalancer))
	return centralQueueEffectiveLaneCount(e.centralQueueLanes, e.centralQueueLaneCount, e.loadBalancer, consumerCount, consumerKnown, now)
}

func (e *logExporterImp) observeCentralQueueLaneBytes(compressedBytes int, now time.Time) {
	if e.centralQueue == nil {
		return
	}
	if !e.ignoreTraceID {
		e.centralQueue.settings.telemetry.recordEffectiveLanes(context.Background(), int64(centralQueueStableLaneCount(e.centralQueueLanes, e.centralQueueLaneCount)))
		return
	}
	observeCentralQueueLaneBytes(e.centralQueue.settings.telemetry, e.centralQueueLanes, e.centralQueueLaneCount, compressedBytes, now)
}

func (e *logExporterImp) observeCentralQueueLaneAssignment(lanes int) {
	if e.centralQueue == nil {
		return
	}
	e.centralQueue.settings.telemetry.recordEffectiveLanes(context.Background(), int64(lanes))
}

func (e *logExporterImp) runCentralQueue(ctx context.Context) {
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
		fallbackAdmission := false
		lease, err := e.centralQueue.leaseWithAcquire(ctx, func(queueCompressedBytes int64, window centralQueueWindow) (func(), bool) {
			var acquired bool
			useFallback := e.fallback != nil && e.hasAgedLogs(window, time.Now())
			if useFallback {
				// A worker outage must not block the independent fallback path.
				acquired = e.acquireFallbackConsumer(ctx)
			} else {
				acquired = tryAcquireCentralQueueConsumer(ctx, &e.centralActiveConsumers, e.centralQueueConsumers, e.centralQueue, e.loadBalancer, queueCompressedBytes)
			}
			if !acquired {
				return nil, false
			}
			fallbackAdmission = useFallback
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
			e.logger.Warn("failed to lease central log queue item", zap.Error(err))
			continue
		}
		// Admission runs outside the queue lock. Another consumer can replace
		// the selected window with fresh work on the same routing key. A raw
		// fallback permit must never authorize that replacement's worker send.
		if fallbackAdmission && !e.hasAgedLogs(lease.window, time.Now()) {
			if deferErr := lease.deferReady(time.Now()); deferErr != nil {
				e.logger.Warn("failed to reschedule fresh central queue logs", zap.Error(deferErr))
			}
			lease.releaseConsumer()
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

		if e.hasAgedLogs(lease.window, time.Now()) {
			if e.fallback != nil {
				aged, fresh := e.splitAgedLease(lease, time.Now())
				if aged != nil {
					e.sendFallback(ctx, aged)
				}
				if fresh == nil {
					lease.releaseConsumer()
					continue
				}
				// Fresh ownership must reacquire normal worker admission. It
				// cannot inherit the raw fallback concurrency allowance.
				if deferErr := fresh.deferReady(time.Now()); deferErr != nil {
					e.logger.Warn("failed to reschedule fresh central queue logs", zap.Error(deferErr))
				}
				fresh.releaseConsumer()
				continue
			}
			e.recordFallback(ctx, e.agedLogCount(lease.window, time.Now()), "fallback_not_configured", nil)
		}

		acquiredBackend, backendAvailable := tryAcquireCentralQueueBackendForWindow(e.loadBalancer, e.centralQueueBackendLimiter, lease.window, e.ignoreTraceID)
		if !backendAvailable {
			lease.releaseConsumer()
			if deferErr := lease.deferReady(time.Now()); deferErr != nil {
				e.logger.Warn("failed to defer central log queue item while backend send slot is full", zap.Error(deferErr))
			}
			continue
		}
		attemptCtx := ctx
		var acknowledgement centralQueueOTLPAck
		if e.centralStorage != nil {
			attemptCtx = context.WithValue(ctx, centralQueueAckContextKey{}, &acknowledgement)
		}
		err = e.consumeCentralQueueLogWindowWithBackend(attemptCtx, lease.window, acquiredBackend)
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
			e.logger.Warn("dropping central log queue item after permanent export error", zap.Error(err))
			lease.done()
			lease.releaseConsumer()
			continue
		}
		if requeueErr := lease.requeue(time.Now()); requeueErr != nil {
			e.logger.Warn("failed to requeue central log queue item", zap.Error(requeueErr), zap.Error(err))
		}
		lease.releaseConsumer()
	}
}

func (e *logExporterImp) consumeCentralQueueLogItem(ctx context.Context, item centralQueueItem) error {
	return e.consumeCentralQueueLogWindow(ctx, centralQueueWindow{
		routingKey:        item.routingKey,
		items:             []centralQueueItem{item},
		compressedBytes:   item.compressedBytes,
		uncompressedBytes: item.uncompressedBytes,
		count:             item.count,
	})
}

func (e *logExporterImp) consumeCentralQueueLogWindow(ctx context.Context, window centralQueueWindow) error {
	return e.consumeCentralQueueLogWindowWithBackend(ctx, window, nil)
}

func (e *logExporterImp) consumeCentralQueueLogWindowWithBackend(ctx context.Context, window centralQueueWindow, acquiredBackend *centralQueueAcquiredBackend) error {
	spilled := acquiredBackend != nil && acquiredBackend.spilled
	return e.consumeCentralQueueLogWindowAttempt(ctx, window, 0, acquiredBackend, spilled)
}

func (e *logExporterImp) consumeCentralQueueLogWindowAttempt(ctx context.Context, window centralQueueWindow, rerouteAttempt int, acquiredBackend *centralQueueAcquiredBackend, spilled bool) error {
	var le *wrappedExporter
	var backendLease *centralQueueBackendLease
	if acquiredBackend != nil {
		le = acquiredBackend.exporter
		backendLease = acquiredBackend.lease
	} else {
		var err error
		var endpoint string
		le, endpoint, err = e.loadBalancer.exporterAndEndpointForQueueAttempt(window.routingKey, window.maxAttempt)
		if err != nil {
			return err
		}
		if spilled && rerouteAttempt > 0 && e.centralQueueBackendLimiter != nil {
			// Return a failed spill to the scheduler rather than occupying a
			// consumer while its original home backend is still busy.
			if !e.centralQueueBackendLimiter.tryAcquire(endpoint, window.oldestEnqueuedAt) {
				return errors.New("central queue reroute backend is busy")
			}
			backendLease = &centralQueueBackendLease{limiter: e.centralQueueBackendLimiter, endpoint: endpoint, oldestEnqueuedAt: window.oldestEnqueuedAt}
		} else {
			backendLease, err = e.centralQueueBackendLimiter.acquire(ctx, endpoint, window.oldestEnqueuedAt)
			if err != nil {
				return err
			}
		}
	}

	ld := plog.NewLogs()
	decodedAny := false
	corruptPayloads := 0
	droppedItems := 0
	var firstDecodeErr error
	for i := range window.items {
		item := window.items[i]
		itemLogs, err := decodeCentralQueueLogsItem(item, e.centralCodec)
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
		mergeLogChunksByMove(ld, itemLogs)
		decodedAny = true
	}
	if corruptPayloads > 0 {
		e.logger.Error(
			"dropping invalid central log queue payloads",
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
	decision, err := e.consumeBatchWithDecision(ctx, le, ld, logFlushReasonDirect, true, false, false)
	backendLease.release()
	if errors.Is(err, errLogBatcherExporterStopping) && directRerouteAttemptAllowed(e.loadBalancer, rerouteAttempt) {
		rerouteErr := e.consumeCentralQueueLogWindowAttempt(ctx, window, rerouteAttempt+1, nil, spilled)
		e.loadBalancer.recordBackendReroute(ctx, "logs", endpointFailureExporterStopping, rerouteErr)
		return rerouteErr
	}
	if err != nil && shouldRerouteDirectFailure(e.loadBalancer, le.endpoint, decision, rerouteAttempt) {
		rerouteErr := e.consumeCentralQueueLogWindowAttempt(ctx, window, rerouteAttempt+1, nil, spilled)
		e.loadBalancer.recordBackendReroute(ctx, "logs", decision.reason, rerouteErr)
		return rerouteErr
	}
	return err
}

// endpointBatch holds logs grouped for a single backend endpoint,
// with resource/scope structures properly deduplicated.
type endpointBatch struct {
	logs plog.Logs
	exp  *wrappedExporter
}

// consumeLogsBatched routes each log record to its target endpoint via the
// load balancer, grouping records into per-endpoint plog.Logs that preserve
// the original resource/scope hierarchy. This avoids the N×resource/scope
// duplication that per-record wrapping would cause in the batcher.
func (e *logExporterImp) consumeLogsBatched(ctx context.Context, ld plog.Logs) error {
	batches, errs := e.groupLogsByEndpoint(ld)
	return multierr.Append(errs, e.enqueueEndpointBatches(ctx, batches, true))
}

func (e *logExporterImp) groupLogsByEndpoint(ld plog.Logs) (map[string]*endpointBatch, error) {
	batches := make(map[string]*endpointBatch)
	emptyTraceFallbackKeys := make(map[[2]int]pcommon.TraceID)
	var errs error

	if e.routingKey != traceIDRouting {
		for routingID, lds := range e.splitLogsByRoutingKey(ld) {
			le, endpoint, err := e.loadBalancer.exporterAndEndpoint([]byte(routingID))
			if err != nil {
				errs = multierr.Append(errs, err)
				continue
			}
			ep := endpointWithPort(endpoint)
			batch, ok := batches[ep]
			if !ok {
				batch = &endpointBatch{logs: plog.NewLogs(), exp: le}
				batches[ep] = batch
			}
			batch.exp = le
			mergeLogs(batch.logs, lds)
		}
		return batches, errs
	}

	for i := 0; i < ld.ResourceLogs().Len(); i++ {
		rl := ld.ResourceLogs().At(i)
		for j := 0; j < rl.ScopeLogs().Len(); j++ {
			sl := rl.ScopeLogs().At(j)
			for k := 0; k < sl.LogRecords().Len(); k++ {
				rec := sl.LogRecords().At(k)

				balancingKey := e.routingKeyForLogRecord(rec, [2]int{i, j}, emptyTraceFallbackKeys)

				le, endpoint, err := e.loadBalancer.exporterAndEndpoint(balancingKey[:])
				if err != nil {
					errs = multierr.Append(errs, err)
					continue
				}
				ep := endpointWithPort(endpoint)
				batch, ok := batches[ep]
				if !ok {
					batch = &endpointBatch{logs: plog.NewLogs(), exp: le}
					batches[ep] = batch
				}
				batch.exp = le
				insertLogRecord(batch.logs, rl, sl, rec)
			}
		}
	}

	return batches, errs
}

func (e *logExporterImp) enqueueEndpointBatches(ctx context.Context, batches map[string]*endpointBatch, retryOnStopping bool) error {
	var errs error

	for ep, batch := range batches {
		err := e.batcher.Enqueue(ctx, ep, batch.exp, batch.logs)
		if errors.Is(err, errLogBatcherExporterStopping) && retryOnStopping {
			reroutedBatches, rerouteErr := e.groupLogsByEndpoint(batch.logs)
			errs = multierr.Append(errs, rerouteErr)
			errs = multierr.Append(errs, e.enqueueEndpointBatches(ctx, reroutedBatches, false))
			continue
		}
		if err != nil {
			errs = multierr.Append(errs, err)
		}
	}

	return errs
}

func (e *logExporterImp) consumeLog(ctx context.Context, ld plog.Logs) error {
	return e.consumeLogDirect(ctx, ld, 0)
}

func (e *logExporterImp) consumeLogDirect(ctx context.Context, ld plog.Logs, rerouteAttempt int) error {
	if e.routingKey != traceIDRouting {
		return e.consumeLogsByRoutingKey(ctx, ld, rerouteAttempt)
	}
	balancingKey := e.routingKeyForLogs(ld)

	le, _, err := e.loadBalancer.exporterAndEndpoint(balancingKey[:])
	if err != nil {
		return err
	}

	var retryLogs plog.Logs
	if directRerouteAttemptAllowed(e.loadBalancer, rerouteAttempt) {
		retryLogs = plog.NewLogs()
		ld.CopyTo(retryLogs)
	}
	return e.consumeLogDirectAttempt(ctx, le, ld, retryLogs, rerouteAttempt)
}

func (e *logExporterImp) consumeLogDirectAttempt(ctx context.Context, le *wrappedExporter, ld, retryLogs plog.Logs, rerouteAttempt int) error {
	decision, err := e.consumeBatchWithDecision(ctx, le, ld, logFlushReasonDirect, true, true, false)
	if errors.Is(err, errLogBatcherExporterStopping) && directRerouteAttemptAllowed(e.loadBalancer, rerouteAttempt) {
		rerouteErr := e.consumeLogDirect(ctx, retryLogs, rerouteAttempt+1)
		e.loadBalancer.recordBackendReroute(ctx, "logs", endpointFailureExporterStopping, rerouteErr)
		return rerouteErr
	}
	if err != nil && shouldRerouteDirectFailure(e.loadBalancer, le.endpoint, decision, rerouteAttempt) {
		rerouteErr := e.consumeLogDirect(ctx, retryLogs, rerouteAttempt+1)
		e.loadBalancer.recordBackendReroute(ctx, "logs", decision.reason, rerouteErr)
		return rerouteErr
	}
	return err
}

func (e *logExporterImp) consumeBatch(ctx context.Context, le *wrappedExporter, ld plog.Logs, reason string) error {
	_, err := e.consumeBatchWithDecision(ctx, le, ld, reason, false, true, false)
	return err
}

func (e *logExporterImp) consumeBatcherFlush(ctx context.Context, le *wrappedExporter, ld plog.Logs, reason string) error {
	decision, err := e.consumeBatchWithDecision(ctx, le, ld, reason, reason != logFlushReasonShutdown, false, true)
	if errors.Is(err, errLogBatcherExporterStopping) && reason != logFlushReasonShutdown && directRerouteAttemptAllowed(e.loadBalancer, 0) {
		return logBatcherRerouteableError{
			err: err,
			recordReroute: func(ctx context.Context, rerouteErr error) {
				e.loadBalancer.recordBackendReroute(ctx, "logs", endpointFailureExporterStopping, rerouteErr)
			},
		}
	}
	if err != nil && shouldRerouteDirectFailure(e.loadBalancer, le.endpoint, decision, 0) {
		e.loadBalancer.cleanupBackendWithoutDrain(ctx, le.endpoint)
		return logBatcherRerouteableError{
			err: err,
			recordReroute: func(ctx context.Context, rerouteErr error) {
				e.loadBalancer.recordBackendReroute(ctx, "logs", decision.reason, rerouteErr)
			},
		}
	}
	return err
}

type logBatcherRerouteableError struct {
	err           error
	recordReroute func(context.Context, error)
}

func (e logBatcherRerouteableError) Error() string {
	return e.err.Error()
}

func (e logBatcherRerouteableError) Unwrap() error {
	return e.err
}

func (e logBatcherRerouteableError) RecordReroute(ctx context.Context, err error) {
	if e.recordReroute != nil {
		e.recordReroute(ctx, err)
	}
}

func (e *logExporterImp) rerouteDrainBatch(ctx context.Context, ld plog.Logs, reason string) error {
	if reason == logFlushReasonShutdown || !directRerouteAttemptAllowed(e.loadBalancer, 0) {
		return errLogBatcherExporterStopping
	}
	batches, errs := e.groupLogsByEndpoint(ld)
	for _, batch := range batches {
		decision, err := e.consumeBatchWithDecision(ctx, batch.exp, batch.logs, reason, true, false, true)
		if err != nil && decision.endpointLocal && !decision.failOpen && !endpointListContains(decision.eligible, batch.exp.endpoint) {
			e.loadBalancer.cleanupBackendWithoutDrain(ctx, batch.exp.endpoint)
		}
		errs = multierr.Append(errs, err)
	}
	return errs
}

func (e *logExporterImp) consumeBatchWithDecision(ctx context.Context, le *wrappedExporter, ld plog.Logs, reason string, updateEndpointHealth, drainRemoved, healthOnly bool) (endpointHealthFailureDecision, error) {
	var started bool
	if reason == logFlushReasonDirect || reason == logFlushReasonResolverChange || reason == logFlushReasonShutdown {
		started = le.forceStartConsume()
	} else {
		started = le.tryStartConsume()
	}
	if !started {
		return endpointHealthFailureDecision{}, errLogBatcherExporterStopping
	}
	var backendErr error
	defer func() {
		le.doneConsume()
		if e.centralQueue != nil {
			e.loadBalancer.recordBackendConnectionResult(ctx, le, backendErr)
		}
	}()

	recordLogBackendRequest(ctx, e.telemetry, le.logSignalAttr, le.logRequestAttr, ld)
	numRecords := ld.LogRecordCount()
	start := time.Now()
	err := e.consumeBackendLogs(ctx, le, ld)
	backendErr = err
	duration := time.Since(start)
	if numRecords > 0 || err != nil {
		recordBackendFailedOutcome(ctx, e.telemetry, le.logFailureSignalAttr, err)
	}
	recordBackendTimeout(ctx, e.telemetry, le.logRequestAttr, err)
	e.telemetry.LoadbalancerBackendLatency.Record(ctx, duration.Milliseconds(), metric.WithAttributeSet(le.endpointAttr))
	if err == nil {
		e.telemetry.LoadbalancerBackendOutcome.Add(ctx, 1, metric.WithAttributeSet(le.logSuccessAttr))
		if numRecords > 0 {
			e.telemetry.LoadbalancerBackendOutcome.Add(ctx, 0, metric.WithAttributeSet(le.logFailureAttr))
		}
		if updateEndpointHealth {
			e.loadBalancer.handleBackendSuccess(le.endpoint)
		}
		return endpointHealthFailureDecision{}, nil
	}

	e.telemetry.LoadbalancerBackendOutcome.Add(ctx, 1, metric.WithAttributeSet(le.logFailureAttr))
	e.logger.Debug("failed to export log", zap.Error(err))
	if !updateEndpointHealth {
		return endpointHealthFailureDecision{}, err
	}
	if healthOnly {
		return e.loadBalancer.handleBackendFailureHealthOnly(ctx, le.endpoint, err), err
	}
	if drainRemoved {
		return e.loadBalancer.handleBackendFailure(ctx, le.endpoint, err), err
	}
	return e.loadBalancer.handleBackendFailureWithoutDrain(ctx, le.endpoint, err), err
}

func (e *logExporterImp) consumeBackendLogs(ctx context.Context, le *wrappedExporter, ld plog.Logs) error {
	attrs := metric.WithAttributeSet(le.endpointAttr)
	e.telemetry.LoadbalancerBackendLogRequestsInFlight.Add(ctx, 1, attrs)
	defer e.telemetry.LoadbalancerBackendLogRequestsInFlight.Add(ctx, -1, attrs)
	return le.ConsumeLogs(ctx, ld)
}

// insertLogRecord adds a log record into the destination plog.Logs, reusing
// existing ResourceLogs/ScopeLogs entries when their attributes match. This
// avoids creating duplicate resource/scope hierarchies for records that share
// the same origin.
func insertLogRecord(dest plog.Logs, srcRL plog.ResourceLogs, srcSL plog.ScopeLogs, rec plog.LogRecord) {
	targetRL := findOrCreateResourceLogs(dest, srcRL)
	targetSL := findOrCreateScopeLogs(targetRL, srcSL)
	rec.CopyTo(targetSL.LogRecords().AppendEmpty())
}

func findOrCreateResourceLogs(dest plog.Logs, src plog.ResourceLogs) plog.ResourceLogs {
	srcRes := src.Resource()
	for i := 0; i < dest.ResourceLogs().Len(); i++ {
		rl := dest.ResourceLogs().At(i)
		if resourceLogsMatches(rl, src) {
			return rl
		}
	}
	rl := dest.ResourceLogs().AppendEmpty()
	srcRes.CopyTo(rl.Resource())
	rl.SetSchemaUrl(src.SchemaUrl())
	return rl
}

func findOrCreateScopeLogs(rl plog.ResourceLogs, src plog.ScopeLogs) plog.ScopeLogs {
	srcScope := src.Scope()
	for i := 0; i < rl.ScopeLogs().Len(); i++ {
		sl := rl.ScopeLogs().At(i)
		if scopeLogsMatches(sl, src) {
			return sl
		}
	}
	sl := rl.ScopeLogs().AppendEmpty()
	srcScope.CopyTo(sl.Scope())
	sl.SetSchemaUrl(src.SchemaUrl())
	return sl
}

func (e *logExporterImp) routingKeyForLogRecord(rec plog.LogRecord, scopeKey [2]int, emptyTraceFallbackKeys map[[2]int]pcommon.TraceID) pcommon.TraceID {
	if !e.ignoreTraceID {
		traceID := rec.TraceID()
		if traceID != pcommon.NewTraceIDEmpty() {
			return traceID
		}
	}

	balancingKey := emptyTraceFallbackKeys[scopeKey]
	if balancingKey == pcommon.NewTraceIDEmpty() {
		balancingKey = e.nextRandomTraceID()
		emptyTraceFallbackKeys[scopeKey] = balancingKey
	}
	return balancingKey
}

func (e *logExporterImp) routingKeyForLogs(ld plog.Logs) pcommon.TraceID {
	if !e.ignoreTraceID {
		traceID := traceIDFromLogs(ld)
		if traceID != pcommon.NewTraceIDEmpty() {
			return traceID
		}
	}
	return e.nextRandomTraceID()
}

func (e *logExporterImp) nextRandomTraceID() pcommon.TraceID {
	if e.randomTraceID == nil {
		return random()
	}
	return e.randomTraceID()
}

// splitLogsByRoutingKey groups logs by the configured non-trace routing key.
func (e *logExporterImp) splitLogsByRoutingKey(ld plog.Logs) map[string]plog.Logs {
	switch e.routingKey {
	case svcRouting:
		return splitLogsByServiceName(ld)
	case resourceRouting:
		return splitLogsByResourceID(ld)
	case attrRouting:
		return splitLogsByAttributes(ld, e.routingAttrs)
	default:
		return splitLogsByTraceID(ld)
	}
}

// consumeLogsByRoutingKey sends logs to the backend chosen by the configured
// routing key, merging groups that map to the same backend.
func (e *logExporterImp) consumeLogsByRoutingKey(ctx context.Context, ld plog.Logs, rerouteAttempt int) error {
	byExporter := map[*wrappedExporter]plog.Logs{}
	for routingID, lds := range e.splitLogsByRoutingKey(ld) {
		le, _, err := e.loadBalancer.exporterAndEndpoint([]byte(routingID))
		if err != nil {
			return err
		}
		if existing, ok := byExporter[le]; ok {
			mergeLogs(existing, lds)
		} else {
			byExporter[le] = lds
		}
	}

	var errs error
	for le, lds := range byExporter {
		var retryLogs plog.Logs
		if directRerouteAttemptAllowed(e.loadBalancer, rerouteAttempt) {
			retryLogs = plog.NewLogs()
			lds.CopyTo(retryLogs)
		}
		errs = multierr.Append(errs, e.consumeLogDirectAttempt(ctx, le, lds, retryLogs, rerouteAttempt))
	}
	return errs
}

func splitLogsByServiceName(ld plog.Logs) map[string]plog.Logs {
	results := make(map[string]plog.Logs, ld.ResourceLogs().Len())

	for i := 0; i < ld.ResourceLogs().Len(); i++ {
		rm := ld.ResourceLogs().At(i)

		// A resource without a service name is routed by the hash of its resource
		// attributes (as with routing_key "resource") instead of one shared key.
		// This keeps each resource on one backend and spreads them over all backends.
		var key string
		if svc, ok := rm.Resource().Attributes().Get(string(conventions.ServiceNameKey)); ok && svc.Str() != "" {
			key = svc.Str()
		} else {
			key = identity.OfResource(rm.Resource()).String()
		}

		existing, ok := results[key]
		if ok {
			rm.CopyTo(existing.ResourceLogs().AppendEmpty())
		} else {
			newLD := plog.NewLogs()
			rm.CopyTo(newLD.ResourceLogs().AppendEmpty())
			results[key] = newLD
		}
	}

	return results
}

func splitLogsByResourceID(ld plog.Logs) map[string]plog.Logs {
	results := make(map[string]plog.Logs, ld.ResourceLogs().Len())

	for i := 0; i < ld.ResourceLogs().Len(); i++ {
		rm := ld.ResourceLogs().At(i)

		key := identity.OfResource(rm.Resource()).String()
		existing, ok := results[key]
		if ok {
			rm.CopyTo(existing.ResourceLogs().AppendEmpty())
		} else {
			newLD := plog.NewLogs()
			rm.CopyTo(newLD.ResourceLogs().AppendEmpty())
			results[key] = newLD
		}
	}

	return results
}

// splitLogsByTraceID splits logs per-record by trace ID, so records with
// different trace IDs within the same ResourceLogs are routed to different
// backends. Records without a trace ID get a random key to avoid hot-spotting
// a single backend.
func splitLogsByTraceID(ld plog.Logs) map[string]plog.Logs {
	results := make(map[string]plog.Logs)

	for i := 0; i < ld.ResourceLogs().Len(); i++ {
		rl := ld.ResourceLogs().At(i)

		for j := 0; j < rl.ScopeLogs().Len(); j++ {
			sl := rl.ScopeLogs().At(j)

			// Group log records by trace ID within this scope.
			type scopeBatch struct {
				rl plog.ResourceLogs
			}
			batches := make(map[string]*scopeBatch)

			for k := 0; k < sl.LogRecords().Len(); k++ {
				lr := sl.LogRecords().At(k)
				traceID := lr.TraceID()
				var key string
				if traceID.IsEmpty() {
					key = randomTraceID().String()
				} else {
					key = traceID.String()
				}

				sb, ok := batches[key]
				if !ok {
					// First record with this trace ID in this scope —
					// create a new ResourceLogs with resource + scope copied.
					var logs plog.Logs
					existing, found := results[key]
					if found {
						logs = existing
					} else {
						logs = plog.NewLogs()
						results[key] = logs
					}
					newRL := logs.ResourceLogs().AppendEmpty()
					rl.Resource().CopyTo(newRL.Resource())
					newRL.SetSchemaUrl(rl.SchemaUrl())
					newSL := newRL.ScopeLogs().AppendEmpty()
					sl.Scope().CopyTo(newSL.Scope())
					newSL.SetSchemaUrl(sl.SchemaUrl())
					sb = &scopeBatch{rl: newRL}
					batches[key] = sb
				}

				tgt := sb.rl.ScopeLogs().At(sb.rl.ScopeLogs().Len() - 1).LogRecords().AppendEmpty()
				lr.CopyTo(tgt)
			}
		}
	}

	return results
}

// splitLogsByAttributes splits logs per-record, building a routing key from
// resource → scope → log record attributes (including pseudo attributes
// log.severity and log.body). This mirrors the metrics exporter pattern where
// routing goes down to the deepest supported element when attributes are not
// fully resolved at higher levels.
func splitLogsByAttributes(ld plog.Logs, attrs []string) map[string]plog.Logs {
	results := make(map[string]plog.Logs)
	var rKey strings.Builder

	for i := 0; i < ld.ResourceLogs().Len(); i++ {
		rl := ld.ResourceLogs().At(i)
		resourceAttrs := rl.Resource().Attributes()

		var baseResourceKeyBuilder strings.Builder
		pendingResourceAttrs := make([]string, 0, len(attrs))
		for _, a := range attrs {
			if val, ok := resourceAttrs.Get(a); ok {
				baseResourceKeyBuilder.WriteString(buildAttributeRoutingKeyValue(a, val))
				continue
			}
			pendingResourceAttrs = append(pendingResourceAttrs, a)
		}
		baseResourceKey := baseResourceKeyBuilder.String()

		if len(pendingResourceAttrs) == 0 || rl.ScopeLogs().Len() == 0 {
			existing, ok := results[baseResourceKey]
			if ok {
				rl.CopyTo(existing.ResourceLogs().AppendEmpty())
			} else {
				newLD := plog.NewLogs()
				rl.CopyTo(newLD.ResourceLogs().AppendEmpty())
				results[baseResourceKey] = newLD
			}
			continue
		}

		for j := 0; j < rl.ScopeLogs().Len(); j++ {
			sl := rl.ScopeLogs().At(j)
			scopeAttrs := sl.Scope().Attributes()

			var baseScopeKeyBuilder strings.Builder
			baseScopeKeyBuilder.WriteString(baseResourceKey)
			pendingScopeAttrs := make([]string, 0, len(pendingResourceAttrs))
			for _, a := range pendingResourceAttrs {
				if val, ok := scopeAttrs.Get(a); ok {
					baseScopeKeyBuilder.WriteString(buildAttributeRoutingKeyValue(a, val))
					continue
				}
				pendingScopeAttrs = append(pendingScopeAttrs, a)
			}
			baseScopeKey := baseScopeKeyBuilder.String()

			if len(pendingScopeAttrs) == 0 {
				appendLogScope(results, baseScopeKey, rl, sl)
				continue
			}

			type recordBatch struct {
				rl plog.ResourceLogs
			}
			batches := make(map[string]*recordBatch)

			for k := 0; k < sl.LogRecords().Len(); k++ {
				lr := sl.LogRecords().At(k)
				rKey.Reset()
				rKey.WriteString(baseScopeKey)

				for _, a := range pendingScopeAttrs {
					if a == pseudoAttrLogSeverity {
						rKey.WriteString(buildAttributeRoutingKeyStrValue(a, lr.SeverityText()))
						continue
					}
					if a == pseudoAttrLogBody {
						rKey.WriteString(buildAttributeRoutingKeyStrValue(a, lr.Body().AsString()))
						continue
					}
					if val, ok := lr.Attributes().Get(a); ok {
						rKey.WriteString(buildAttributeRoutingKeyValue(a, val))
					} else {
						rKey.WriteString(buildAttributeRoutingKey(a))
					}
				}

				key := rKey.String()
				rb, ok := batches[key]
				if !ok {
					var logs plog.Logs
					existing, found := results[key]
					if found {
						logs = existing
					} else {
						logs = plog.NewLogs()
						results[key] = logs
					}
					newRL := logs.ResourceLogs().AppendEmpty()
					rl.Resource().CopyTo(newRL.Resource())
					newRL.SetSchemaUrl(rl.SchemaUrl())
					newSL := newRL.ScopeLogs().AppendEmpty()
					sl.Scope().CopyTo(newSL.Scope())
					newSL.SetSchemaUrl(sl.SchemaUrl())
					rb = &recordBatch{rl: newRL}
					batches[key] = rb
				}

				tgt := rb.rl.ScopeLogs().At(rb.rl.ScopeLogs().Len() - 1).LogRecords().AppendEmpty()
				lr.CopyTo(tgt)
			}
		}
	}

	return results
}

func randomTraceID() pcommon.TraceID {
	v1 := uint8(rand.IntN(256))
	v2 := uint8(rand.IntN(256))
	v3 := uint8(rand.IntN(256))
	v4 := uint8(rand.IntN(256))
	return [16]byte{v1, v2, v3, v4}
}

// appendLogScope adds a full scope to the results map under the given key,
// preserving resource and scope structure.
func appendLogScope(results map[string]plog.Logs, key string, rl plog.ResourceLogs, sl plog.ScopeLogs) {
	existing, ok := results[key]
	if !ok {
		existing = plog.NewLogs()
		results[key] = existing
	}
	newRL := existing.ResourceLogs().AppendEmpty()
	rl.Resource().CopyTo(newRL.Resource())
	newRL.SetSchemaUrl(rl.SchemaUrl())
	sl.CopyTo(newRL.ScopeLogs().AppendEmpty())
}

func traceIDFromLogs(ld plog.Logs) pcommon.TraceID {
	rl := ld.ResourceLogs()
	if rl.Len() == 0 {
		return pcommon.NewTraceIDEmpty()
	}

	sl := rl.At(0).ScopeLogs()
	if sl.Len() == 0 {
		return pcommon.NewTraceIDEmpty()
	}

	logs := sl.At(0).LogRecords()
	if logs.Len() == 0 {
		return pcommon.NewTraceIDEmpty()
	}

	return logs.At(0).TraceID()
}

func random() pcommon.TraceID {
	v1 := uint8(rand.IntN(256))
	v2 := uint8(rand.IntN(256))
	v3 := uint8(rand.IntN(256))
	v4 := uint8(rand.IntN(256))
	return [16]byte{v1, v2, v3, v4}
}
