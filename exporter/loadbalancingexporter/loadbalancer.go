// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package loadbalancingexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter"

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter/internal/metadata"
)

const (
	defaultPort = "4317"
)

var (
	errNoResolver                = errors.New("no resolvers specified for the exporter")
	errMultipleResolversProvided = errors.New("only one resolver should be specified")
)

type componentFactory func(ctx context.Context, endpoint string) (component.Component, error)

type loadBalancer struct {
	logger *zap.Logger
	host   component.Host

	res  resolver
	ring *hashRing

	componentFactory       componentFactory
	exporters              map[string]*wrappedExporter
	onExporterRemove       func(context.Context, string, *wrappedExporter) error
	telemetry              *metadata.TelemetryBuilder
	backendSignal          string
	reconnectAfterTimeouts int
	recoveryTelemetry      *centralQueueTelemetry
	endpointHealth         *endpointHealthManager
	activeProbe            EndpointHealthActiveProbeConfig
	activeProbeJitter      float64
	activeProbeFunc        func(context.Context, string) error

	stopped   bool
	cleanupMu sync.Mutex
	cleanupWG sync.WaitGroup
	probeWG   sync.WaitGroup
	probeStop context.CancelFunc

	updateLock                    sync.RWMutex
	cachedRoutableBackendCount    atomic.Int64
	hasCachedRoutableBackendCount atomic.Bool
}

// Create new load balancer
func newLoadBalancer(logger *zap.Logger, cfg component.Config, factory componentFactory, telemetry *metadata.TelemetryBuilder) (*loadBalancer, error) {
	return newLoadBalancerForSignal(logger, cfg, factory, telemetry, "")
}

func newLoadBalancerForSignal(logger *zap.Logger, cfg component.Config, factory componentFactory, telemetry *metadata.TelemetryBuilder, backendSignal string) (*loadBalancer, error) {
	oCfg := cfg.(*Config)

	count := 0
	if oCfg.Resolver.DNS.HasValue() {
		count++
	}
	if oCfg.Resolver.Static.HasValue() {
		count++
	}
	if oCfg.Resolver.AWSCloudMap.HasValue() {
		count++
	}
	if oCfg.Resolver.K8sSvc.HasValue() {
		count++
	}
	if count > 1 {
		return nil, errMultipleResolversProvided
	}

	var res resolver
	if oCfg.Resolver.Static.HasValue() {
		var err error
		res, err = newStaticResolver(
			oCfg.Resolver.Static.Get().Hostnames,
			telemetry,
		)
		if err != nil {
			return nil, err
		}
	}
	if oCfg.Resolver.DNS.HasValue() {
		dnsLogger := logger.With(zap.String("resolver", "dns"))

		var err error
		dnsResolver := oCfg.Resolver.DNS.Get()
		res, err = newDNSResolver(
			dnsLogger,
			dnsResolver.Hostname,
			dnsResolver.Port,
			dnsResolver.Interval,
			dnsResolver.Timeout,
			telemetry,
		)
		if err != nil {
			return nil, err
		}
	}
	if oCfg.Resolver.K8sSvc.HasValue() {
		k8sLogger := logger.With(zap.String("resolver", "k8s service"))

		// Pass nil client - it will be created during start() to allow validation outside k8s cluster
		k8sSvcResolver := oCfg.Resolver.K8sSvc.Get()
		var err error
		res, err = newK8sResolver(
			nil,
			k8sLogger,
			k8sSvcResolver.Service,
			k8sSvcResolver.Ports,
			k8sSvcResolver.Timeout,
			k8sSvcResolver.ReturnHostnames,
			telemetry,
		)
		if err != nil {
			return nil, err
		}
	}

	if oCfg.Resolver.AWSCloudMap.HasValue() {
		awsCloudMapLogger := logger.With(zap.String("resolver", "aws_cloud_map"))
		awsCloudMapResolver := oCfg.Resolver.AWSCloudMap.Get()
		var err error
		res, err = newCloudMapResolver(
			awsCloudMapLogger,
			&awsCloudMapResolver.NamespaceName,
			&awsCloudMapResolver.ServiceName,
			awsCloudMapResolver.Port,
			&awsCloudMapResolver.HealthStatus,
			awsCloudMapResolver.Interval,
			awsCloudMapResolver.Timeout,
			awsCloudMapResolver.OwnerAccount,
			telemetry,
		)
		if err != nil {
			return nil, err
		}
	}

	if res == nil {
		return nil, errNoResolver
	}

	backendSubset, err := newBackendSubsetSelector(oCfg.BackendSubset)
	if err != nil {
		return nil, err
	}
	healthSettings := endpointHealthSettingsFromConfig(oCfg.EndpointHealth)
	healthSettings.backendSubset = backendSubset

	activeProbeJitter := 0.0
	if oCfg.EndpointHealth.ActiveProbe.Enabled {
		activeProbeJitter, err = parseEndpointHealthActiveProbeJitter(oCfg.EndpointHealth.ActiveProbe.Jitter)
		if err != nil {
			return nil, err
		}
	}

	lb := &loadBalancer{
		logger:            logger,
		res:               res,
		componentFactory:  factory,
		exporters:         map[string]*wrappedExporter{},
		telemetry:         telemetry,
		endpointHealth:    newEndpointHealthManager(healthSettings),
		activeProbe:       oCfg.EndpointHealth.ActiveProbe,
		activeProbeJitter: activeProbeJitter,
	}
	lb.backendSignal = backendSignal
	if backendSignal == backendRequestSignalLogs && oCfg.CentralQueue.Enabled {
		lb.reconnectAfterTimeouts = oCfg.CentralQueue.effectiveReconnectAfterTimeouts()
	}
	return lb, nil
}

func (lb *loadBalancer) Start(ctx context.Context, host component.Host) (err error) {
	defer func() {
		// Exporters that never started skip Shutdown, so release the callbacks here.
		if err != nil && lb.telemetry != nil {
			lb.telemetry.Shutdown()
		}
	}()
	if err := lb.registerEndpointStateCallbacks(); err != nil {
		return err
	}
	lb.res.onChange(lb.onBackendChanges)
	lb.host = host
	if err := lb.res.start(ctx); err != nil {
		return err
	}
	lb.startEndpointHealthActiveProbeLoop()
	return nil
}

func (lb *loadBalancer) onBackendChanges(resolved []string) {
	lb.recordBackendCount(resolved)
	if lb.endpointHealth.enabled() {
		lb.onBackendChangesWithEndpointHealth(resolved)
		return
	}

	lb.updateLock.RLock()
	unchanged := lb.ring.hasNormalizedEndpoints(resolved)
	lb.updateLock.RUnlock()
	if unchanged {
		return
	}

	// TODO: set a timeout?
	ctx := context.Background()

	lb.updateLock.Lock()
	if !lb.installRingForEndpointsLocked(resolved) {
		lb.updateLock.Unlock()
		return
	}

	// add the missing exporters first
	lb.addMissingExporters(ctx, resolved)
	removed := lb.removeExtraExportersLocked(resolved)
	lb.refreshRoutableBackendCountLocked()
	lb.updateLock.Unlock()

	if len(removed) > 0 {
		lb.runCleanup(func() {
			lb.drainRemovedExporters(ctx, removed)
		})
	}
}

func (lb *loadBalancer) recordBackendCount(resolved []string) {
	if lb.telemetry == nil || lb.backendSignal == "" {
		return
	}
	lb.telemetry.LoadbalancerBackendCount.Record(
		context.Background(),
		int64(len(resolved)),
		backendRequestMetricOptions(backendRequestSignalAttributeSet(lb.backendSignal)),
	)
}

func (lb *loadBalancer) onBackendChangesWithEndpointHealth(resolved []string) {
	resolved = normalizeEndpoints(resolved)
	reconcile := lb.endpointHealth.reconcile(resolved)

	// TODO: set a timeout?
	ctx := context.Background()
	lb.recordEndpointHealthReconcile(ctx, reconcile)
	created := lb.createEndpointHealthMissingExporters(ctx, reconcile.eligible)

	lb.updateLock.Lock()
	duplicates, removed := lb.commitEndpointHealthResolverUpdateLocked(resolved, created)
	lb.updateLock.Unlock()

	lb.shutdownCreatedExporters(ctx, duplicates)
	if len(removed) > 0 {
		lb.runCleanup(func() {
			lb.drainRemovedExporters(ctx, removed)
		})
	}
}

func (lb *loadBalancer) commitEndpointHealthResolverUpdateLocked(resolved []string, created []createdExporter) ([]createdExporter, []removedExporter) {
	eligible := lb.endpointHealth.eligibleEndpointsNoRefresh()
	lb.installRingForEndpointsLocked(eligible)

	retained := resolved
	if lb.endpointHealth.backendSubsetEnabled() {
		retained = eligible
	}
	duplicates := lb.installCreatedExportersLocked(created, eligible)
	removed := lb.removeExtraExportersLocked(retained)
	lb.refreshRoutableBackendCountLocked()
	return duplicates, removed
}

func (lb *loadBalancer) removeBackendSubsetExtraExportersLocked(eligible []string) []removedExporter {
	if !lb.endpointHealth.backendSubsetEnabled() {
		return nil
	}
	return lb.removeExtraExportersLocked(eligible)
}

func (lb *loadBalancer) installRingLocked(ring *hashRing) {
	previous := lb.ring
	lb.ring = ring
	if lb.telemetry == nil {
		return
	}

	selected := 0
	if ring != nil {
		selected = len(ring.endpoints)
	}
	ctx := context.Background()
	lb.telemetry.LoadbalancerNumSelectedBackends.Record(ctx, int64(selected))

	if !lb.endpointHealth.backendSubsetEnabled() || previous == nil || len(previous.endpoints) == 0 || ring == nil {
		return
	}
	admitted := 0
	for _, endpoint := range ring.endpoints {
		if !slices.Contains(previous.endpoints, endpoint) {
			admitted++
		}
	}
	if admitted > 0 {
		lb.telemetry.LoadbalancerBackendSubsetDisplacementTotal.Add(ctx, int64(admitted))
	}
}

func (lb *loadBalancer) installRingForEndpointsLocked(endpoints []string) bool {
	if lb.ring.hasNormalizedEndpoints(endpoints) {
		return false
	}
	lb.installRingLocked(newHashRing(endpoints))
	return true
}

// centralQueueLogRoutingSnapshot captures the immutable assignment used for
// one no-affinity log consume batch. Its keys and usable lanes come from the
// same immutable ring, so a resolver update cannot remap a batch while splitting.
type centralQueueLogRoutingSnapshot struct {
	endpoints   []string
	routingKeys [][]byte
	usableLanes []uint32
	// A failed key search belongs to its lane, not the entire ring snapshot.
	routingKeyErrors map[uint32]error
}

func (lb *loadBalancer) centralQueueLogRoutingEndpointCount() (int, bool) {
	if lb == nil {
		return 0, false
	}
	lb.updateLock.RLock()
	defer lb.updateLock.RUnlock()
	if lb.ring == nil {
		return 0, false
	}
	return len(lb.ring.endpoints), true
}

func (lb *loadBalancer) centralQueueLogRoutingSnapshot() *centralQueueLogRoutingSnapshot {
	snapshot, _ := lb.centralQueueLogRoutingSnapshotWithError()
	return snapshot
}

func (lb *loadBalancer) centralQueueLogRoutingSnapshotWithError() (*centralQueueLogRoutingSnapshot, error) {
	if lb == nil {
		return nil, nil
	}

	lb.updateLock.RLock()
	ring := lb.ring
	lb.updateLock.RUnlock()
	if ring == nil {
		return nil, nil
	}
	ring.centralQueueLogSnapshotOnce.Do(func() {
		ring.centralQueueLogSnapshot, ring.centralQueueLogSnapshotErr = buildCentralQueueLogRoutingSnapshot(ring)
		if snapshot := ring.centralQueueLogSnapshot; snapshot != nil && len(snapshot.routingKeyErrors) > 0 && lb.logger != nil {
			lb.logger.Warn("central queue routing has unusable lanes",
				zap.Int("failed_lanes", len(snapshot.routingKeyErrors)),
				zap.Int("lanes", len(snapshot.endpoints)))
		}
	})
	return ring.centralQueueLogSnapshot, ring.centralQueueLogSnapshotErr
}

func buildCentralQueueLogRoutingSnapshot(ring *hashRing) (*centralQueueLogRoutingSnapshot, error) {
	snapshot := &centralQueueLogRoutingSnapshot{}
	if len(ring.endpoints) == 0 {
		return snapshot, nil
	}

	snapshot.endpoints = slices.Clone(ring.endpoints)
	snapshot.routingKeys = make([][]byte, len(snapshot.endpoints))
	for lane := range snapshot.endpoints {
		key := centralQueueBalancedLaneRoutingKeyForRing(ring, signalKindLogs, uint32(lane))
		if endpointWithPort(ring.endpointFor(key)) != endpointWithPort(snapshot.endpoints[lane]) {
			if snapshot.routingKeyErrors == nil {
				snapshot.routingKeyErrors = make(map[uint32]error)
			}
			snapshot.routingKeyErrors[uint32(lane)] = centralQueueBalancedLaneRoutingKeySearchError(signalKindLogs, uint32(lane), snapshot.endpoints[lane])
			continue
		}
		snapshot.routingKeys[lane] = slices.Clone(key)
		snapshot.usableLanes = append(snapshot.usableLanes, uint32(lane))
	}
	if len(snapshot.routingKeyErrors) == len(snapshot.routingKeys) {
		// Only a ring with no usable lane is a snapshot-wide failure.
		return snapshot, snapshot.routingKeyErrors[0]
	}
	return snapshot, nil
}

type removedExporter struct {
	endpoint string
	exporter *wrappedExporter
}

func (lb *loadBalancer) drainRemovedExporters(ctx context.Context, removed []removedExporter) {
	for _, removedExporter := range removed {
		if lb.onExporterRemove != nil {
			if err := lb.onExporterRemove(ctx, removedExporter.endpoint, removedExporter.exporter); err != nil {
				lb.logger.Error("failed to drain exporter before removal", zap.String("endpoint", removedExporter.endpoint), zap.Error(err))
			}
		}
		exp := removedExporter.exporter
		// Shutdown the exporter asynchronously to avoid blocking the resolver.
		lb.runCleanupAsync(func() {
			_ = exp.Shutdown(ctx)
		})
	}
}

func (lb *loadBalancer) beginCleanup() (func(), bool) {
	lb.cleanupMu.Lock()
	if lb.stopped {
		lb.cleanupMu.Unlock()
		return func() {}, false
	}
	lb.cleanupWG.Add(1)
	lb.cleanupMu.Unlock()

	return lb.cleanupWG.Done, true
}

func (lb *loadBalancer) runCleanup(fn func()) {
	done, _ := lb.beginCleanup()
	defer done()
	fn()
}

func (lb *loadBalancer) runCleanupAsync(fn func()) {
	done, async := lb.beginCleanup()
	if !async {
		fn()
		return
	}

	go func() {
		defer done()
		fn()
	}()
}

func (lb *loadBalancer) waitForAsyncCleanup(ctx context.Context) error {
	return waitForInflight(ctx, &lb.cleanupWG)
}

func (lb *loadBalancer) addMissingExporters(ctx context.Context, endpoints []string) {
	for _, endpoint := range endpoints {
		endpoint = endpointWithPort(endpoint)

		if _, exists := lb.exporters[endpoint]; !exists {
			exp, err := lb.componentFactory(ctx, endpoint)
			if err != nil {
				lb.logger.Error("failed to create new exporter for endpoint", zap.String("endpoint", endpoint), zap.Error(err))
				continue
			}
			we := newWrappedExporter(exp, endpoint)
			if err = we.Start(ctx, lb.host); err != nil {
				lb.logger.Error("failed to start new exporter for endpoint", zap.String("endpoint", endpoint), zap.Error(err))
				continue
			}
			lb.exporters[endpoint] = we
		}
	}
}

type createdExporter struct {
	endpoint string
	exporter *wrappedExporter
}

func (lb *loadBalancer) createMissingExporters(ctx context.Context, endpoints []string, forceCreate map[string]struct{}) []createdExporter {
	return lb.createMissingExportersWithGuard(ctx, endpoints, forceCreate, nil)
}

func (lb *loadBalancer) createEndpointHealthMissingExporters(ctx context.Context, endpoints []string) []createdExporter {
	return lb.createMissingExportersWithGuard(ctx, endpoints, nil, lb.endpointHealthCurrentlyEligible)
}

func (lb *loadBalancer) reconcileEndpointHealthExportersLocked(ctx context.Context, forceCreate map[string]struct{}) ([]createdExporter, []string) {
	eligible := lb.endpointHealth.eligibleEndpointsNoRefresh()
	created := lb.createMissingExportersWithGuardLocked(ctx, eligible, forceCreate, lb.endpointHealthCurrentlyEligible)

	eligible = lb.endpointHealth.eligibleEndpointsNoRefresh()
	createdEndpoints := make(map[string]struct{}, len(created))
	for _, createdExporter := range created {
		createdEndpoints[createdExporter.endpoint] = struct{}{}
	}
	missing := make([]string, 0, len(eligible))
	for _, endpoint := range eligible {
		endpoint = endpointWithPort(endpoint)
		if _, ok := createdEndpoints[endpoint]; ok {
			continue
		}
		if _, ok := lb.exporters[endpoint]; ok {
			continue
		}
		missing = append(missing, endpoint)
	}
	created = append(created, lb.createMissingExportersWithGuardLocked(ctx, missing, nil, lb.endpointHealthCurrentlyEligible)...)
	return created, lb.endpointHealth.eligibleEndpointsNoRefresh()
}

func (lb *loadBalancer) createMissingExportersWithGuard(ctx context.Context, endpoints []string, forceCreate map[string]struct{}, shouldCreate func(string) bool) []createdExporter {
	var created []createdExporter
	for _, endpoint := range endpoints {
		endpoint = endpointWithPort(endpoint)
		if shouldCreate != nil && !shouldCreate(endpoint) {
			continue
		}

		if _, force := forceCreate[endpoint]; !force {
			lb.updateLock.RLock()
			_, exists := lb.exporters[endpoint]
			lb.updateLock.RUnlock()
			if exists {
				continue
			}
		}

		exp, err := lb.componentFactory(ctx, endpoint)
		if err != nil {
			lb.logger.Error("failed to create new exporter for endpoint", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}
		if shouldCreate != nil && !shouldCreate(endpoint) {
			lb.shutdownSkippedExporter(ctx, endpoint, exp)
			continue
		}
		we := newWrappedExporter(exp, endpoint)
		if err = we.Start(ctx, lb.host); err != nil {
			lb.logger.Error("failed to start new exporter for endpoint", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}
		created = append(created, createdExporter{endpoint: endpoint, exporter: we})
	}
	return created
}

func (lb *loadBalancer) createMissingExportersWithGuardLocked(ctx context.Context, endpoints []string, forceCreate map[string]struct{}, shouldCreate func(string) bool) []createdExporter {
	var created []createdExporter
	for _, endpoint := range endpoints {
		endpoint = endpointWithPort(endpoint)
		if shouldCreate != nil && !shouldCreate(endpoint) {
			continue
		}

		if _, force := forceCreate[endpoint]; !force {
			if _, exists := lb.exporters[endpoint]; exists {
				continue
			}
		}

		exp, err := lb.componentFactory(ctx, endpoint)
		if err != nil {
			lb.logger.Error("failed to create new exporter for endpoint", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}
		if shouldCreate != nil && !shouldCreate(endpoint) {
			lb.shutdownSkippedExporter(ctx, endpoint, exp)
			continue
		}
		we := newWrappedExporter(exp, endpoint)
		if err = we.Start(ctx, lb.host); err != nil {
			lb.logger.Error("failed to start new exporter for endpoint", zap.String("endpoint", endpoint), zap.Error(err))
			lb.shutdownSkippedExporter(ctx, endpoint, exp)
			continue
		}
		created = append(created, createdExporter{endpoint: endpoint, exporter: we})
	}
	return created
}

func (lb *loadBalancer) endpointHealthCurrentlyEligible(endpoint string) bool {
	return lb.endpointHealth.currentlyEligible(endpoint)
}

func (lb *loadBalancer) routableBackendCount() int {
	if lb == nil {
		return 0
	}
	if lb.hasCachedRoutableBackendCount.Load() {
		return int(lb.cachedRoutableBackendCount.Load())
	}
	lb.updateLock.RLock()
	defer lb.updateLock.RUnlock()
	return lb.computeRoutableBackendCountLocked()
}

func (lb *loadBalancer) refreshRoutableBackendCountLocked() {
	lb.cachedRoutableBackendCount.Store(int64(lb.computeRoutableBackendCountLocked()))
	lb.hasCachedRoutableBackendCount.Store(true)
}

func (lb *loadBalancer) computeRoutableBackendCountLocked() int {
	if lb.ring == nil || len(lb.ring.items) == 0 {
		count := 0
		for _, exp := range lb.exporters {
			if exp != nil && !exp.isStopping() {
				count++
			}
		}
		return count
	}

	endpoints := make(map[string]struct{})
	for _, item := range lb.ring.items {
		endpoint := endpointWithPort(item.endpoint)
		exp, ok := lb.exporters[endpoint]
		if !ok {
			continue
		}
		if exp == nil || exp.isStopping() {
			continue
		}
		endpoints[endpoint] = struct{}{}
	}
	return len(endpoints)
}

func (lb *loadBalancer) shutdownSkippedExporter(ctx context.Context, endpoint string, exp component.Component) {
	lb.runCleanupAsync(func() {
		if err := exp.Shutdown(context.WithoutCancel(ctx)); err != nil {
			lb.logger.Error("failed to shutdown skipped exporter", zap.String("endpoint", endpoint), zap.Error(err))
		}
	})
}

func createdExporterExists(created []createdExporter, endpoint string) bool {
	return slices.ContainsFunc(created, func(created createdExporter) bool {
		return created.endpoint == endpointWithPort(endpoint)
	})
}

func (lb *loadBalancer) installCreatedExportersLocked(created []createdExporter, endpoints []string) []createdExporter {
	var duplicates []createdExporter
	eligible := make(map[string]struct{}, len(endpoints))
	for _, endpoint := range endpoints {
		eligible[endpointWithPort(endpoint)] = struct{}{}
	}
	for _, createdExporter := range created {
		if _, ok := eligible[createdExporter.endpoint]; !ok {
			createdExporter.exporter.markStopping()
			duplicates = append(duplicates, createdExporter)
			continue
		}
		if _, exists := lb.exporters[createdExporter.endpoint]; exists {
			createdExporter.exporter.markStopping()
			duplicates = append(duplicates, createdExporter)
			continue
		}
		lb.exporters[createdExporter.endpoint] = createdExporter.exporter
	}
	return duplicates
}

func (lb *loadBalancer) installEndpointHealthRingLocked(eligible []string) {
	installed := make([]string, 0, len(eligible))
	for _, endpoint := range eligible {
		endpoint = endpointWithPort(endpoint)
		exp, ok := lb.exporters[endpoint]
		if ok && exp != nil && !exp.isStopping() {
			installed = append(installed, endpoint)
		}
	}
	lb.installRingForEndpointsLocked(installed)
}

func (lb *loadBalancer) shutdownCreatedExporters(ctx context.Context, created []createdExporter) {
	for _, createdExporter := range created {
		exp := createdExporter.exporter
		lb.runCleanupAsync(func() {
			_ = exp.Shutdown(ctx)
		})
	}
}

func endpointWithPort(endpoint string) string {
	if endpoint == "" {
		return ""
	}
	if !strings.Contains(endpoint, ":") {
		endpoint = fmt.Sprintf("%s:%s", endpoint, defaultPort)
	}
	return endpoint
}

func normalizeEndpoints(endpoints []string) []string {
	normalized := make([]string, 0, len(endpoints))
	seen := make(map[string]struct{}, len(endpoints))
	for _, endpoint := range endpoints {
		endpoint = endpointWithPort(endpoint)
		if endpoint == "" {
			continue
		}
		if _, ok := seen[endpoint]; ok {
			continue
		}
		seen[endpoint] = struct{}{}
		normalized = append(normalized, endpoint)
	}
	sort.Strings(normalized)
	return normalized
}

func (lb *loadBalancer) removeExtraExportersLocked(endpoints []string) []removedExporter {
	endpointsWithPort := make([]string, len(endpoints))
	for i, e := range endpoints {
		endpointsWithPort[i] = endpointWithPort(e)
	}

	var removed []removedExporter
	for existing := range lb.exporters {
		if !slices.Contains(endpointsWithPort, existing) {
			exp := lb.exporters[existing]
			exp.markStopping()
			delete(lb.exporters, existing)
			removed = append(removed, removedExporter{endpoint: existing, exporter: exp})
		}
	}

	return removed
}

func (lb *loadBalancer) handleBackendFailure(ctx context.Context, endpoint string, err error) endpointHealthFailureDecision {
	return lb.handleBackendFailureWithDrain(ctx, endpoint, err, true)
}

func (lb *loadBalancer) handleBackendFailureWithoutDrain(ctx context.Context, endpoint string, err error) endpointHealthFailureDecision {
	return lb.handleBackendFailureWithDrain(ctx, endpoint, err, false)
}

func (lb *loadBalancer) handleBackendFailureHealthOnly(ctx context.Context, endpoint string, err error) endpointHealthFailureDecision {
	endpoint = endpointWithPort(endpoint)
	decision := lb.endpointHealth.markFailure(endpoint, err)
	lb.recordEndpointFailureDecision(ctx, endpoint, decision)
	if !shouldCommitEndpointHealthFailure(endpoint, decision) {
		return decision
	}

	forceCreate := map[string]struct{}{}
	if endpointListContains(decision.eligible, endpoint) {
		forceCreate[endpoint] = struct{}{}
	}
	created := lb.createMissingExporters(ctx, decision.eligible, forceCreate)

	lb.updateLock.Lock()
	eligible := lb.endpointHealth.eligibleEndpointsNoRefresh()
	lb.installRingForEndpointsLocked(eligible)
	var removed []removedExporter
	if createdExporterExists(created, endpoint) {
		if exp, ok := lb.exporters[endpoint]; ok {
			exp.markStopping()
			delete(lb.exporters, endpoint)
			removed = append(removed, removedExporter{endpoint: endpoint, exporter: exp})
		}
	}
	duplicates := lb.installCreatedExportersLocked(created, eligible)
	removed = append(removed, lb.removeBackendSubsetExtraExportersLocked(eligible)...)
	lb.refreshRoutableBackendCountLocked()
	lb.updateLock.Unlock()

	lb.shutdownCreatedExporters(ctx, duplicates)
	if len(removed) > 0 {
		lb.runCleanupAsync(func() {
			lb.drainRemovedExporters(context.WithoutCancel(ctx), removed)
		})
	}
	return decision
}

func (lb *loadBalancer) handleBackendProbeFailure(ctx context.Context, endpoint string, _ error) endpointHealthFailureDecision {
	endpoint = endpointWithPort(endpoint)
	lb.updateLock.Lock()
	decision := lb.endpointHealth.markProbeFailure(endpoint)
	lb.recordEndpointFailureDecision(ctx, endpoint, decision)
	if !shouldCommitEndpointHealthFailure(endpoint, decision) {
		lb.updateLock.Unlock()
		return decision
	}

	forceCreate := map[string]struct{}{}
	if endpointListContains(decision.eligible, endpoint) {
		forceCreate[endpoint] = struct{}{}
	}
	created, eligible := lb.reconcileEndpointHealthExportersLocked(ctx, forceCreate)
	var removed []removedExporter
	endpointEligible := endpointListContains(eligible, endpoint)
	if exp, ok := lb.exporters[endpoint]; ok && (!endpointEligible || createdExporterExists(created, endpoint)) {
		exp.markStopping()
		delete(lb.exporters, endpoint)
		removed = append(removed, removedExporter{endpoint: endpoint, exporter: exp})
	}
	duplicates := lb.installCreatedExportersLocked(created, eligible)
	removed = append(removed, lb.removeBackendSubsetExtraExportersLocked(eligible)...)
	lb.installEndpointHealthRingLocked(eligible)
	lb.refreshRoutableBackendCountLocked()
	lb.updateLock.Unlock()

	lb.shutdownCreatedExporters(ctx, duplicates)
	if len(removed) > 0 {
		lb.runCleanupAsync(func() {
			lb.drainRemovedExporters(context.WithoutCancel(ctx), removed)
		})
	}
	return decision
}

func (lb *loadBalancer) handleBackendProbeSuccess(ctx context.Context, endpoint string) endpointHealthSuccessDecision {
	if !lb.endpointHealth.enabled() {
		return endpointHealthSuccessDecision{}
	}

	endpoint = endpointWithPort(endpoint)
	lb.updateLock.Lock()
	decision := lb.endpointHealth.markProbeSuccess(endpoint)
	if !decision.recovered {
		lb.updateLock.Unlock()
		return decision
	}
	lb.recordEndpointUnquarantine(ctx, endpoint, decision.reason)
	created, eligible := lb.reconcileEndpointHealthExportersLocked(ctx, nil)
	duplicates := lb.installCreatedExportersLocked(created, eligible)
	removed := lb.removeBackendSubsetExtraExportersLocked(eligible)
	lb.installEndpointHealthRingLocked(eligible)
	lb.refreshRoutableBackendCountLocked()
	lb.updateLock.Unlock()

	lb.shutdownCreatedExporters(ctx, duplicates)
	if len(removed) > 0 {
		lb.runCleanup(func() {
			lb.drainRemovedExporters(ctx, removed)
		})
	}
	return decision
}

func (lb *loadBalancer) cleanupBackendWithoutDrain(ctx context.Context, endpoint string) {
	endpoint = endpointWithPort(endpoint)
	lb.updateLock.Lock()
	var removed []removedExporter
	if exp, ok := lb.exporters[endpoint]; ok {
		exp.markStopping()
		delete(lb.exporters, endpoint)
		removed = append(removed, removedExporter{endpoint: endpoint, exporter: exp})
	}
	lb.refreshRoutableBackendCountLocked()
	lb.updateLock.Unlock()
	if len(removed) > 0 {
		lb.runCleanupAsync(func() {
			lb.drainRemovedExporters(context.WithoutCancel(ctx), removed)
		})
	}
}

func (lb *loadBalancer) handleBackendFailureWithDrain(ctx context.Context, endpoint string, err error, drainRemoved bool) endpointHealthFailureDecision {
	endpoint = endpointWithPort(endpoint)
	decision := lb.endpointHealth.markFailure(endpoint, err)
	lb.recordEndpointFailureDecision(ctx, endpoint, decision)
	if !shouldCommitEndpointHealthFailure(endpoint, decision) {
		return decision
	}

	forceCreate := map[string]struct{}{}
	if endpointListContains(decision.eligible, endpoint) {
		forceCreate[endpoint] = struct{}{}
	}
	created := lb.createMissingExporters(ctx, decision.eligible, forceCreate)

	lb.updateLock.Lock()
	eligible := lb.endpointHealth.eligibleEndpointsNoRefresh()
	lb.installRingForEndpointsLocked(eligible)
	var removed []removedExporter
	endpointEligible := endpointListContains(eligible, endpoint)
	if exp, ok := lb.exporters[endpoint]; ok && (!endpointEligible || createdExporterExists(created, endpoint)) {
		exp.markStopping()
		delete(lb.exporters, endpoint)
		removed = append(removed, removedExporter{endpoint: endpoint, exporter: exp})
	}
	duplicates := lb.installCreatedExportersLocked(created, eligible)
	removed = append(removed, lb.removeBackendSubsetExtraExportersLocked(eligible)...)
	lb.refreshRoutableBackendCountLocked()
	lb.updateLock.Unlock()

	lb.shutdownCreatedExporters(ctx, duplicates)
	if drainRemoved {
		if len(removed) > 0 {
			lb.runCleanup(func() {
				lb.drainRemovedExporters(ctx, removed)
			})
		}
	} else if len(removed) > 0 {
		lb.runCleanupAsync(func() {
			lb.drainRemovedExporters(context.WithoutCancel(ctx), removed)
		})
	}
	return decision
}

func shouldCommitEndpointHealthFailure(endpoint string, decision endpointHealthFailureDecision) bool {
	if decision.quarantined {
		return true
	}
	return decision.endpointLocal && !decision.failOpen && !endpointListContains(decision.eligible, endpoint)
}

func endpointListContains(endpoints []string, endpoint string) bool {
	endpoint = endpointWithPort(endpoint)
	return slices.ContainsFunc(endpoints, func(candidate string) bool {
		return endpointWithPort(candidate) == endpoint
	})
}

func (lb *loadBalancer) handleBackendSuccess(endpoint string) {
	if !lb.endpointHealth.enabled() {
		return
	}

	endpoint = endpointWithPort(endpoint)
	decision := lb.endpointHealth.markSuccessDecision(endpoint)
	if !decision.recovered {
		return
	}
	ctx := context.Background()
	lb.recordEndpointUnquarantine(ctx, endpoint, decision.reason)
	created := lb.createMissingExporters(ctx, decision.eligible, nil)

	lb.updateLock.Lock()
	eligible := lb.endpointHealth.eligibleEndpointsNoRefresh()
	lb.installRingForEndpointsLocked(eligible)
	duplicates := lb.installCreatedExportersLocked(created, eligible)
	removed := lb.removeBackendSubsetExtraExportersLocked(eligible)
	lb.refreshRoutableBackendCountLocked()
	lb.updateLock.Unlock()

	lb.shutdownCreatedExporters(ctx, duplicates)
	if len(removed) > 0 {
		lb.runCleanup(func() {
			lb.drainRemovedExporters(ctx, removed)
		})
	}
}

func (lb *loadBalancer) refreshExpiredEndpointHealth(ctx context.Context) {
	if !lb.endpointHealth.quarantineRefreshDue() {
		return
	}

	refresh := lb.endpointHealth.refreshExpiredQuarantines()
	if len(refresh.recovered) == 0 && !refresh.failOpenStarted {
		return
	}
	for _, recovered := range refresh.recovered {
		lb.recordEndpointUnquarantine(ctx, recovered.endpoint, recovered.reason)
	}
	if refresh.failOpenStarted {
		lb.recordEndpointFailOpen(ctx)
	}

	created := lb.createMissingExporters(ctx, refresh.eligible, nil)
	lb.updateLock.Lock()
	eligible := lb.endpointHealth.eligibleEndpointsNoRefresh()
	lb.installRingForEndpointsLocked(eligible)
	duplicates := lb.installCreatedExportersLocked(created, eligible)
	removed := lb.removeBackendSubsetExtraExportersLocked(eligible)
	lb.refreshRoutableBackendCountLocked()
	lb.updateLock.Unlock()

	lb.shutdownCreatedExporters(ctx, duplicates)
	if len(removed) > 0 {
		lb.runCleanup(func() {
			lb.drainRemovedExporters(ctx, removed)
		})
	}
}

func (lb *loadBalancer) recordEndpointHealthReconcile(ctx context.Context, reconcile endpointHealthReconcileResult) {
	for _, endpoint := range reconcile.removed {
		lb.recordEndpointStale(ctx, endpoint)
	}
	if reconcile.failOpenStarted {
		lb.recordEndpointFailOpen(ctx)
	}
}

func (lb *loadBalancer) recordEndpointFailureDecision(ctx context.Context, endpoint string, decision endpointHealthFailureDecision) {
	if decision.quarantined {
		lb.recordEndpointQuarantine(ctx, endpoint, decision.reason)
	}
	if decision.failOpenStarted {
		lb.recordEndpointFailOpen(ctx)
	}
}

func (lb *loadBalancer) recordEndpointQuarantine(ctx context.Context, endpoint string, reason endpointFailureReason) {
	if lb.telemetry == nil {
		return
	}
	attrs := metric.WithAttributes(attribute.String("endpoint", endpoint), attribute.String("reason", string(reason)))
	lb.telemetry.LoadbalancerBackendQuarantineTotal.Add(ctx, 1, attrs)
}

func (lb *loadBalancer) recordEndpointUnquarantine(ctx context.Context, endpoint string, reason endpointFailureReason) {
	if lb.telemetry == nil {
		return
	}
	attrs := metric.WithAttributes(attribute.String("endpoint", endpoint), attribute.String("reason", string(reason)))
	lb.telemetry.LoadbalancerBackendUnquarantineTotal.Add(ctx, 1, attrs)
}

func (lb *loadBalancer) recordEndpointStale(ctx context.Context, endpoint string) {
	if lb.telemetry == nil {
		return
	}
	lb.telemetry.LoadbalancerBackendStaleTotal.Add(ctx, 1, metric.WithAttributes(attribute.String("endpoint", endpoint)))
}

func (lb *loadBalancer) recordEndpointFailOpen(ctx context.Context) {
	if lb.telemetry == nil {
		return
	}
	lb.telemetry.LoadbalancerBackendFailOpenTotal.Add(ctx, 1)
}

// registerEndpointStateCallbacks reports endpoint health from the current
// snapshot on every collection. A synchronous gauge would keep every endpoint
// ever recorded, so departed backends would be exported forever.
func (lb *loadBalancer) registerEndpointStateCallbacks() error {
	if lb.telemetry == nil || !lb.endpointHealth.enabled() {
		return nil
	}
	if err := lb.telemetry.RegisterLoadbalancerBackendStateCallback(lb.observeBackendState); err != nil {
		return err
	}
	return lb.telemetry.RegisterLoadbalancerBackendsCallback(lb.observeBackendCounts)
}

func (lb *loadBalancer) observeBackendState(_ context.Context, observer metric.Int64Observer) error {
	eligible, quarantined := lb.endpointHealth.stateSnapshot()
	for _, endpoint := range eligible {
		observer.Observe(1, metric.WithAttributes(attribute.String("endpoint", endpoint), attribute.String("state", "eligible")))
	}
	for _, endpoint := range quarantined {
		observer.Observe(1, metric.WithAttributes(attribute.String("endpoint", endpoint), attribute.String("state", "quarantined")))
	}
	return nil
}

func (lb *loadBalancer) observeBackendCounts(_ context.Context, observer metric.Int64Observer) error {
	eligible, quarantined := lb.endpointHealth.stateSnapshot()
	observer.Observe(int64(len(eligible)), metric.WithAttributes(attribute.String("state", "eligible")))
	observer.Observe(int64(len(quarantined)), metric.WithAttributes(attribute.String("state", "quarantined")))
	return nil
}

func (lb *loadBalancer) recordBackendReroute(ctx context.Context, signal string, reason endpointFailureReason, err error) {
	if lb.telemetry == nil {
		return
	}
	result := "success"
	if err != nil {
		result = "failure"
	}
	lb.telemetry.LoadbalancerBackendRerouteTotal.Add(ctx, 1, metric.WithAttributes(
		attribute.String("signal", signal),
		attribute.String("result", result),
		attribute.String("reason", string(reason)),
	))
}

func (lb *loadBalancer) endpointHealthActiveProbeEnabled() bool {
	return lb != nil && lb.endpointHealth.enabled() && lb.activeProbe.Enabled
}

func (lb *loadBalancer) startEndpointHealthActiveProbeLoop() {
	if !lb.endpointHealthActiveProbeEnabled() {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	lb.probeStop = cancel
	lb.probeWG.Go(func() {
		lb.runEndpointHealthActiveProbeLoop(ctx)
	})
}

func (lb *loadBalancer) stopEndpointHealthActiveProbeLoop(ctx context.Context) error {
	if lb.probeStop != nil {
		lb.probeStop()
	}
	return waitForInflight(ctx, &lb.probeWG)
}

func (lb *loadBalancer) runEndpointHealthActiveProbeLoop(ctx context.Context) {
	for {
		if !lb.waitForNextEndpointHealthActiveProbeInterval(ctx) {
			return
		}
		lb.runEndpointHealthActiveProbeCycle(ctx)
	}
}

func (lb *loadBalancer) waitForNextEndpointHealthActiveProbeInterval(ctx context.Context) bool {
	timer := time.NewTimer(lb.nextEndpointHealthActiveProbeInterval())
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (lb *loadBalancer) runEndpointHealthActiveProbeCycle(ctx context.Context) {
	if !lb.endpointHealthActiveProbeEnabled() {
		return
	}

	endpoints := lb.endpointHealth.presentEndpoints()
	if len(endpoints) == 0 {
		return
	}

	maxConcurrency := lb.activeProbe.MaxConcurrency
	if maxConcurrency <= 0 {
		maxConcurrency = 1
	}
	sem := make(chan struct{}, maxConcurrency)
	var wg sync.WaitGroup
	for _, endpoint := range endpoints {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return
		}

		wg.Add(1)
		go func(endpoint string) {
			defer wg.Done()
			defer func() { <-sem }()

			probeCtx, cancel := context.WithTimeout(ctx, lb.activeProbe.Timeout)
			err := lb.probeEndpoint(probeCtx, endpoint)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				lb.handleBackendProbeFailure(ctx, endpoint, err)
				return
			}
			lb.handleBackendProbeSuccess(ctx, endpoint)
		}(endpoint)
	}
	wg.Wait()
}

func (lb *loadBalancer) probeEndpoint(ctx context.Context, endpoint string) error {
	if lb.activeProbeFunc != nil {
		return lb.activeProbeFunc(ctx, endpoint)
	}
	return probeEndpointTCPConnect(ctx, endpoint)
}

func probeEndpointTCPConnect(ctx context.Context, endpoint string) error {
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "tcp", endpointWithPort(endpoint))
	if err != nil {
		return err
	}
	return conn.Close()
}

func (lb *loadBalancer) nextEndpointHealthActiveProbeInterval() time.Duration {
	interval := lb.activeProbe.Interval
	if interval <= 0 {
		interval = defaultEndpointHealthActiveProbeInterval
	}
	if lb.activeProbeJitter <= 0 {
		return interval
	}

	scale := 1 + ((rand.Float64()*2 - 1) * lb.activeProbeJitter)
	jittered := time.Duration(float64(interval) * scale)
	if jittered <= 0 {
		return time.Nanosecond
	}
	return jittered
}

func (lb *loadBalancer) Shutdown(ctx context.Context) error {
	if lb.telemetry != nil {
		lb.telemetry.Shutdown()
	}
	err := lb.stopEndpointHealthActiveProbeLoop(ctx)
	err = errors.Join(err, lb.res.shutdown(ctx))

	lb.cleanupMu.Lock()
	lb.stopped = true
	lb.cleanupMu.Unlock()

	err = errors.Join(err, lb.waitForAsyncCleanup(ctx))

	lb.updateLock.RLock()
	exporters := make([]*wrappedExporter, 0, len(lb.exporters))
	for _, e := range lb.exporters {
		exporters = append(exporters, e)
	}
	lb.updateLock.RUnlock()

	for _, e := range exporters {
		err = errors.Join(err, e.Shutdown(ctx))
	}
	return err
}

// exporterAndEndpoint returns the exporter and the endpoint for the given identifier.
func (lb *loadBalancer) exporterAndEndpoint(identifier []byte) (*wrappedExporter, string, error) {
	return lb.exporterAndEndpointForQueueAttempt(identifier, 0)
}

const centralQueueRerouteAfterFailures = 3

func (lb *loadBalancer) exporterAndEndpointForQueueAttempt(identifier []byte, attempt int) (*wrappedExporter, string, error) {
	lb.refreshExpiredEndpointHealth(context.Background())
	reroute := attempt >= centralQueueRerouteAfterFailures && directRerouteAttemptAllowed(lb, 0) && lb.endpointHealth.failOpenNoRefresh()

	lb.updateLock.RLock()
	defer lb.updateLock.RUnlock()

	endpoint := lb.ring.endpointFor(identifier)
	if reroute && len(lb.ring.endpoints) > 1 {
		// Retry groups walk the eligible endpoints within the configured
		// reroute cap, then keep the final alternate. Preserve the stored key
		// and its original admission timestamp.
		offset := min(attempt/centralQueueRerouteAfterFailures, lb.endpointHealth.settings.maxRerouteAttempts, len(lb.ring.endpoints)-1)
		for i, candidate := range lb.ring.endpoints {
			if endpointWithPort(candidate) == endpointWithPort(endpoint) {
				for step := offset; step > 0; step-- {
					alternate := lb.ring.endpoints[(i+step)%len(lb.ring.endpoints)]
					alternateEndpoint := endpointWithPort(alternate)
					exp := lb.exporters[alternateEndpoint]
					if exp == nil || exp.isStopping() || !lb.endpointHealth.canAcceptSpill(alternateEndpoint) {
						continue
					}
					endpoint = alternate
					break
				}
				break
			}
		}
	}
	exp, found := lb.exporters[endpointWithPort(endpoint)]
	if !found {
		// something is really wrong... how come we couldn't find the exporter??
		return nil, "", fmt.Errorf("couldn't find the exporter for the endpoint %q", endpoint)
	}

	return exp, endpointWithPort(endpoint), nil
}

func (lb *loadBalancer) randomExporterAndEndpoint() (*wrappedExporter, string, error) {
	lb.refreshExpiredEndpointHealth(context.Background())

	lb.updateLock.RLock()
	defer lb.updateLock.RUnlock()

	if lb.ring == nil || len(lb.ring.items) == 0 {
		return nil, "", errExporterIsStopping
	}
	var missingExporterErr error
	start := rand.IntN(len(lb.ring.items))
	for offset := range len(lb.ring.items) {
		endpoint := endpointWithPort(lb.ring.items[(start+offset)%len(lb.ring.items)].endpoint)
		exp, found := lb.exporters[endpoint]
		if !found {
			missingExporterErr = fmt.Errorf("couldn't find the exporter for the endpoint %q", endpoint)
			continue
		}
		if !exp.isStopping() {
			return exp, endpoint, nil
		}
	}
	if missingExporterErr != nil {
		return nil, "", missingExporterErr
	}
	return nil, "", errExporterIsStopping
}

// NumBackends returns the current number of resolved backend exporters.
func (lb *loadBalancer) NumBackends() int {
	lb.updateLock.RLock()
	defer lb.updateLock.RUnlock()
	return len(lb.exporters)
}
