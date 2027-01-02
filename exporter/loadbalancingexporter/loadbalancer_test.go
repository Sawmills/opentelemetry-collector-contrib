// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package loadbalancingexporter

import (
	"context"
	"errors"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/exporter/otlpexporter"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter/internal/metadatatest"
)

func TestNewLoadBalancerNoResolver(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{}

	// test
	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)

	// verify
	require.Nil(t, p)
	require.Equal(t, errNoResolver, err)
}

func TestLoadBalancerRecordsBackendCountBySignal(t *testing.T) {
	_, tb, telemetry := getTelemetryAssetsWithReader(t)
	lb := &loadBalancer{telemetry: tb, backendSignal: backendRequestSignalLogs}

	lb.recordBackendCount([]string{"worker-1:4317", "worker-2:4317", "worker-3:4317"})

	metadatatest.AssertEqualLoadbalancerBackendCount(t, telemetry, []metricdata.DataPoint[int64]{
		{
			Attributes: backendRequestSignalAttributeSet(backendRequestSignalLogs),
			Value:      3,
		},
	}, metricdatatest.IgnoreTimestamp())
}

func TestNewLoadBalancerInvalidStaticResolver(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			Static: configoptional.Some(StaticResolver{Hostnames: []string{}}),
		},
	}

	// test
	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)

	// verify
	require.Nil(t, p)
	require.Equal(t, errNoEndpoints, err)
}

func TestNewLoadBalancerInvalidDNSResolver(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			DNS: configoptional.Some(DNSResolver{
				Hostname: "",
			}),
		},
	}

	// test
	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)

	// verify
	require.Nil(t, p)
	require.Equal(t, errNoHostname, err)
}

func TestNewLoadBalancerInvalidK8sResolver(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			K8sSvc: configoptional.Some(K8sSvcResolver{
				Service: "",
			}),
		},
	}

	// test
	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)

	// verify
	assert.Nil(t, p)
	assert.True(t, clientcmd.IsConfigurationInvalid(err) || errors.Is(err, errNoSvc))
}

func TestLoadBalancerStart(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()

	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)
	require.NotNil(t, p)
	require.NoError(t, err)
	p.res = &mockResolver{}

	// test
	res := p.Start(t.Context(), componenttest.NewNopHost())
	defer func() {
		require.NoError(t, p.Shutdown(t.Context()))
	}()
	// verify
	assert.NoError(t, res)
}

func TestLoadBalancerRoutableBackendCountIgnoresNilExporters(t *testing.T) {
	p := &loadBalancer{
		exporters: map[string]*wrappedExporter{
			"endpoint-1:4317": newWrappedExporter(mockComponent{}, "endpoint-1:4317"),
			"endpoint-2:4317": nil,
		},
	}
	require.Equal(t, 1, p.routableBackendCount())

	p.ring = newHashRing([]string{"endpoint-1:4317", "endpoint-2:4317"})
	require.Equal(t, 1, p.routableBackendCount())
}

func TestLoadBalancerRoutableBackendCountUsesCachedValue(t *testing.T) {
	p := loadBalancerWithRoutableBackendCount(2, 2)
	p.updateLock.Lock()
	p.refreshRoutableBackendCountLocked()
	p.ring = newHashRing([]string{"endpoint-1:4317", "endpoint-2:4317", "endpoint-3:4317", "endpoint-4:4317"})
	p.exporters["endpoint-3:4317"] = newWrappedExporter(mockComponent{}, "endpoint-3:4317")
	p.exporters["endpoint-4:4317"] = newWrappedExporter(mockComponent{}, "endpoint-4:4317")
	p.updateLock.Unlock()

	require.Equal(t, 2, p.routableBackendCount())
}

func TestWithDNSResolver(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			DNS: configoptional.Some(DNSResolver{
				Hostname: "service-1",
			}),
		},
	}

	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)
	require.NotNil(t, p)
	require.NoError(t, err)

	// test
	res, ok := p.res.(*dnsResolver)

	// verify
	assert.NotNil(t, res)
	assert.True(t, ok)
}

func TestWithDNSResolverNoEndpoints(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			DNS: configoptional.Some(DNSResolver{
				Hostname: "service-1",
			}),
		},
	}

	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)
	require.NotNil(t, p)
	require.NoError(t, err)
	res, ok := p.res.(*dnsResolver)
	require.True(t, ok)
	res.resolver = &mockDNSResolver{
		onLookupIPAddr: func(context.Context, string) ([]net.IPAddr, error) {
			return nil, nil
		},
	}

	dnsRes, ok := p.res.(*dnsResolver)
	require.True(t, ok)
	dnsRes.resolver = &mockDNSResolver{
		onLookupIPAddr: func(context.Context, string) ([]net.IPAddr, error) {
			return nil, nil
		},
	}

	err = p.Start(t.Context(), componenttest.NewNopHost())
	require.NoError(t, err)
	defer func() { assert.NoError(t, p.Shutdown(t.Context())) }()

	// test
	_, e, _ := p.exporterAndEndpoint([]byte{128, 128, 0, 0})

	// verify
	assert.Empty(t, e)
}

func TestRandomExporterAndEndpointUsesEligibleRing(t *testing.T) {
	lb := &loadBalancer{
		ring:           newHashRing([]string{"eligible:4317"}),
		endpointHealth: newEndpointHealthManager(endpointHealthSettings{}),
		exporters: map[string]*wrappedExporter{
			"stale:4317": newWrappedExporter(mockComponent{}, "stale:4317"),
		},
	}

	_, endpoint, err := lb.randomExporterAndEndpoint()

	require.ErrorContains(t, err, "eligible:4317")
	require.Empty(t, endpoint)
}

func TestMultipleResolvers(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			Static: configoptional.Some(StaticResolver{
				Hostnames: []string{"endpoint-1", "endpoint-2"},
			}),
			DNS: configoptional.Some(DNSResolver{
				Hostname: "service-1",
			}),
		},
	}

	// test
	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)

	// verify
	assert.Nil(t, p)
	assert.Equal(t, errMultipleResolversProvided, err)
}

func TestStartFailureStaticResolver(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()

	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)
	require.NotNil(t, p)
	require.NoError(t, err)

	expectedErr := errors.New("some expected err")
	p.res = &mockResolver{
		onStart: func(context.Context) error {
			return expectedErr
		},
	}

	// test
	res := p.Start(t.Context(), componenttest.NewNopHost())

	// verify
	assert.Equal(t, expectedErr, res)
}

func TestLoadBalancerShutdown(t *testing.T) {
	// prepare
	cfg := simpleConfig()
	p, err := newTracesExporter(exportertest.NewNopSettings(metadata.Type), cfg)
	require.NotNil(t, p)
	require.NoError(t, err)

	// test
	res := p.Shutdown(t.Context())

	// verify
	assert.NoError(t, res)
}

func TestOnBackendChanges(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return newNopMockExporter(), nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NotNil(t, p)
	require.NoError(t, err)

	// test
	p.onBackendChanges([]string{"endpoint-1"})
	require.Len(t, p.ring.items, defaultWeight)

	// this should resolve to two endpoints
	endpoints := []string{"endpoint-1", "endpoint-2"}
	p.onBackendChanges(endpoints)

	// verify
	assert.Len(t, p.ring.items, 2*defaultWeight)
}

func TestOnBackendChangesReconcilesConfiguredEndpointsWhenRingImageMatches(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return newNopMockExporter(), nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	p.onBackendChanges([]string{"endpoint-1"})

	// Simulate a saturated ring where the new endpoint receives no position:
	// the visible ring image matches the candidate while configured membership
	// still differs.
	candidate := newHashRing([]string{"endpoint-1", "endpoint-2"})
	p.ring.items = candidate.items
	p.ring.endpoints = candidate.endpoints
	require.True(t, candidate.equal(p.ring))
	require.False(t, p.ring.hasNormalizedEndpoints([]string{"endpoint-1", "endpoint-2"}))

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})

	require.Equal(t, candidate.configuredEndpoints, p.ring.configuredEndpoints)
	require.Contains(t, p.exporters, "endpoint-2:4317")
}

func TestInstallRingForEndpointsLockedSkipsUnchangedSet(t *testing.T) {
	lb := &loadBalancer{ring: newHashRing([]string{"endpoint-1", "endpoint-2"})}
	original := lb.ring

	require.False(t, lb.installRingForEndpointsLocked([]string{"endpoint-1:4317", "endpoint-2:4317"}))
	require.Same(t, original, lb.ring)

	require.False(t, lb.installRingForEndpointsLocked([]string{"endpoint-2", "endpoint-1", "endpoint-2:4317"}))
	require.Same(t, original, lb.ring)

	require.True(t, lb.installRingForEndpointsLocked([]string{"endpoint-1:4317", "endpoint-3:4317"}))
	require.NotSame(t, original, lb.ring)
	require.Equal(t, []string{"endpoint-1:4317", "endpoint-3:4317"}, lb.ring.endpoints)
}

func TestLoadBalancerBackendSubsetBoundsExporterChurn(t *testing.T) {
	p, creates, shutdowns := newBackendSubsetTestLoadBalancer(t, 2)
	resolved := backendSubsetTestEndpoints(500, 10417)

	p.onBackendChanges(resolved)
	require.Len(t, p.exporters, 2)
	require.Len(t, p.ring.endpoints, 2)
	require.Equal(t, int64(2), creates.Load())
	require.Equal(t, 2, p.routableBackendCount())

	selected := slices.Clone(p.ring.endpoints)
	var unselectedAddition string
	for i := 500; i < 1000; i++ {
		candidate := backendSubsetTestEndpoints(i+1, 10417)[i]
		if slices.Equal(selected, p.endpointHealth.settings.backendSubset.selectEndpoints(append(slices.Clone(resolved), candidate))) {
			unselectedAddition = candidate
			break
		}
	}
	require.NotEmpty(t, unselectedAddition)

	resolved = append(resolved, unselectedAddition)
	p.onBackendChanges(resolved)
	require.Equal(t, int64(2), creates.Load())
	require.Zero(t, countComponentEvents(shutdowns))
	require.Equal(t, selected, p.ring.endpoints)

	removedSelected := selected[0]
	resolved = slices.DeleteFunc(resolved, func(endpoint string) bool {
		return endpoint == removedSelected
	})
	p.onBackendChanges(resolved)
	require.Len(t, p.exporters, 2)
	require.Len(t, p.ring.endpoints, 2)
	require.Equal(t, int64(3), creates.Load())
	require.Eventually(t, func() bool {
		return countComponentEvents(shutdowns) == 1
	}, time.Second, 10*time.Millisecond)
}

func TestLoadBalancerBackendSubsetRecoveryDrainsDisplacedExporter(t *testing.T) {
	p, _, shutdowns := newBackendSubsetTestLoadBalancer(t, 2)
	resolved := backendSubsetTestEndpoints(10, 10417)
	p.onBackendChanges(resolved)

	recoveredEndpoint := p.ring.endpoints[0]
	for range 10 {
		decision := p.handleBackendFailure(
			t.Context(),
			recoveredEndpoint,
			status.Error(codes.Unavailable, "backend unavailable"),
		)
		require.True(t, decision.quarantined)
		require.Len(t, p.exporters, 2)
		require.NotContains(t, p.exporters, recoveredEndpoint)

		p.handleBackendSuccess(recoveredEndpoint)
		require.Len(t, p.exporters, 2)
		require.Contains(t, p.exporters, recoveredEndpoint)
	}

	require.Eventually(t, func() bool {
		return countComponentEvents(shutdowns) == 20
	}, time.Second, 10*time.Millisecond)
}

func TestLoadBalancerBackendSubsetFailOpenRemainsBounded(t *testing.T) {
	p, _, _ := newBackendSubsetTestLoadBalancer(t, 2)
	resolved := backendSubsetTestEndpoints(10, 10417)
	p.onBackendChanges(resolved)

	var decision endpointHealthFailureDecision
	for _, endpoint := range resolved {
		decision = p.handleBackendFailure(
			t.Context(),
			endpoint,
			status.Error(codes.Unavailable, "backend unavailable"),
		)
	}

	require.True(t, decision.failOpen)
	require.LessOrEqual(t, len(p.exporters), 2)
	require.LessOrEqual(t, len(p.ring.endpoints), 2)
	require.Equal(t, 2, p.routableBackendCount())
}

func TestLoadBalancerBackendSubsetActiveProbeVisitsAllResolverPresentEndpoints(t *testing.T) {
	p, _, _ := newBackendSubsetActiveProbeTestLoadBalancer(t)
	resolved := backendSubsetTestEndpoints(8, 10417)
	p.onBackendChanges(resolved)
	selected := slices.Clone(p.ring.endpoints)

	probed := make(chan string, len(resolved))
	p.activeProbeFunc = func(_ context.Context, endpoint string) error {
		probed <- endpoint
		return nil
	}

	p.runEndpointHealthActiveProbeCycle(t.Context())

	require.Len(t, probed, len(resolved))
	probedEndpoints := make([]string, 0, len(resolved))
	for range len(resolved) {
		probedEndpoints = append(probedEndpoints, <-probed)
	}
	require.ElementsMatch(t, normalizeEndpoints(resolved), probedEndpoints)
	require.Equal(t, selected, p.ring.endpoints)
	require.LessOrEqual(t, len(p.ring.endpoints), 2)
	require.LessOrEqual(t, len(p.exporters), 2)
}

func TestLoadBalancerBackendSubsetActiveProbeFailureAndRecoveryStayBounded(t *testing.T) {
	p, creates, shutdownEvents := newBackendSubsetActiveProbeTestLoadBalancer(t)
	resolved := backendSubsetTestEndpoints(12, 10417)
	p.onBackendChanges(resolved)
	initial := slices.Clone(p.ring.endpoints)
	require.Len(t, initial, 2)

	failed := initial[0]
	eligibleAfterFailure := slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
		return endpoint == failed
	})
	expectedAfterFailure := p.endpointHealth.settings.backendSubset.selectEndpoints(eligibleAfterFailure)
	var replacement string
	for _, endpoint := range expectedAfterFailure {
		if !slices.Contains(initial, endpoint) {
			replacement = endpoint
			break
		}
	}
	require.NotEmpty(t, replacement)

	decision := p.handleBackendProbeFailure(t.Context(), failed, errors.New("probe failed"))
	require.True(t, decision.quarantined)
	require.Equal(t, expectedAfterFailure, p.ring.endpoints)
	require.NotContains(t, p.exporters, failed)
	require.Contains(t, p.exporters, replacement)
	require.Len(t, p.ring.endpoints, 2)
	require.Len(t, p.exporters, 2)
	require.LessOrEqual(t, len(p.ring.endpoints), 2)
	require.LessOrEqual(t, len(p.exporters), 2)
	require.Equal(t, int64(3), creates.Load())
	requireShutdownEvent(t, shutdownEvents, failed)

	recovery := p.handleBackendProbeSuccess(t.Context(), failed)
	require.True(t, recovery.recovered)
	require.Equal(t, initial, p.ring.endpoints)
	require.Contains(t, p.exporters, failed)
	require.NotContains(t, p.exporters, replacement)
	require.Len(t, p.ring.endpoints, 2)
	require.Len(t, p.exporters, 2)
	require.LessOrEqual(t, len(p.ring.endpoints), 2)
	require.LessOrEqual(t, len(p.exporters), 2)
	require.Equal(t, int64(4), creates.Load())
	requireShutdownEvent(t, shutdownEvents, replacement)
}

func TestLoadBalancerBackendSubsetActiveProbeStartFailureShutsDownExporter(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, 1)
	seed := "gateway-1"
	cfg.BackendSubset.Seed = &seed
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled: true,
		Fall:    1,
		Rise:    1,
	}

	startFailures := &atomic.Int64{}
	shutdowns := &atomic.Int64{}
	normalShutdowns := &sync.Map{}
	shutdownEvents := make(chan struct{}, 4)
	startFailureEndpoint := ""
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		if endpoint == startFailureEndpoint {
			return &startFailureComponent{
				startErr:       errors.New("start failed"),
				startFailures:  startFailures,
				shutdowns:      shutdowns,
				shutdownEvents: shutdownEvents,
			}, nil
		}
		return &countingComponent{endpoint: endpoint, shutdowns: normalShutdowns}, nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, p.Shutdown(context.WithoutCancel(t.Context())))
	})

	resolved := backendSubsetTestEndpoints(3, 10417)
	p.onBackendChanges(resolved)
	initial := slices.Clone(p.ring.endpoints)
	require.Len(t, initial, 1)

	failed := initial[0]
	eligibleAfterFailure := slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
		return endpoint == failed
	})
	expectedAfterFailure := p.endpointHealth.settings.backendSubset.selectEndpoints(eligibleAfterFailure)
	require.Len(t, expectedAfterFailure, 1)
	startFailureEndpoint = expectedAfterFailure[0]

	decision := p.handleBackendProbeFailure(t.Context(), failed, errors.New("probe failed"))
	require.True(t, decision.quarantined)
	require.NotContains(t, p.exporters, startFailureEndpoint)
	require.NotContains(t, p.ring.endpoints, startFailureEndpoint)

	require.NotZero(t, startFailures.Load())
	for range startFailures.Load() {
		select {
		case <-shutdownEvents:
		case <-time.After(time.Second):
			t.Fatal("expected every failed exporter start to be followed by shutdown")
		}
	}
	require.Equal(t, startFailures.Load(), shutdowns.Load())
}

func TestLoadBalancerBackendSubsetActiveProbeConcurrentFailuresPublishInstalledRing(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, 1)
	seed := "gateway-1"
	cfg.BackendSubset.Seed = &seed
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled: true,
		Fall:    1,
		Rise:    1,
	}

	starts := &sync.Map{}
	shutdowns := &sync.Map{}
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		return &countingComponent{endpoint: endpoint, starts: starts, shutdowns: shutdowns}, nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, p.Shutdown(context.WithoutCancel(t.Context())))
	})

	resolved := backendSubsetTestEndpoints(3, 10417)
	p.onBackendChanges(resolved)
	initial := slices.Clone(p.ring.endpoints)
	require.Len(t, initial, 1)
	firstFailure := initial[0]
	expectedAfterFirst := p.endpointHealth.settings.backendSubset.selectEndpoints(
		slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
			return endpoint == firstFailure
		}),
	)
	var secondFailure string
	for _, endpoint := range expectedAfterFirst {
		if !slices.Contains(initial, endpoint) {
			secondFailure = endpoint
			break
		}
	}
	require.NotEmpty(t, secondFailure)
	expectedAfterBoth := p.endpointHealth.settings.backendSubset.selectEndpoints(
		slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
			return endpoint == firstFailure || endpoint == secondFailure
		}),
	)
	require.Len(t, expectedAfterBoth, 1)

	startHandlers := make(chan struct{})
	h1Done := make(chan endpointHealthFailureDecision, 1)
	go func() {
		<-startHandlers
		h1Done <- p.handleBackendProbeFailure(t.Context(), firstFailure, errors.New("first probe failed"))
	}()
	h2Done := make(chan endpointHealthFailureDecision, 1)
	go func() {
		<-startHandlers
		h2Done <- p.handleBackendProbeFailure(t.Context(), secondFailure, errors.New("second probe failed"))
	}()
	close(startHandlers)

	select {
	case <-h1Done:
	case <-time.After(time.Second):
		t.Fatal("expected first active-probe handler to publish its update")
	}
	select {
	case <-h2Done:
	case <-time.After(time.Second):
		t.Fatal("expected second active-probe handler to finish")
	}

	p.updateLock.RLock()
	publishedRing := slices.Clone(p.ring.endpoints)
	installed := make(map[string]struct{}, len(p.exporters))
	for endpoint := range p.exporters {
		installed[endpoint] = struct{}{}
	}
	p.updateLock.RUnlock()
	require.Equal(t, expectedAfterBoth, publishedRing)
	for _, endpoint := range publishedRing {
		require.Contains(t, installed, endpoint, "published ring endpoint has no installed child exporter")
	}
	for endpoint := range installed {
		require.Contains(t, publishedRing, endpoint, "stale child exporter was installed")
	}

	p.updateLock.RLock()
	finalRing := slices.Clone(p.ring.endpoints)
	finalInstalled := make(map[string]struct{}, len(p.exporters))
	for endpoint := range p.exporters {
		finalInstalled[endpoint] = struct{}{}
	}
	p.updateLock.RUnlock()
	require.Equal(t, expectedAfterBoth, finalRing)
	for _, endpoint := range finalRing {
		require.Contains(t, finalInstalled, endpoint)
	}
}

func TestLoadBalancerBackendSubsetActiveProbeAlternateFailuresNeverPublishEmptyRing(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, 1)
	seed := "gateway-1"
	cfg.BackendSubset.Seed = &seed
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled: true,
		Fall:    1,
		Rise:    1,
	}

	starts := &sync.Map{}
	shutdowns := &sync.Map{}
	var p *loadBalancer
	var interleave atomic.Bool
	var atomicGreen atomic.Bool
	var eligibilityChanged atomic.Bool
	var staleStarts atomic.Int64
	var firstHandlerCandidate string
	var secondHandlerCandidate string
	h1StartEntered := make(chan struct{})
	allowH1Start := make(chan struct{})
	h2FactoryEntered := make(chan struct{})
	releaseH2 := make(chan struct{})
	var h1StartOnce sync.Once
	var h2FactoryOnce sync.Once
	var allowH1StartOnce sync.Once
	var releaseH2Once sync.Once
	var secondCandidateCalls atomic.Int64
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		if interleave.Load() && endpoint == secondHandlerCandidate {
			call := secondCandidateCalls.Add(1)
			shouldBlock := !atomicGreen.Load() && call == 1 || atomicGreen.Load() && call == 2
			if shouldBlock {
				h2FactoryOnce.Do(func() { close(h2FactoryEntered) })
				<-releaseH2
			}
		}
		return &countingComponent{
			endpoint:  endpoint,
			starts:    starts,
			shutdowns: shutdowns,
			onStart: func(endpoint string) {
				if eligibilityChanged.Load() && !p.endpointHealth.currentlyEligible(endpoint) {
					staleStarts.Add(1)
				}
				if interleave.Load() && endpoint == firstHandlerCandidate {
					h1StartOnce.Do(func() { close(h1StartEntered) })
					<-allowH1Start
				}
			},
		}, nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	h1Done := make(chan endpointHealthFailureDecision, 1)
	h2Done := make(chan endpointHealthFailureDecision, 1)
	releaseSecondHandler := func() {
		releaseH2Once.Do(func() { close(releaseH2) })
	}
	releaseFirstStart := func() {
		allowH1StartOnce.Do(func() { close(allowH1Start) })
	}
	t.Cleanup(func() {
		releaseFirstStart()
		releaseSecondHandler()
		select {
		case <-h1Done:
		case <-time.After(time.Second):
		}
		select {
		case <-h2Done:
		case <-time.After(time.Second):
		}
		require.NoError(t, p.Shutdown(context.WithoutCancel(t.Context())))
	})

	resolved := backendSubsetTestEndpoints(3, 10417)
	p.onBackendChanges(resolved)
	initial := slices.Clone(p.ring.endpoints)
	require.Len(t, initial, 1)
	firstFailure := initial[0]
	expectedAfterFirst := p.endpointHealth.settings.backendSubset.selectEndpoints(
		slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
			return endpoint == firstFailure
		}),
	)
	for _, endpoint := range expectedAfterFirst {
		if !slices.Contains(initial, endpoint) {
			firstHandlerCandidate = endpoint
			break
		}
	}
	require.NotEmpty(t, firstHandlerCandidate)
	secondFailure := firstHandlerCandidate
	expectedAfterBoth := p.endpointHealth.settings.backendSubset.selectEndpoints(
		slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
			return endpoint == firstFailure || endpoint == secondFailure
		}),
	)
	require.Len(t, expectedAfterBoth, 1)
	secondHandlerCandidate = expectedAfterBoth[0]
	require.NotEqual(t, firstHandlerCandidate, secondHandlerCandidate)

	interleave.Store(true)
	go func() {
		h1Done <- p.handleBackendProbeFailure(t.Context(), firstFailure, errors.New("first probe failed"))
	}()
	select {
	case <-h1StartEntered:
	case <-time.After(time.Second):
		t.Fatal("expected first active-probe handler to start its candidate")
	}

	atomicGreen.Store(true)
	go func() {
		h2Done <- p.handleBackendProbeFailure(t.Context(), secondFailure, errors.New("second probe failed"))
	}()
	releaseFirstStart()
	deadline := time.After(time.Second)
	for p.endpointHealth.currentlyEligible(secondFailure) {
		select {
		case <-deadline:
			t.Fatal("expected second handler to change eligibility")
		default:
			runtime.Gosched()
		}
	}
	eligibilityChanged.Store(true)

	select {
	case <-h1Done:
	case <-time.After(time.Second):
		t.Fatal("expected first active-probe handler to finish its commit")
	}

	p.updateLock.RLock()
	publishedRing := slices.Clone(p.ring.endpoints)
	installed := make(map[string]struct{}, len(p.exporters))
	for endpoint := range p.exporters {
		installed[endpoint] = struct{}{}
	}
	p.updateLock.RUnlock()
	require.NotEmpty(t, publishedRing, "ring became empty before the second child exporter was created")
	for _, endpoint := range publishedRing {
		require.Contains(t, installed, endpoint)
	}
	require.Zero(t, staleStarts.Load(), "stale unselected child exporter started after the last eligibility guard")

	if !atomicGreen.Load() {
		select {
		case <-h2FactoryEntered:
		case <-time.After(time.Second):
			t.Fatal("expected second handler to block while creating its candidate")
		}
	}
	releaseSecondHandler()
	select {
	case <-h2Done:
	case <-time.After(time.Second):
		t.Fatal("expected second active-probe handler to finish")
	}

	p.updateLock.RLock()
	finalRing := slices.Clone(p.ring.endpoints)
	finalInstalled := make(map[string]struct{}, len(p.exporters))
	for endpoint := range p.exporters {
		finalInstalled[endpoint] = struct{}{}
	}
	p.updateLock.RUnlock()
	require.Equal(t, expectedAfterBoth, finalRing)
	for _, endpoint := range finalRing {
		require.Contains(t, finalInstalled, endpoint)
	}
}

func TestLoadBalancerBackendSubsetActiveProbeThreeFailuresNeverPublishEmptyRing(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, 1)
	seed := "gateway-1"
	cfg.BackendSubset.Seed = &seed
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled: true,
		Fall:    1,
		Rise:    1,
	}

	starts := &sync.Map{}
	shutdowns := &sync.Map{}
	var p *loadBalancer
	var interleave atomic.Bool
	var firstHandlerCandidate string
	var secondHandlerCandidate string
	var thirdHandlerCandidate string
	h1FirstStart := make(chan struct{})
	h1SecondStart := make(chan struct{})
	h2ThirdFactory := make(chan struct{})
	releaseFirstStart := make(chan struct{})
	releaseSecondStart := make(chan struct{})
	releaseThirdFactory := make(chan struct{})
	var h1FirstStartOnce sync.Once
	var h1SecondStartOnce sync.Once
	var h2ThirdFactoryOnce sync.Once
	var releaseFirstStartOnce sync.Once
	var releaseSecondStartOnce sync.Once
	var releaseThirdFactoryOnce sync.Once
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		if interleave.Load() && endpoint == thirdHandlerCandidate {
			h2ThirdFactoryOnce.Do(func() { close(h2ThirdFactory) })
			<-releaseThirdFactory
		}
		return &countingComponent{
			endpoint:  endpoint,
			starts:    starts,
			shutdowns: shutdowns,
			onStart: func(endpoint string) {
				switch endpoint {
				case firstHandlerCandidate:
					if interleave.Load() {
						h1FirstStartOnce.Do(func() { close(h1FirstStart) })
						<-releaseFirstStart
					}
				case secondHandlerCandidate:
					if interleave.Load() {
						h1SecondStartOnce.Do(func() { close(h1SecondStart) })
						<-releaseSecondStart
					}
				}
			},
		}, nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	h1Done := make(chan endpointHealthFailureDecision, 1)
	h2Done := make(chan endpointHealthFailureDecision, 1)
	h3Done := make(chan endpointHealthFailureDecision, 1)
	releaseAll := func() {
		releaseFirstStartOnce.Do(func() { close(releaseFirstStart) })
		releaseSecondStartOnce.Do(func() { close(releaseSecondStart) })
		releaseThirdFactoryOnce.Do(func() { close(releaseThirdFactory) })
	}
	t.Cleanup(func() {
		releaseAll()
		for _, done := range []<-chan endpointHealthFailureDecision{h1Done, h2Done, h3Done} {
			select {
			case <-done:
			case <-time.After(time.Second):
			}
		}
		require.NoError(t, p.Shutdown(context.WithoutCancel(t.Context())))
	})

	resolved := backendSubsetTestEndpoints(4, 10417)
	p.onBackendChanges(resolved)
	initial := slices.Clone(p.ring.endpoints)
	require.Len(t, initial, 1)
	firstFailure := initial[0]
	expectedAfterFirst := p.endpointHealth.settings.backendSubset.selectEndpoints(
		slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
			return endpoint == firstFailure
		}),
	)
	for _, endpoint := range expectedAfterFirst {
		if !slices.Contains(initial, endpoint) {
			firstHandlerCandidate = endpoint
			break
		}
	}
	require.NotEmpty(t, firstHandlerCandidate)
	secondFailure := firstHandlerCandidate
	expectedAfterSecond := p.endpointHealth.settings.backendSubset.selectEndpoints(
		slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
			return endpoint == firstFailure || endpoint == secondFailure
		}),
	)
	require.Len(t, expectedAfterSecond, 1)
	secondHandlerCandidate = expectedAfterSecond[0]
	thirdFailure := secondHandlerCandidate
	expectedAfterThird := p.endpointHealth.settings.backendSubset.selectEndpoints(
		slices.DeleteFunc(slices.Clone(normalizeEndpoints(resolved)), func(endpoint string) bool {
			return endpoint == firstFailure || endpoint == secondFailure || endpoint == thirdFailure
		}),
	)
	require.Len(t, expectedAfterThird, 1)
	thirdHandlerCandidate = expectedAfterThird[0]

	waitForIneligible := func(endpoint string) bool {
		t.Helper()
		deadline := time.After(time.Second)
		for p.endpointHealth.currentlyEligible(endpoint) {
			select {
			case <-deadline:
				return false
			default:
				runtime.Gosched()
			}
		}
		return true
	}
	snapshotRouting := func() ([]string, map[string]struct{}) {
		// The final-D factory barrier holds updateLock before map/ring mutation.
		publishedRing := slices.Clone(p.ring.endpoints)
		installed := make(map[string]struct{}, len(p.exporters))
		for endpoint := range p.exporters {
			installed[endpoint] = struct{}{}
		}
		return publishedRing, installed
	}

	interleave.Store(true)
	go func() {
		h1Done <- p.handleBackendProbeFailure(t.Context(), firstFailure, errors.New("first probe failed"))
	}()
	select {
	case <-h1FirstStart:
	case <-time.After(time.Second):
		t.Fatal("expected H1 to start B")
	}
	go func() {
		h2Done <- p.handleBackendProbeFailure(t.Context(), secondFailure, errors.New("second probe failed"))
	}()
	if !waitForIneligible(secondFailure) {
		// The corrected lock scope keeps H2 from changing eligibility until H1
		// commits B. H2 then commits C before H3 can invalidate it.
		releaseFirstStartOnce.Do(func() { close(releaseFirstStart) })
		select {
		case <-h1Done:
		case <-time.After(time.Second):
			t.Fatal("expected H1 to finish before H2 changes eligibility")
		}
		select {
		case <-h1SecondStart:
		case <-time.After(time.Second):
			t.Fatal("expected H2 to start C after H1 commits B")
		}
		go func() {
			h3Done <- p.handleBackendProbeFailure(t.Context(), thirdFailure, errors.New("third probe failed"))
		}()
		releaseSecondStartOnce.Do(func() { close(releaseSecondStart) })
		require.True(t, waitForIneligible(thirdFailure), "expected H3 to invalidate C after H2 commits")
		select {
		case <-h2ThirdFactory:
		case <-time.After(time.Second):
			t.Fatal("expected H3 to block while creating final candidate D")
		}
		select {
		case <-h2Done:
		case <-time.After(time.Second):
			t.Fatal("expected H2 to publish C before H3 creates D")
		}
		publishedRing, installed := snapshotRouting()
		require.NotEmpty(t, publishedRing, "serialized handlers must not publish an empty ring")
		for _, endpoint := range publishedRing {
			require.Contains(t, installed, endpoint, "published ring endpoint has no installed child exporter")
		}
		releaseThirdFactoryOnce.Do(func() { close(releaseThirdFactory) })
		select {
		case <-h3Done:
		case <-time.After(time.Second):
			t.Fatal("expected H3 to finish after creating D")
		}
		p.updateLock.RLock()
		finalRing := slices.Clone(p.ring.endpoints)
		finalInstalled := make(map[string]struct{}, len(p.exporters))
		for endpoint := range p.exporters {
			finalInstalled[endpoint] = struct{}{}
		}
		p.updateLock.RUnlock()
		require.Equal(t, []string{thirdHandlerCandidate}, finalRing)
		require.Contains(t, finalInstalled, thirdHandlerCandidate)
		require.NotContains(t, finalInstalled, firstHandlerCandidate)
		require.NotContains(t, finalInstalled, secondHandlerCandidate)
		return
	}
	waitForIneligible(secondFailure)
	releaseFirstStartOnce.Do(func() { close(releaseFirstStart) })

	select {
	case <-h1SecondStart:
	case <-time.After(time.Second):
		t.Fatal("expected H1 to select and start C")
	}
	go func() {
		h3Done <- p.handleBackendProbeFailure(t.Context(), thirdFailure, errors.New("third probe failed"))
	}()
	require.True(t, waitForIneligible(thirdFailure), "expected H3 to invalidate C during H1 reconciliation pass 2")
	releaseSecondStartOnce.Do(func() { close(releaseSecondStart) })

	select {
	case <-h2ThirdFactory:
	case <-time.After(time.Second):
		t.Fatal("expected H2 or H3 to block while creating final candidate D")
	}
	select {
	case <-h1Done:
	case <-time.After(time.Second):
		t.Fatal("expected H1 to publish its final routing update")
	}

	publishedRing, installed := snapshotRouting()
	require.NotEmpty(t, publishedRing, "ring must not become empty while H2/H3 create final D")
	require.Contains(t, publishedRing, thirdHandlerCandidate, "final eligible D must be published")
	require.NotEmpty(t, installed, "installed exporters must back the published ring")
	require.Contains(t, installed, thirdHandlerCandidate, "final eligible D must have an installed child exporter")
	require.NotContains(t, publishedRing, firstHandlerCandidate, "stale B must not be published")
	require.NotContains(t, publishedRing, secondHandlerCandidate, "stale C must not be published")
	require.NotContains(t, installed, firstHandlerCandidate, "stale B child exporter must not remain installed")
	require.NotContains(t, installed, secondHandlerCandidate, "stale C child exporter must not remain installed")

	releaseThirdFactoryOnce.Do(func() { close(releaseThirdFactory) })
	for _, done := range []<-chan endpointHealthFailureDecision{h2Done, h3Done} {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("expected remaining active-probe handler to finish")
		}
	}
}

func TestLoadBalancerBackendSubsetActiveProbeConcurrentRecoveriesPublishInstalledRing(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, 1)
	seed := "gateway-14"
	cfg.BackendSubset.Seed = &seed
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled: true,
		Fall:    1,
		Rise:    1,
	}

	baseEndpoint := endpointWithPort("backend-a")
	firstCandidate := endpointWithPort("A")
	secondCandidate := endpointWithPort("C")
	thirdCandidate := endpointWithPort("B")
	starts := &sync.Map{}
	shutdowns := &sync.Map{}
	var p *loadBalancer
	var interleave atomic.Bool
	firstStart := make(chan struct{})
	secondStart := make(chan struct{})
	finalFactory := make(chan struct{})
	releaseFirstStart := make(chan struct{})
	releaseSecondStart := make(chan struct{})
	releaseFinalFactory := make(chan struct{})
	var firstStartOnce sync.Once
	var secondStartOnce sync.Once
	var finalFactoryOnce sync.Once
	var releaseFirstStartOnce sync.Once
	var releaseSecondStartOnce sync.Once
	var releaseFinalFactoryOnce sync.Once
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		if interleave.Load() && endpoint == thirdCandidate {
			finalFactoryOnce.Do(func() { close(finalFactory) })
			<-releaseFinalFactory
		}
		return &countingComponent{
			endpoint:  endpoint,
			starts:    starts,
			shutdowns: shutdowns,
			onStart: func(endpoint string) {
				if !interleave.Load() {
					return
				}
				switch endpoint {
				case firstCandidate:
					firstStartOnce.Do(func() { close(firstStart) })
					<-releaseFirstStart
				case secondCandidate:
					secondStartOnce.Do(func() { close(secondStart) })
					<-releaseSecondStart
				}
			},
		}, nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	h1Done := make(chan endpointHealthSuccessDecision, 1)
	h2Done := make(chan endpointHealthSuccessDecision, 1)
	h3Done := make(chan endpointHealthSuccessDecision, 1)
	releaseAll := func() {
		releaseFirstStartOnce.Do(func() { close(releaseFirstStart) })
		releaseSecondStartOnce.Do(func() { close(releaseSecondStart) })
		releaseFinalFactoryOnce.Do(func() { close(releaseFinalFactory) })
	}
	t.Cleanup(func() {
		releaseAll()
		for _, done := range []<-chan endpointHealthSuccessDecision{h1Done, h2Done, h3Done} {
			select {
			case <-done:
			case <-time.After(time.Second):
			}
		}
		require.NoError(t, p.Shutdown(context.WithoutCancel(t.Context())))
	})

	resolved := []string{"backend-a", "A", "B", "C"}
	p.onBackendChanges(resolved)
	for _, endpoint := range []string{"B", "C", "A"} {
		decision := p.handleBackendProbeFailure(t.Context(), endpoint, errors.New("probe failed"))
		require.True(t, decision.quarantined)
	}
	require.Equal(t, []string{baseEndpoint}, p.ring.endpoints)
	require.Contains(t, p.exporters, baseEndpoint)

	selectEndpoints := p.endpointHealth.settings.backendSubset.selectEndpoints
	require.Equal(t, []string{firstCandidate}, selectEndpoints([]string{baseEndpoint, firstCandidate}))
	require.Equal(t, []string{secondCandidate}, selectEndpoints([]string{baseEndpoint, firstCandidate, secondCandidate}))
	require.Equal(t, []string{thirdCandidate}, selectEndpoints([]string{baseEndpoint, firstCandidate, secondCandidate, thirdCandidate}))

	waitForIneligible := func(endpoint string) bool {
		t.Helper()
		deadline := time.After(time.Second)
		for !p.endpointHealth.currentlyEligible(endpoint) {
			select {
			case <-deadline:
				return false
			default:
				runtime.Gosched()
			}
		}
		return true
	}
	snapshotRouting := func() ([]string, map[string]struct{}) {
		// The final-B factory barrier holds updateLock before map/ring mutation.
		publishedRing := slices.Clone(p.ring.endpoints)
		installed := make(map[string]struct{}, len(p.exporters))
		for endpoint := range p.exporters {
			installed[endpoint] = struct{}{}
		}
		return publishedRing, installed
	}

	interleave.Store(true)
	go func() {
		h1Done <- p.handleBackendProbeSuccess(t.Context(), firstCandidate)
	}()
	select {
	case <-firstStart:
	case <-time.After(time.Second):
		t.Fatal("expected H1 to start A")
	}
	go func() {
		h2Done <- p.handleBackendProbeSuccess(t.Context(), secondCandidate)
	}()

	if !waitForIneligible(secondCandidate) {
		releaseFirstStartOnce.Do(func() { close(releaseFirstStart) })
		select {
		case <-h1Done:
		case <-time.After(time.Second):
			t.Fatal("expected H1 to finish before H2 changes eligibility")
		}
		select {
		case <-secondStart:
		case <-time.After(time.Second):
			t.Fatal("expected H2 to start C after H1 commits A")
		}
		go func() {
			h3Done <- p.handleBackendProbeSuccess(t.Context(), thirdCandidate)
		}()
		releaseSecondStartOnce.Do(func() { close(releaseSecondStart) })
		require.True(t, waitForIneligible(thirdCandidate), "expected H3 to make B the selected endpoint")
		select {
		case <-finalFactory:
		case <-time.After(time.Second):
			t.Fatal("expected H3 to block while creating B")
		}
		select {
		case <-h2Done:
		case <-time.After(time.Second):
			t.Fatal("expected H2 to publish C before H3 creates B")
		}
		publishedRing, installed := snapshotRouting()
		require.NotEmpty(t, publishedRing, "serialized recoveries must not publish an empty ring")
		for _, endpoint := range publishedRing {
			require.Contains(t, installed, endpoint, "published ring endpoint has no installed child exporter")
		}
		require.NotContains(t, installed, firstCandidate)
		releaseFinalFactoryOnce.Do(func() { close(releaseFinalFactory) })
		select {
		case <-h3Done:
		case <-time.After(time.Second):
			t.Fatal("expected H3 to finish after creating B")
		}
		p.updateLock.RLock()
		finalRing := slices.Clone(p.ring.endpoints)
		finalInstalled := make(map[string]struct{}, len(p.exporters))
		for endpoint := range p.exporters {
			finalInstalled[endpoint] = struct{}{}
		}
		p.updateLock.RUnlock()
		require.Equal(t, []string{thirdCandidate}, finalRing)
		require.Contains(t, finalInstalled, thirdCandidate)
		require.NotContains(t, finalInstalled, firstCandidate)
		require.NotContains(t, finalInstalled, secondCandidate)
		return
	}

	releaseFirstStartOnce.Do(func() { close(releaseFirstStart) })
	select {
	case <-secondStart:
	case <-time.After(time.Second):
		t.Fatal("expected H1 to select and start C")
	}
	go func() {
		h3Done <- p.handleBackendProbeSuccess(t.Context(), thirdCandidate)
	}()
	require.True(t, waitForIneligible(thirdCandidate), "expected H3 to make B the selected endpoint")
	releaseSecondStartOnce.Do(func() { close(releaseSecondStart) })

	select {
	case <-finalFactory:
	case <-time.After(time.Second):
		t.Fatal("expected H2 or H3 to block while creating B")
	}
	select {
	case <-h1Done:
	case <-time.After(time.Second):
		t.Fatal("expected H1 to publish its final routing update")
	}
	publishedRing, installed := snapshotRouting()
	require.NotEmpty(t, publishedRing, "ring must not become empty while H2/H3 create B")
	require.Contains(t, publishedRing, thirdCandidate, "final eligible B must be published")
	require.NotEmpty(t, installed, "installed exporters must back the published ring")
	require.Contains(t, installed, thirdCandidate, "final eligible B must have an installed child exporter")
	require.NotContains(t, publishedRing, firstCandidate, "stale A must not be published")
	require.NotContains(t, publishedRing, secondCandidate, "stale C must not be published")
	require.NotContains(t, installed, firstCandidate, "stale A child exporter must not remain installed")
	require.NotContains(t, installed, secondCandidate, "stale C child exporter must not remain installed")

	releaseFinalFactoryOnce.Do(func() { close(releaseFinalFactory) })
	for _, done := range []<-chan endpointHealthSuccessDecision{h2Done, h3Done} {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("expected remaining recovery handler to finish")
		}
	}
}

func TestLoadBalancerBackendSubsetActiveProbeFailureOutsideSelectionDoesNotCreateExporter(t *testing.T) {
	p, creates, _ := newBackendSubsetActiveProbeTestLoadBalancer(t)
	resolved := backendSubsetTestEndpoints(8, 10417)
	p.onBackendChanges(resolved)
	selected := slices.Clone(p.ring.endpoints)

	var failed string
	for _, endpoint := range normalizeEndpoints(resolved) {
		if !slices.Contains(selected, endpoint) {
			failed = endpoint
			break
		}
	}
	require.NotEmpty(t, failed)

	probed := make(chan string, len(resolved))
	p.activeProbeFunc = func(_ context.Context, endpoint string) error {
		probed <- endpoint
		if endpoint == failed {
			return errors.New("probe failed")
		}
		return nil
	}
	p.runEndpointHealthActiveProbeCycle(t.Context())

	require.Len(t, probed, len(resolved))
	require.NotContains(t, p.exporters, failed)
	require.Equal(t, selected, p.ring.endpoints)
	require.Len(t, p.exporters, 2)
	require.LessOrEqual(t, len(p.ring.endpoints), 2)
	require.LessOrEqual(t, len(p.exporters), 2)
	require.Equal(t, int64(2), creates.Load())
}

func TestLoadBalancerBackendSubsetActiveProbeFailOpenRemainsBounded(t *testing.T) {
	p, _, _ := newBackendSubsetActiveProbeTestLoadBalancer(t)
	resolved := backendSubsetTestEndpoints(10, 10417)
	p.onBackendChanges(resolved)

	probed := make(chan string, len(resolved))
	p.activeProbeFunc = func(_ context.Context, endpoint string) error {
		probed <- endpoint
		return errors.New("probe failed")
	}
	p.runEndpointHealthActiveProbeCycle(t.Context())

	require.Len(t, probed, len(resolved))
	require.True(t, p.endpointHealth.failOpen())
	expected := p.endpointHealth.settings.backendSubset.selectEndpoints(normalizeEndpoints(resolved))
	require.Equal(t, expected, p.ring.endpoints)
	require.Len(t, p.ring.endpoints, 2)
	require.Len(t, p.exporters, 2)
	require.Equal(t, 2, p.routableBackendCount())
	require.LessOrEqual(t, len(p.ring.endpoints), 2)
	require.LessOrEqual(t, len(p.exporters), 2)
}

func TestLoadBalancerBackendSubsetActiveProbeShutdownDuringInFlightProbe(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, 2)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       10 * time.Millisecond,
		Timeout:        time.Second,
		Jitter:         "0%",
		MaxConcurrency: 1,
		Fall:           1,
		Rise:           1,
	}
	shutdowns := &sync.Map{}
	p, err := newLoadBalancer(ts.Logger, cfg, func(_ context.Context, endpoint string) (component.Component, error) {
		return &countingComponent{endpoint: endpoint, shutdowns: shutdowns}, nil
	}, tb)
	require.NoError(t, err)

	probeStarted := make(chan struct{})
	probeCanceled := make(chan struct{})
	var startOnce sync.Once
	var cancelOnce sync.Once
	p.activeProbeFunc = func(ctx context.Context, _ string) error {
		startOnce.Do(func() { close(probeStarted) })
		<-ctx.Done()
		cancelOnce.Do(func() { close(probeCanceled) })
		return ctx.Err()
	}

	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			shutdownCtx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			require.NoError(t, p.Shutdown(shutdownCtx))
		})
	}
	defer shutdown()

	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	select {
	case <-probeStarted:
	case <-time.After(time.Second):
		t.Fatal("expected active probe to be in flight")
	}

	shutdown()
	select {
	case <-probeCanceled:
	case <-time.After(time.Second):
		t.Fatal("expected shutdown to cancel the in-flight probe")
	}
}

func TestLoadBalancerBackendSubsetRecordsSelectionTelemetry(t *testing.T) {
	ts, tb, telemetry := getTelemetryAssetsWithReader(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, 2)
	seed := "gateway-1"
	cfg.BackendSubset.Seed = &seed
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	resolved := backendSubsetTestEndpoints(10, 10417)
	p.onBackendChanges(resolved)
	metadatatest.AssertEqualLoadbalancerNumSelectedBackends(t, telemetry, []metricdata.DataPoint[int64]{
		{Value: 2},
	}, metricdatatest.IgnoreTimestamp())

	removedSelected := p.ring.endpoints[0]
	resolved = slices.DeleteFunc(resolved, func(endpoint string) bool {
		return endpoint == removedSelected
	})
	p.onBackendChanges(resolved)

	metadatatest.AssertEqualLoadbalancerNumSelectedBackends(t, telemetry, []metricdata.DataPoint[int64]{
		{Value: 2},
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualLoadbalancerBackendSubsetDisplacementTotal(t, telemetry, []metricdata.DataPoint[int64]{
		{Value: 1},
	}, metricdatatest.IgnoreTimestamp())
}

func TestRemoveExtraExporters(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return newNopMockExporter(), nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NotNil(t, p)
	require.NoError(t, err)

	p.addMissingExporters(t.Context(), []string{"endpoint-1", "endpoint-2"})
	resolved := []string{"endpoint-1"}

	// test
	removed := p.removeExtraExportersLocked(resolved)
	p.drainRemovedExporters(t.Context(), removed)

	// verify
	assert.Len(t, p.exporters, 1)
	assert.NotContains(t, p.exporters, endpointWithPort("endpoint-2"))
}

func TestLoadBalancerShutdownWaitsForAsyncRemovedExporterCleanup(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return newNopMockExporter(), nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	cleanupStarted := make(chan struct{})
	releaseCleanup := make(chan struct{})
	exporterShutdownStarted := make(chan struct{})
	releaseExporterShutdown := make(chan struct{})
	var releaseCleanupOnce sync.Once
	var releaseExporterShutdownOnce sync.Once
	defer releaseCleanupOnce.Do(func() { close(releaseCleanup) })
	defer releaseExporterShutdownOnce.Do(func() { close(releaseExporterShutdown) })

	p.onExporterRemove = func(context.Context, string, *wrappedExporter) error {
		close(cleanupStarted)
		<-releaseCleanup
		return nil
	}
	p.exporters["endpoint-1:4317"] = newWrappedExporter(&blockingShutdownComponent{
		started: exporterShutdownStarted,
		release: releaseExporterShutdown,
	}, "endpoint-1:4317")

	p.cleanupBackendWithoutDrain(t.Context(), "endpoint-1:4317")
	require.Eventually(t, func() bool {
		select {
		case <-cleanupStarted:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)

	shutdownDone := make(chan error, 1)
	var shutdownReturned atomic.Bool
	go func() {
		err := p.Shutdown(t.Context())
		shutdownReturned.Store(true)
		shutdownDone <- err
	}()

	assert.Never(t, shutdownReturned.Load, 50*time.Millisecond, 10*time.Millisecond)

	releaseCleanupOnce.Do(func() { close(releaseCleanup) })
	require.Eventually(t, func() bool {
		select {
		case <-exporterShutdownStarted:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)
	assert.Never(t, shutdownReturned.Load, 50*time.Millisecond, 10*time.Millisecond)

	releaseExporterShutdownOnce.Do(func() { close(releaseExporterShutdown) })
	require.NoError(t, <-shutdownDone)
}

func TestAddMissingExporters(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	exporterFactory := exporter.NewFactory(component.MustNewType("otlp"), func() component.Config {
		return &otlpexporter.Config{}
	}, exporter.WithTraces(func(
		_ context.Context,
		_ exporter.Settings,
		_ component.Config,
	) (exporter.Traces, error) {
		return newNopMockTracesExporter(), nil
	}, component.StabilityLevelDevelopment))
	fn := func(ctx context.Context, endpoint string) (component.Component, error) {
		oCfg := cfg.Protocol.OTLP
		oCfg.ClientConfig.Endpoint = endpoint
		return exporterFactory.CreateTraces(ctx, exportertest.NewNopSettings(exporterFactory.Type()), &oCfg)
	}

	p, err := newLoadBalancer(ts.Logger, cfg, fn, tb)
	require.NotNil(t, p)
	require.NoError(t, err)

	p.exporters["endpoint-1:4317"] = newNopMockExporter()
	resolved := []string{"endpoint-1", "endpoint-2"}

	// test
	p.addMissingExporters(t.Context(), resolved)

	// verify
	assert.Len(t, p.exporters, 2)
	assert.Contains(t, p.exporters, "endpoint-2:4317")
}

func TestFailedToAddMissingExporters(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	expectedErr := errors.New("some expected error")
	exporterFactory := exporter.NewFactory(component.MustNewType("otlp"), func() component.Config {
		return &otlpexporter.Config{}
	}, exporter.WithTraces(func(
		_ context.Context,
		_ exporter.Settings,
		_ component.Config,
	) (exporter.Traces, error) {
		return nil, expectedErr
	}, component.StabilityLevelDevelopment))
	fn := func(ctx context.Context, endpoint string) (component.Component, error) {
		oCfg := cfg.Protocol.OTLP
		oCfg.ClientConfig.Endpoint = endpoint
		return exporterFactory.CreateTraces(ctx, exportertest.NewNopSettings(metadata.Type), &oCfg)
	}

	p, err := newLoadBalancer(ts.Logger, cfg, fn, tb)
	require.NotNil(t, p)
	require.NoError(t, err)

	p.exporters["endpoint-1:4317"] = newNopMockExporter()
	resolved := []string{"endpoint-1", "endpoint-2"}

	// test
	p.addMissingExporters(t.Context(), resolved)

	// verify
	assert.Len(t, p.exporters, 1)
	assert.Contains(t, p.exporters, "endpoint-1:4317")
}

func TestLoadBalancerEndpointHealthExcludesQuarantinedEndpoint(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	require.Contains(t, p.exporters, "endpoint-1:4317")
	require.Contains(t, p.exporters, "endpoint-2:4317")

	decision := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.endpointLocal)
	require.True(t, decision.quarantined)
	require.NotContains(t, p.exporters, "endpoint-1:4317")
	require.Contains(t, p.exporters, "endpoint-2:4317")

	for i := range 100 {
		_, endpoint, err := p.exporterAndEndpoint([]byte{byte(i), byte(i >> 8), byte(i >> 16), byte(i >> 24)})
		require.NoError(t, err)
		assert.NotEqual(t, "endpoint-1:4317", endpoint)
	}
}

func TestLoadBalancerEndpointHealthActiveProbeExcludesAndRecoversEndpoint(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       time.Second,
		Timeout:        100 * time.Millisecond,
		Jitter:         "0%",
		MaxConcurrency: 2,
		Fall:           2,
		Rise:           2,
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	routingID := findRoutingIDForEndpoint(t, p.ring, "endpoint-1:4317")

	decision := p.handleBackendProbeFailure(t.Context(), "endpoint-1:4317", errors.New("probe failed"))
	require.False(t, decision.quarantined)
	require.Contains(t, p.exporters, "endpoint-1:4317")

	decision = p.handleBackendProbeFailure(t.Context(), "endpoint-1:4317", errors.New("probe failed"))
	require.True(t, decision.quarantined)
	require.NotContains(t, p.exporters, "endpoint-1:4317")

	_, endpoint, err := p.exporterAndEndpoint([]byte(routingID))
	require.NoError(t, err)
	require.Equal(t, "endpoint-2:4317", endpoint)

	success := p.handleBackendProbeSuccess(t.Context(), "endpoint-1:4317")
	require.False(t, success.recovered)
	require.NotContains(t, p.exporters, "endpoint-1:4317")

	success = p.handleBackendProbeSuccess(t.Context(), "endpoint-1:4317")
	require.True(t, success.recovered)
	require.Contains(t, p.exporters, "endpoint-1:4317")

	_, endpoint, err = p.exporterAndEndpoint([]byte(routingID))
	require.NoError(t, err)
	require.Equal(t, "endpoint-1:4317", endpoint)
}

func TestLoadBalancerEndpointHealthActiveProbeFailsOpenWhenEveryEndpointIsUnhealthy(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       time.Second,
		Timeout:        100 * time.Millisecond,
		Jitter:         "0%",
		MaxConcurrency: 2,
		Fall:           1,
		Rise:           1,
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	endpoint1Original := p.exporters["endpoint-1:4317"]
	endpoint2Original := p.exporters["endpoint-2:4317"]

	decision := p.handleBackendProbeFailure(t.Context(), "endpoint-1:4317", errors.New("probe failed"))
	require.True(t, decision.quarantined)
	require.False(t, decision.failOpen)

	decision = p.handleBackendProbeFailure(t.Context(), "endpoint-2:4317", errors.New("probe failed"))
	require.True(t, decision.quarantined)
	require.True(t, decision.failOpen)
	require.Contains(t, decision.eligible, "endpoint-1:4317")
	require.Contains(t, decision.eligible, "endpoint-2:4317")
	require.NotSame(t, endpoint1Original, p.exporters["endpoint-1:4317"])
	require.NotSame(t, endpoint2Original, p.exporters["endpoint-2:4317"])
}

func TestLoadBalancerEndpointHealthActiveProbeUpdatesExistingHealthMetrics(t *testing.T) {
	ts, tb, telemetry := getTelemetryAssetsWithReader(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       time.Second,
		Timeout:        100 * time.Millisecond,
		Jitter:         "0%",
		MaxConcurrency: 2,
		Fall:           1,
		Rise:           1,
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	require.NoError(t, p.registerEndpointStateCallbacks())

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	p.handleBackendProbeFailure(t.Context(), "endpoint-1:4317", errors.New("probe failed"))
	p.handleBackendProbeSuccess(t.Context(), "endpoint-1:4317")

	metadatatest.AssertEqualLoadbalancerBackendQuarantineTotal(t, telemetry, []metricdata.DataPoint[int64]{
		{
			Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-1:4317"), attribute.String("reason", "active_probe")),
			Value:      1,
		},
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualLoadbalancerBackendUnquarantineTotal(t, telemetry, []metricdata.DataPoint[int64]{
		{
			Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-1:4317"), attribute.String("reason", "active_probe")),
			Value:      1,
		},
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualLoadbalancerBackendState(t, telemetry, []metricdata.DataPoint[int64]{
		{
			Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-1:4317"), attribute.String("state", "eligible")),
			Value:      1,
		},
		{
			Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-2:4317"), attribute.String("state", "eligible")),
			Value:      1,
		},
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualLoadbalancerBackends(t, telemetry, []metricdata.DataPoint[int64]{
		{Attributes: attribute.NewSet(attribute.String("state", "eligible")), Value: 2},
		{Attributes: attribute.NewSet(attribute.String("state", "quarantined")), Value: 0},
	}, metricdatatest.IgnoreTimestamp())
}

func TestLoadBalancerEndpointHealthProbeRecoveryKeepsActiveTransportQuarantineMetrics(t *testing.T) {
	ts, tb, telemetry := getTelemetryAssetsWithReader(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       time.Second,
		Timeout:        100 * time.Millisecond,
		Jitter:         "0%",
		MaxConcurrency: 2,
		Fall:           1,
		Rise:           1,
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}
	now := time.Unix(100, 0)

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	require.NoError(t, p.registerEndpointStateCallbacks())
	p.endpointHealth.settings.now = func() time.Time { return now }
	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})

	transportFailure := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, transportFailure.quarantined)
	probeFailure := p.handleBackendProbeFailure(t.Context(), "endpoint-1:4317", errors.New("probe failed"))
	require.True(t, probeFailure.quarantined)

	probeSuccess := p.handleBackendProbeSuccess(t.Context(), "endpoint-1:4317")
	require.False(t, probeSuccess.recovered)
	require.NotContains(t, p.exporters, "endpoint-1:4317")
	_, err = telemetry.GetMetric("otelcol_loadbalancer_backend_unquarantine_total")
	require.Error(t, err)
	metadatatest.AssertEqualLoadbalancerBackendState(t, telemetry, []metricdata.DataPoint[int64]{
		{
			Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-1:4317"), attribute.String("state", "quarantined")),
			Value:      1,
		},
		{
			Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-2:4317"), attribute.String("state", "eligible")),
			Value:      1,
		},
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualLoadbalancerBackends(t, telemetry, []metricdata.DataPoint[int64]{
		{Attributes: attribute.NewSet(attribute.String("state", "eligible")), Value: 1},
		{Attributes: attribute.NewSet(attribute.String("state", "quarantined")), Value: 1},
	}, metricdatatest.IgnoreTimestamp())
}

func TestLoadBalancerEndpointHealthActiveProbeCycleUsesTCPConnectAndRecoversEndpoint(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       time.Second,
		Timeout:        100 * time.Millisecond,
		Jitter:         "0%",
		MaxConcurrency: 2,
		Fall:           1,
		Rise:           1,
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	reachable := listenTCPForProbe(t, "127.0.0.1:0")
	unreachableAddr := reserveTCPAddr(t)

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{reachable.Addr().String(), unreachableAddr})
	routingID := findRoutingIDForEndpoint(t, p.ring, unreachableAddr)

	p.runEndpointHealthActiveProbeCycle(t.Context())

	require.NotContains(t, p.exporters, unreachableAddr)
	_, endpoint, err := p.exporterAndEndpoint([]byte(routingID))
	require.NoError(t, err)
	require.NotEqual(t, unreachableAddr, endpoint)

	recovered := listenTCPForProbe(t, unreachableAddr)
	defer recovered.Close()

	p.runEndpointHealthActiveProbeCycle(t.Context())

	require.Contains(t, p.exporters, unreachableAddr)
	_, endpoint, err = p.exporterAndEndpoint([]byte(routingID))
	require.NoError(t, err)
	require.Equal(t, unreachableAddr, endpoint)
}

func TestLoadBalancerEndpointHealthActiveProbeCycleHonorsMaxConcurrency(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       time.Second,
		Timeout:        100 * time.Millisecond,
		Jitter:         "0%",
		MaxConcurrency: 2,
		Fall:           1,
		Rise:           1,
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	p.onBackendChanges([]string{"endpoint-1", "endpoint-2", "endpoint-3", "endpoint-4"})

	var active atomic.Int64
	var maxActive atomic.Int64
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	p.activeProbeFunc = func(ctx context.Context, _ string) error {
		current := active.Add(1)
		for {
			observedMax := maxActive.Load()
			if current <= observedMax || maxActive.CompareAndSwap(observedMax, current) {
				break
			}
		}
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		active.Add(-1)
		return nil
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		p.runEndpointHealthActiveProbeCycle(t.Context())
	}()

	requireProbeStarts(t, started, 2)
	select {
	case <-started:
		t.Fatal("active_probe exceeded max_concurrency before a probe completed")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("active probe cycle did not finish")
	}
	require.LessOrEqual(t, maxActive.Load(), int64(2))
}

func TestLoadBalancerEndpointHealthActiveProbeLoopStopsOnShutdown(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       10 * time.Millisecond,
		Timeout:        time.Minute,
		Jitter:         "0%",
		MaxConcurrency: 1,
		Fall:           1,
		Rise:           1,
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	p.onBackendChanges([]string{"endpoint-1"})

	probeStarted := make(chan struct{})
	var startedOnce sync.Once
	p.activeProbeFunc = func(ctx context.Context, _ string) error {
		startedOnce.Do(func() { close(probeStarted) })
		<-ctx.Done()
		return ctx.Err()
	}

	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	select {
	case <-probeStarted:
	case <-time.After(time.Second):
		t.Fatal("expected active probe loop to start")
	}

	shutdownCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, p.Shutdown(shutdownCtx))
}

func TestLoadBalancerEndpointHealthActiveProbeLoopWaitsBeforeFirstCycle(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       200 * time.Millisecond,
		Timeout:        50 * time.Millisecond,
		Jitter:         "0%",
		MaxConcurrency: 1,
		Fall:           1,
		Rise:           1,
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	p.onBackendChanges([]string{"endpoint-1"})

	probeStarted := make(chan struct{}, 1)
	p.activeProbeFunc = func(context.Context, string) error {
		probeStarted <- struct{}{}
		return nil
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.runEndpointHealthActiveProbeLoop(ctx)
	}()

	select {
	case <-probeStarted:
		cancel()
		<-done
		t.Fatal("active probe loop started before the first interval elapsed")
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("active probe loop did not stop after cancellation")
	}
}

func TestLoadBalancerEndpointHealthRemovesDNSStaleEndpoint(t *testing.T) {
	ts, tb, telemetry := getTelemetryAssetsWithReader(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	var shutdowns sync.Map
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		return &countingComponent{endpoint: endpoint, shutdowns: &shutdowns}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	require.NoError(t, p.registerEndpointStateCallbacks())

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	drainStarted := make(chan struct{})
	releaseDrain := make(chan struct{})
	var drainStartedOnce sync.Once
	var releaseDrainOnce sync.Once
	defer releaseDrainOnce.Do(func() { close(releaseDrain) })
	p.onExporterRemove = func(context.Context, string, *wrappedExporter) error {
		drainStartedOnce.Do(func() { close(drainStarted) })
		<-releaseDrain
		return nil
	}

	removalDone := make(chan struct{})
	go func() {
		p.onBackendChanges([]string{"endpoint-2"})
		close(removalDone)
	}()
	select {
	case <-drainStarted:
	case <-time.After(time.Second):
		t.Fatal("expected removed exporter drain to start")
	}

	require.NotContains(t, p.exporters, "endpoint-1:4317")
	require.Contains(t, p.exporters, "endpoint-2:4317")
	metadatatest.AssertEqualLoadbalancerBackendState(t, telemetry, []metricdata.DataPoint[int64]{
		{
			Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-2:4317"), attribute.String("state", "eligible")),
			Value:      1,
		},
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualLoadbalancerBackends(t, telemetry, []metricdata.DataPoint[int64]{
		{Attributes: attribute.NewSet(attribute.String("state", "eligible")), Value: 1},
		{Attributes: attribute.NewSet(attribute.String("state", "quarantined")), Value: 0},
	}, metricdatatest.IgnoreTimestamp())
	releaseDrainOnce.Do(func() { close(releaseDrain) })
	select {
	case <-removalDone:
	case <-time.After(time.Second):
		t.Fatal("removed exporter drain did not finish")
	}
	require.Eventually(t, func() bool {
		count, ok := shutdowns.Load("endpoint-1:4317")
		return ok && count.(*atomic.Int64).Load() > 0
	}, time.Second, 10*time.Millisecond)
}

func TestLoadBalancerEndpointHealthFailOpenRefreshesFailedExporter(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	endpoint1Original := p.exporters["endpoint-1:4317"]
	endpoint2Original := p.exporters["endpoint-2:4317"]

	decision := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.False(t, decision.failOpen)

	decision = p.handleBackendFailure(t.Context(), "endpoint-2:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.True(t, decision.failOpen)
	require.Contains(t, decision.eligible, "endpoint-1:4317")
	require.Contains(t, decision.eligible, "endpoint-2:4317")
	require.NotSame(t, endpoint1Original, p.exporters["endpoint-1:4317"])
	require.NotSame(t, endpoint2Original, p.exporters["endpoint-2:4317"])
}

func TestLoadBalancerEndpointHealthFailOpenKeepsExporterWhenRefreshFails(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)

	var endpoint2Creations atomic.Int64
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		if endpoint == "endpoint-2:4317" && endpoint2Creations.Add(1) > 1 {
			return nil, errors.New("endpoint-2 refresh failed")
		}
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	endpoint2Original := p.exporters["endpoint-2:4317"]

	decision := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.False(t, decision.failOpen)

	decision = p.handleBackendFailure(t.Context(), "endpoint-2:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.failOpen)
	require.Same(t, endpoint2Original, p.exporters["endpoint-2:4317"])

	routingID := findRoutingIDForEndpoint(t, p.ring, "endpoint-2:4317")
	exporter, endpoint, err := p.exporterAndEndpoint([]byte(routingID))
	require.NoError(t, err)
	require.Equal(t, "endpoint-2:4317", endpoint)
	require.Same(t, endpoint2Original, exporter)
}

func TestShouldCommitEndpointHealthFailureNormalizesEligibleEndpoints(t *testing.T) {
	decision := endpointHealthFailureDecision{
		endpointLocal: true,
		eligible:      []string{"endpoint-1"},
	}

	require.False(t, shouldCommitEndpointHealthFailure("endpoint-1:4317", decision))
	require.True(t, shouldCommitEndpointHealthFailure("endpoint-2:4317", decision))
}

func TestLoadBalancerEndpointHealthHealthOnlyFailOpenRefreshesFailedExporter(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	endpoint1Original := p.exporters["endpoint-1:4317"]
	endpoint2Original := p.exporters["endpoint-2:4317"]

	decision := p.handleBackendFailureHealthOnly(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.False(t, decision.failOpen)
	if shouldRerouteDirectFailure(p, "endpoint-1:4317", decision, 0) {
		p.cleanupBackendWithoutDrain(t.Context(), "endpoint-1:4317")
	}

	decision = p.handleBackendFailureHealthOnly(t.Context(), "endpoint-2:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.True(t, decision.failOpen)
	require.Contains(t, decision.eligible, "endpoint-1:4317")
	require.Contains(t, decision.eligible, "endpoint-2:4317")
	require.NotSame(t, endpoint1Original, p.exporters["endpoint-1:4317"])
	require.NotSame(t, endpoint2Original, p.exporters["endpoint-2:4317"])
}

func TestLoadBalancerEndpointHealthHealthOnlyFailOpenKeepsExporterWhenRefreshFails(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)

	var endpoint2Creations atomic.Int64
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		if endpoint == "endpoint-2:4317" && endpoint2Creations.Add(1) > 1 {
			return nil, errors.New("endpoint-2 refresh failed")
		}
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	endpoint2Original := p.exporters["endpoint-2:4317"]

	decision := p.handleBackendFailureHealthOnly(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	if shouldRerouteDirectFailure(p, "endpoint-1:4317", decision, 0) {
		p.cleanupBackendWithoutDrain(t.Context(), "endpoint-1:4317")
	}

	decision = p.handleBackendFailureHealthOnly(t.Context(), "endpoint-2:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.failOpen)
	require.Same(t, endpoint2Original, p.exporters["endpoint-2:4317"])

	routingID := findRoutingIDForEndpoint(t, p.ring, "endpoint-2:4317")
	exporter, endpoint, err := p.exporterAndEndpoint([]byte(routingID))
	require.NoError(t, err)
	require.Equal(t, "endpoint-2:4317", endpoint)
	require.Same(t, endpoint2Original, exporter)
}

func TestLoadBalancerEndpointHealthSuccessRecoversFailOpenRing(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	decision := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	decision = p.handleBackendFailure(t.Context(), "endpoint-2:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.failOpen)

	p.handleBackendSuccess("endpoint-1:4317")

	require.False(t, p.endpointHealth.failOpen())
	for i := range 100 {
		_, endpoint, err := p.exporterAndEndpoint([]byte{byte(i), byte(i >> 8), byte(i >> 16), byte(i >> 24)})
		require.NoError(t, err)
		assert.Equal(t, "endpoint-1:4317", endpoint)
	}
}

func TestLoadBalancerEndpointHealthHealthySuccessDoesNotRebuildRing(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	var created atomic.Int64
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		created.Add(1)
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	require.Equal(t, int64(2), created.Load())
	created.Store(0)
	originalRing := p.ring

	p.handleBackendSuccess("endpoint-1:4317")

	require.Zero(t, created.Load())
	require.Same(t, originalRing, p.ring)
}

func TestLoadBalancerEndpointHealthRebuildsRingAfterQuarantineExpires(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.QuarantineDuration = 30 * time.Second
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}
	now := time.Unix(100, 0)

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	p.endpointHealth.settings.now = func() time.Time { return now }

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	routingID := findRoutingIDForEndpoint(t, p.ring, "endpoint-1:4317")

	decision := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.NotContains(t, p.exporters, "endpoint-1:4317")

	now = now.Add(31 * time.Second)

	_, endpoint, err := p.exporterAndEndpoint([]byte(routingID))
	require.NoError(t, err)
	require.Equal(t, "endpoint-1:4317", endpoint)
	require.Contains(t, p.exporters, "endpoint-1:4317")
}

func TestQueueRetryLookupPreservesQuarantineExpiryForRingRecovery(t *testing.T) {
	settings, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	cfg.EndpointHealth.RerouteOnFailure = true
	cfg.EndpointHealth.MaxRerouteAttempts = 1
	cfg.EndpointHealth.QuarantineDuration = 30 * time.Second
	lb, err := newLoadBalancer(settings.Logger, cfg, func(context.Context, string) (component.Component, error) {
		return mockComponent{}, nil
	}, tb)
	require.NoError(t, err)
	lb.endpointHealth.settings.now = func() time.Time { return time.Unix(100, 0) }
	lb.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	key := findRoutingIDForEndpoint(t, lb.ring, "endpoint-1:4317")
	decision := lb.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	reads := 0
	lb.endpointHealth.settings.now = func() time.Time {
		reads++
		if reads == 1 {
			return time.Unix(129, 0)
		}
		return time.Unix(131, 0)
	}
	_, _, err = lb.exporterAndEndpointForQueueAttempt([]byte(key), 3)
	require.NoError(t, err)
	_, endpoint, err := lb.exporterAndEndpoint([]byte(key))
	require.NoError(t, err)
	require.Equal(t, "endpoint-1:4317", endpoint, "the next lookup must commit expiry recovery to the ring")
}

func TestLoadBalancerEndpointStateReportsCurrentMembershipOnly(t *testing.T) {
	ts, tb, telemetry := getTelemetryAssetsWithReader(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	require.NoError(t, p.registerEndpointStateCallbacks())

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2", "endpoint-3"})
	p.onBackendChanges([]string{"endpoint-3", "endpoint-4"})
	p.onBackendChanges([]string{"endpoint-4", "endpoint-5"})

	// Departed endpoints must not be reported; steady state must be stable
	// across collections.
	for range 3 {
		metadatatest.AssertEqualLoadbalancerBackendState(t, telemetry, []metricdata.DataPoint[int64]{
			{
				Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-4:4317"), attribute.String("state", "eligible")),
				Value:      1,
			},
			{
				Attributes: attribute.NewSet(attribute.String("endpoint", "endpoint-5:4317"), attribute.String("state", "eligible")),
				Value:      1,
			},
		}, metricdatatest.IgnoreTimestamp())
		metadatatest.AssertEqualLoadbalancerBackends(t, telemetry, []metricdata.DataPoint[int64]{
			{Attributes: attribute.NewSet(attribute.String("state", "eligible")), Value: 2},
			{Attributes: attribute.NewSet(attribute.String("state", "quarantined")), Value: 0},
		}, metricdatatest.IgnoreTimestamp())
	}
}

func TestLoadBalancerEndpointStateStableUnderDeltaTemporality(t *testing.T) {
	reader := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(func(sdkmetric.InstrumentKind) metricdata.Temporality {
		return metricdata.DeltaTemporality
	}))
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })
	settings := exportertest.NewNopSettings(metadata.Type)
	settings.MeterProvider = provider
	tb, err := metadata.NewTelemetryBuilder(settings.TelemetrySettings)
	require.NoError(t, err)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(settings.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	require.NoError(t, p.registerEndpointStateCallbacks())
	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})

	for range 3 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &rm))
		var eligible int64
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name != "otelcol_loadbalancer_backends" {
					continue
				}
				for _, dp := range m.Data.(metricdata.Gauge[int64]).DataPoints {
					if state, _ := dp.Attributes.Value("state"); state.AsString() == "eligible" {
						eligible += dp.Value
					}
				}
			}
		}
		require.Equal(t, int64(2), eligible)
	}
}

func TestLoadBalancerEndpointHealthAlreadyQuarantinedFailureRefreshesStaleRing(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)

	endpoint2CreateStarted := make(chan struct{})
	releaseEndpoint2Create := make(chan struct{})
	var blockedEndpoint2Create atomic.Bool
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		if endpoint == "endpoint-2:4317" && blockedEndpoint2Create.CompareAndSwap(false, true) {
			close(endpoint2CreateStarted)
			select {
			case <-releaseEndpoint2Create:
			case <-time.After(5 * time.Second):
				return nil, errors.New("timed out waiting to release endpoint-2 creation")
			}
		}
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	p.endpointHealth.reconcile([]string{"endpoint-1:4317", "endpoint-2:4317"})
	p.ring = newHashRing([]string{"endpoint-1:4317", "endpoint-2:4317"})
	p.exporters = map[string]*wrappedExporter{
		"endpoint-1:4317": newWrappedExporter(mockComponent{}, "endpoint-1:4317"),
	}
	routingID := findRoutingIDForEndpoint(t, p.ring, "endpoint-1:4317")

	firstFailureDone := make(chan endpointHealthFailureDecision, 1)
	go func() {
		firstFailureDone <- p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	}()

	require.Eventually(t, func() bool {
		select {
		case <-endpoint2CreateStarted:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)

	secondDecision := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, secondDecision.endpointLocal)
	require.False(t, secondDecision.quarantined)
	require.Equal(t, []string{"endpoint-2:4317"}, secondDecision.eligible)

	_, endpoint, err := p.exporterAndEndpoint([]byte(routingID))
	require.NoError(t, err)
	require.Equal(t, "endpoint-2:4317", endpoint)
	require.Contains(t, p.exporters, "endpoint-2:4317")
	require.NotContains(t, p.exporters, "endpoint-1:4317")

	close(releaseEndpoint2Create)
	firstDecision := <-firstFailureDone
	require.True(t, firstDecision.quarantined)
}

func TestLoadBalancerEndpointHealthCreatesExportersOutsideUpdateLock(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)

	var p *loadBalancer
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		if p != nil {
			acquired := make(chan struct{})
			go func() {
				p.updateLock.RLock()
				defer p.updateLock.RUnlock()
				close(acquired)
			}()

			select {
			case <-acquired:
			case <-time.After(100 * time.Millisecond):
				return nil, errors.New("componentFactory called while updateLock is held")
			}
		}
		return mockComponent{}, nil
	}

	var err error
	p, err = newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
	decision := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	decision = p.handleBackendFailure(t.Context(), "endpoint-2:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.failOpen)

	p.updateLock.Lock()
	delete(p.exporters, "endpoint-1:4317")
	p.updateLock.Unlock()

	p.handleBackendSuccess("endpoint-1:4317")
	require.Contains(t, p.exporters, "endpoint-1:4317")
}

func TestLoadBalancerEndpointHealthResolverRecomputesEligibilityBeforeRingInstall(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)

	var shutdowns sync.Map
	var starts sync.Map
	var blockedEndpoint1 atomic.Bool
	endpoint1CreateBlocked := make(chan struct{})
	releaseEndpoint1Create := make(chan struct{})
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		if endpoint == "endpoint-1:4317" && blockedEndpoint1.CompareAndSwap(false, true) {
			close(endpoint1CreateBlocked)
			select {
			case <-releaseEndpoint1Create:
			case <-time.After(5 * time.Second):
				return nil, errors.New("timed out waiting to release endpoint-1 creation")
			}
		}
		return &countingComponent{endpoint: endpoint, starts: &starts, shutdowns: &shutdowns}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	resolverDone := make(chan struct{})
	go func() {
		p.onBackendChanges([]string{"endpoint-1", "endpoint-2"})
		close(resolverDone)
	}()

	require.Eventually(t, func() bool {
		select {
		case <-endpoint1CreateBlocked:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)

	decision := p.handleBackendFailure(t.Context(), "endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.Equal(t, []string{"endpoint-2:4317"}, decision.eligible)

	close(releaseEndpoint1Create)
	require.Eventually(t, func() bool {
		select {
		case <-resolverDone:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)

	p.updateLock.RLock()
	for _, item := range p.ring.items {
		require.NotEqual(t, "endpoint-1:4317", item.endpoint)
	}
	p.updateLock.RUnlock()

	require.NotContains(t, p.exporters, "endpoint-1:4317")
	require.Contains(t, p.exporters, "endpoint-2:4317")
	_, endpoint1Started := starts.Load("endpoint-1:4317")
	require.False(t, endpoint1Started)
	require.Eventually(t, func() bool {
		count, ok := shutdowns.Load("endpoint-1:4317")
		return ok && count.(*atomic.Int64).Load() > 0
	}, time.Second, 10*time.Millisecond)
	endpoint2Starts, endpoint2Started := starts.Load("endpoint-2:4317")
	require.True(t, endpoint2Started)
	require.Equal(t, int64(1), endpoint2Starts.(*atomic.Int64).Load())

	for i := range 100 {
		_, endpoint, err := p.exporterAndEndpoint([]byte{byte(i), byte(i >> 8), byte(i >> 16), byte(i >> 24)})
		require.NoError(t, err)
		assert.Equal(t, "endpoint-2:4317", endpoint)
	}
}

func TestLoadBalancerEndpointHealthResolverCommitUsesLockedEligibility(t *testing.T) {
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	var shutdowns sync.Map
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		return &countingComponent{endpoint: endpoint, shutdowns: &shutdowns}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)

	resolved := normalizeEndpoints([]string{"endpoint-1", "endpoint-2"})
	reconcile := p.endpointHealth.reconcile(resolved)
	require.Equal(t, []string{"endpoint-1:4317", "endpoint-2:4317"}, reconcile.eligible)
	staleEligible := append([]string(nil), reconcile.eligible...)
	require.Contains(t, staleEligible, "endpoint-1:4317")

	staleEndpoint1 := newWrappedExporter(&countingComponent{endpoint: "endpoint-1:4317", shutdowns: &shutdowns}, "endpoint-1:4317")
	endpoint2 := newWrappedExporter(&countingComponent{endpoint: "endpoint-2:4317", shutdowns: &shutdowns}, "endpoint-2:4317")
	created := []createdExporter{
		{endpoint: "endpoint-1:4317", exporter: staleEndpoint1},
		{endpoint: "endpoint-2:4317", exporter: endpoint2},
	}

	decision := p.endpointHealth.markFailure("endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.Equal(t, []string{"endpoint-2:4317"}, decision.eligible)

	p.updateLock.Lock()
	duplicates, removed := p.commitEndpointHealthResolverUpdateLocked(resolved, created)
	p.updateLock.Unlock()
	p.shutdownCreatedExporters(t.Context(), duplicates)
	p.drainRemovedExporters(t.Context(), removed)

	require.Contains(t, p.exporters, "endpoint-2:4317")
	require.Same(t, endpoint2, p.exporters["endpoint-2:4317"])
	require.NotContains(t, p.exporters, "endpoint-1:4317")
	require.Eventually(t, func() bool {
		count, ok := shutdowns.Load("endpoint-1:4317")
		return ok && count.(*atomic.Int64).Load() > 0
	}, time.Second, 10*time.Millisecond)

	for i := range 100 {
		_, endpoint, err := p.exporterAndEndpoint([]byte{byte(i), byte(i >> 8), byte(i >> 16), byte(i >> 24)})
		require.NoError(t, err)
		assert.Equal(t, "endpoint-2:4317", endpoint)
	}
}

func TestLoadBalancerEndpointHealthResolverCommitDoesNotReadmitExpiredEndpointWithoutExporter(t *testing.T) {
	now := time.Unix(100, 0)
	ts, tb := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return mockComponent{}, nil
	}

	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NoError(t, err)
	p.endpointHealth.settings.now = func() time.Time { return now }

	resolved := normalizeEndpoints([]string{"endpoint-1", "endpoint-2"})
	p.endpointHealth.reconcile(resolved)
	p.exporters["endpoint-2:4317"] = newWrappedExporter(mockComponent{}, "endpoint-2:4317")

	decision := p.endpointHealth.markFailure("endpoint-1:4317", status.Error(codes.Unavailable, "unavailable"))
	require.True(t, decision.quarantined)
	require.Equal(t, []string{"endpoint-2:4317"}, decision.eligible)

	now = now.Add(time.Minute)
	p.updateLock.Lock()
	duplicates, removed := p.commitEndpointHealthResolverUpdateLocked(resolved, nil)
	p.updateLock.Unlock()
	p.shutdownCreatedExporters(t.Context(), duplicates)
	p.drainRemovedExporters(t.Context(), removed)

	require.Contains(t, p.exporters, "endpoint-2:4317")
	require.NotContains(t, p.exporters, "endpoint-1:4317")
	p.updateLock.RLock()
	for _, item := range p.ring.items {
		require.NotEqual(t, "endpoint-1:4317", item.endpoint)
	}
	p.updateLock.RUnlock()

	for i := range 100 {
		_, _, err := p.exporterAndEndpoint([]byte{byte(i), byte(i >> 8), byte(i >> 16), byte(i >> 24)})
		require.NoError(t, err)
	}
}

func TestEndpointWithPort(t *testing.T) {
	for _, tt := range []struct {
		input, expected string
	}{
		{
			"endpoint-1",
			"endpoint-1:4317",
		},
		{
			"endpoint-1:55690",
			"endpoint-1:55690",
		},
	} {
		assert.Equal(t, tt.expected, endpointWithPort(tt.input))
	}
}

func TestFailedExporterInRing(t *testing.T) {
	// this test is based on the discussion in the original PR for this exporter:
	// https://github.com/open-telemetry/opentelemetry-collector-contrib/pull/1542#discussion_r521268180
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			Static: configoptional.Some(StaticResolver{Hostnames: []string{"endpoint-1", "endpoint-2"}}),
		},
	}
	componentFactory := func(_ context.Context, _ string) (component.Component, error) {
		return newNopMockExporter(), nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, tb)
	require.NotNil(t, p)
	require.NoError(t, err)

	err = p.Start(t.Context(), componenttest.NewNopHost())
	require.NoError(t, err)

	// simulate the case where one of the exporters failed to be created and do not exist in the internal map
	// this is a case that we are not even sure that might happen, so, this test case is here to document
	// this behavior. As the solution would require more locks/syncs/checks, we should probably wait to see
	// if this is really a problem in the real world
	resEndpoint := "endpoint-2"
	delete(p.exporters, endpointWithPort(resEndpoint))

	// sanity check
	require.Contains(t, p.res.(*staticResolver).endpoints, resEndpoint)

	// test
	// this trace ID will reach the endpoint-2 -- see the consistent hashing tests for more info
	_, _, err = p.exporterAndEndpoint([]byte{128, 128, 1, 0})

	// verify
	assert.Error(t, err)

	// test
	// this service name will reach the endpoint-2 -- see the consistent hashing tests for more info
	_, _, err = p.exporterAndEndpoint([]byte("get-recommendations-2"))

	// verify
	assert.Error(t, err)
}

func TestNewLoadBalancerInvalidNamespaceAwsResolver(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			AWSCloudMap: configoptional.Some(AWSCloudMapResolver{
				NamespaceName: "",
			}),
		},
	}

	// test
	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)

	// verify
	assert.Nil(t, p)
	assert.True(t, clientcmd.IsConfigurationInvalid(err) || errors.Is(err, errNoNamespace))
}

func TestNewLoadBalancerInvalidServiceAwsResolver(t *testing.T) {
	// prepare
	ts, tb := getTelemetryAssets(t)
	cfg := &Config{
		Resolver: ResolverSettings{
			AWSCloudMap: configoptional.Some(AWSCloudMapResolver{
				NamespaceName: "cloudmap",
				ServiceName:   "",
			}),
		},
	}

	// test
	p, err := newLoadBalancer(ts.Logger, cfg, nil, tb)

	// verify
	assert.Nil(t, p)
	assert.True(t, clientcmd.IsConfigurationInvalid(err) || errors.Is(err, errNoServiceName))
}

func newNopMockExporter() *wrappedExporter {
	return newWrappedExporter(mockComponent{}, "mock")
}

func enableEndpointHealth(cfg *Config) {
	cfg.EndpointHealth.Enabled = true
	cfg.EndpointHealth.QuarantineDuration = time.Minute
	cfg.EndpointHealth.RerouteOnFailure = true
	cfg.EndpointHealth.MaxRerouteAttempts = 1
}

func enableBackendSubset(cfg *Config, maxEndpoints int) {
	enableEndpointHealth(cfg)
	cfg.LogRouting.IgnoreTraceID = true
	cfg.BackendSubset = BackendSubsetConfig{
		Enabled:      true,
		MaxEndpoints: maxEndpoints,
	}
}

func newBackendSubsetTestLoadBalancer(t *testing.T, maxEndpoints int) (*loadBalancer, *atomic.Int64, *sync.Map) {
	t.Helper()

	ts, telemetry := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, maxEndpoints)
	seed := "gateway-1"
	cfg.BackendSubset.Seed = &seed

	creates := &atomic.Int64{}
	shutdowns := &sync.Map{}
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		creates.Add(1)
		return &countingComponent{endpoint: endpoint, shutdowns: shutdowns}, nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, telemetry)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, p.Shutdown(context.WithoutCancel(t.Context())))
	})
	return p, creates, shutdowns
}

func newBackendSubsetActiveProbeTestLoadBalancer(t *testing.T) (*loadBalancer, *atomic.Int64, <-chan string) {
	t.Helper()

	ts, telemetry := getTelemetryAssets(t)
	cfg := simpleConfig()
	enableBackendSubset(cfg, 2)
	seed := "gateway-1"
	cfg.BackendSubset.Seed = &seed
	cfg.EndpointHealth.ActiveProbe = EndpointHealthActiveProbeConfig{
		Enabled:        true,
		Type:           EndpointHealthActiveProbeTypeTCPConnect,
		Interval:       time.Second,
		Timeout:        100 * time.Millisecond,
		Jitter:         "0%",
		MaxConcurrency: 4,
		Fall:           1,
		Rise:           1,
	}

	creates := &atomic.Int64{}
	shutdowns := &sync.Map{}
	shutdownEvents := make(chan string, 32)
	componentFactory := func(_ context.Context, endpoint string) (component.Component, error) {
		creates.Add(1)
		return &countingComponent{
			endpoint:       endpoint,
			shutdowns:      shutdowns,
			shutdownEvents: shutdownEvents,
		}, nil
	}
	p, err := newLoadBalancer(ts.Logger, cfg, componentFactory, telemetry)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, p.Shutdown(context.WithoutCancel(t.Context())))
	})
	return p, creates, shutdownEvents
}

func countComponentEvents(events *sync.Map) int64 {
	var total int64
	events.Range(func(_, value any) bool {
		total += value.(*atomic.Int64).Load()
		return true
	})
	return total
}

func requireShutdownEvent(t *testing.T, events <-chan string, expected string) {
	t.Helper()
	select {
	case actual := <-events:
		require.Equal(t, expected, actual)
	case <-time.After(time.Second):
		t.Fatalf("expected shutdown event for %s", expected)
	}
}

func listenTCPForProbe(t *testing.T, address string) net.Listener {
	t.Helper()

	listener, err := net.Listen("tcp", address)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = listener.Close()
	})
	return listener
}

func reserveTCPAddr(t *testing.T) string {
	t.Helper()

	listener := listenTCPForProbe(t, "127.0.0.1:0")
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

func requireProbeStarts(t *testing.T, started <-chan struct{}, count int) {
	t.Helper()

	for range count {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatalf("expected %d active probes to start", count)
		}
	}
}

type countingComponent struct {
	endpoint       string
	starts         *sync.Map
	shutdowns      *sync.Map
	shutdownEvents chan<- string
	onStart        func(string)
}

func (c *countingComponent) Start(context.Context, component.Host) error {
	if c.starts != nil {
		count, _ := c.starts.LoadOrStore(c.endpoint, &atomic.Int64{})
		count.(*atomic.Int64).Add(1)
	}
	if c.onStart != nil {
		c.onStart(c.endpoint)
	}
	return nil
}

func (c *countingComponent) Shutdown(context.Context) error {
	count, _ := c.shutdowns.LoadOrStore(c.endpoint, &atomic.Int64{})
	count.(*atomic.Int64).Add(1)
	if c.shutdownEvents != nil {
		c.shutdownEvents <- c.endpoint
	}
	return nil
}

type startFailureComponent struct {
	startErr       error
	startFailures  *atomic.Int64
	shutdowns      *atomic.Int64
	shutdownEvents chan<- struct{}
}

func (c *startFailureComponent) Start(context.Context, component.Host) error {
	c.startFailures.Add(1)
	return c.startErr
}

func (c *startFailureComponent) Shutdown(context.Context) error {
	c.shutdowns.Add(1)
	c.shutdownEvents <- struct{}{}
	return nil
}

type blockingShutdownComponent struct {
	started     chan struct{}
	release     chan struct{}
	startedOnce sync.Once
}

func (*blockingShutdownComponent) Start(context.Context, component.Host) error {
	return nil
}

func (c *blockingShutdownComponent) Shutdown(ctx context.Context) error {
	c.startedOnce.Do(func() { close(c.started) })
	select {
	case <-c.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// The log and metric exporters skip their shutdown when they never started, so
// a failed start must release the endpoint health callbacks itself.
func TestStartFailureUnregistersEndpointHealthCallbacks(t *testing.T) {
	ts, tb, telemetry := getTelemetryAssetsWithReader(t)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	lb, err := newLoadBalancer(ts.Logger, cfg, nil, tb)
	require.NoError(t, err)
	startErr := errors.New("no cluster")
	lb.res = &mockResolver{onStart: func(context.Context) error { return startErr }}

	require.ErrorIs(t, lb.Start(t.Context(), componenttest.NewNopHost()), startErr)

	_, err = telemetry.GetMetric("otelcol_loadbalancer_backends")
	require.Error(t, err, "a failed start must not keep reporting backends")
}

func TestPartialCallbackRegistrationFailureUnregistersCallbacks(t *testing.T) {
	ts, _, telemetry := getTelemetryAssetsWithReader(t)
	registerErr := errors.New("no more callbacks")
	ts.MeterProvider = &limitedCallbackMeterProvider{MeterProvider: ts.MeterProvider, allowed: 1, err: registerErr}
	tb, err := metadata.NewTelemetryBuilder(ts.TelemetrySettings)
	require.NoError(t, err)
	cfg := simpleConfig()
	enableEndpointHealth(cfg)
	lb, err := newLoadBalancer(ts.Logger, cfg, nil, tb)
	require.NoError(t, err)
	lb.endpointHealth.reconcile([]string{"endpoint-1:4317"})

	require.ErrorIs(t, lb.Start(t.Context(), componenttest.NewNopHost()), registerErr)

	_, err = telemetry.GetMetric("otelcol_loadbalancer_backend_state")
	require.Error(t, err, "a failed start must not keep reporting backend state")
}

// limitedCallbackMeterProvider fails callback registrations after the allowed count.
type limitedCallbackMeterProvider struct {
	metric.MeterProvider
	allowed int
	err     error
}

func (p *limitedCallbackMeterProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return &limitedCallbackMeter{Meter: p.MeterProvider.Meter(name, opts...), provider: p}
}

type limitedCallbackMeter struct {
	metric.Meter
	provider *limitedCallbackMeterProvider
}

func (m *limitedCallbackMeter) RegisterCallback(f metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	if m.provider.allowed == 0 {
		return nil, m.provider.err
	}
	m.provider.allowed--
	return m.Meter.RegisterCallback(f, instruments...)
}
