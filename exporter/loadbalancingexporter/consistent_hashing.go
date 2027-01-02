// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package loadbalancingexporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter"

import (
	"encoding/binary"
	"hash/crc32"
	"sort"
	"sync"
)

const (
	maxPositions     uint32 = 131071 // the number of positions in the ring
	defaultWeight    int    = 200    // the number of points in the ring for each entry
	linearProbeLimit int    = 10     // The number of times to probe ahead in the hash ring if there is a collision while constructing the hash ring
)

// position represents a specific angle in the ring.
// Each entry in the ring is positioned at an angle in a hypothetical circle, meaning that it ranges from 0 to 360.
type position uint32

// ringItem connects a specific angle in the ring with a specific endpoint.
type ringItem struct {
	pos      position
	endpoint string
}

type ringCandidate struct {
	pos      position
	hash     uint32
	endpoint string
}

// hashRing is a consistent hash ring following Karger et al.
type hashRing struct {
	// ringItems holds all the positions, used for the lookup the position for the closest next ring item
	items []ringItem
	// endpoints holds the normalized unique endpoints represented by items.
	endpoints []string
	// configuredEndpoints holds the normalized input set, including an endpoint
	// that received no position because the finite ring was saturated.
	configuredEndpoints []string
	// balancedLaneRoutingKeys caches central queue routing keys for this immutable ring.
	balancedLaneRoutingKeys sync.Map
	// balancedLaneRoutingKeyFailures remembers bounded-search failures for this immutable ring.
	balancedLaneRoutingKeyFailures sync.Map
	centralQueueLogSnapshotOnce    sync.Once
	centralQueueLogSnapshot        *centralQueueLogRoutingSnapshot
	centralQueueLogSnapshotErr     error
}

// newHashRing builds a new immutable consistent hash ring based on the given endpoints.
func newHashRing(endpoints []string) *hashRing {
	items := positionsForEndpoints(endpoints, defaultWeight)
	return &hashRing{
		items:               items,
		endpoints:           hashRingEndpoints(items),
		configuredEndpoints: normalizeEndpoints(endpoints),
	}
}

// endpointFor calculates which backend is responsible for the given traceID
func (h *hashRing) endpointFor(identifier []byte) string {
	if h == nil {
		// perhaps the ring itself couldn't get initialized yet?
		return ""
	}
	hash := crc32.ChecksumIEEE(identifier)
	pos := hash % maxPositions

	return h.findEndpoint(position(pos))
}

// findEndpoint returns the "next" endpoint starting from the given position, or an empty string in case no endpoints are available
func (h *hashRing) findEndpoint(pos position) string {
	ringSize := len(h.items)
	if ringSize == 0 {
		return ""
	}
	left, right := h.items[:ringSize/2], h.items[ringSize/2:]
	found := bsearch(pos, left, right)
	return found.endpoint
}

// bsearch is a binary search-like algorithm, returning the closest "next" item instead of an exact match
func bsearch(pos position, left, right []ringItem) ringItem {
	// if it's the last item of the left side, return it
	if left[len(left)-1].pos == pos {
		return left[len(left)-1]
	}

	// if it's the first item of the right side, return it
	if right[0].pos == pos {
		return right[0]
	}

	// if we want a higher angle than the highest from the ring, the first angle is the right one
	if pos > right[len(right)-1].pos {
		return left[0]
	}

	// if the requested position is greater than the highest in the left, the item is in the right side
	if pos > left[len(left)-1].pos {
		size := len(right)
		if size == 1 {
			return right[0]
		}

		l, r := right[:size/2], right[size/2:]
		return bsearch(pos, l, r)
	}

	// not on the right side, has to be on the left side
	size := len(left)
	if size == 1 {
		return left[0]
	}
	l, r := left[:size/2], left[size/2:]
	return bsearch(pos, l, r)
}

// positionFor calculates all the positions in the ring based. The numPoints indicates how many positions to calculate.
// The slice length of the result matches the numPoints.
func positionsFor(endpoint string, numPoints int) []ringCandidate {
	return positionsForWithMaxPositions(endpoint, numPoints, maxPositions)
}

func positionsForWithMaxPositions(endpoint string, numPoints int, maxPositions uint32) []ringCandidate {
	res := make([]ringCandidate, 0, numPoints)
	var buf [4]byte
	// Hashing endpoint then the index incrementally equals hashing their concatenation.
	endpointHash := crc32.Update(0, crc32.IEEETable, []byte(endpoint))
	for i := range numPoints {
		binary.LittleEndian.PutUint32(buf[:], uint32(i))
		hash := crc32.Update(endpointHash, crc32.IEEETable, buf[:])
		res = append(res, ringCandidate{
			pos:      position(hash % maxPositions),
			hash:     hash,
			endpoint: endpoint,
		})
	}

	return res
}

// positionsForEndpoints calculates all the positions for all the given endpoints
func positionsForEndpoints(endpoints []string, weight int) []ringItem {
	return positionsForEndpointsWithOptions(endpoints, weight, maxPositions, linearProbeLimit)
}

func positionsForEndpointsWithOptions(endpoints []string, weight int, maxPositions uint32, probeLimit int) []ringItem {
	candidates := make([]ringCandidate, 0, len(endpoints)*weight)
	for _, endpoint := range endpoints {
		candidates = append(candidates, positionsForWithMaxPositions(endpoint, weight, maxPositions)...)
	}

	// Sorting before probing makes collision resolution independent of endpoint order.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].pos != candidates[j].pos {
			return candidates[i].pos < candidates[j].pos
		}
		if candidates[i].hash != candidates[j].hash {
			return candidates[i].hash < candidates[j].hash
		}
		return candidates[i].endpoint < candidates[j].endpoint
	})

	capacity := min(len(candidates), int(maxPositions))
	items := make([]ringItem, 0, capacity)
	positions := make(map[position]struct{}, capacity) // tracking the used positions
	for _, candidate := range candidates {
		// if this position is occupied already, look ahead in the array for a free position
		actualPos := candidate.pos
		positionsProbed := 0
		_, occupied := positions[actualPos]
		for occupied && positionsProbed < probeLimit {
			actualPos = (actualPos + 1) % position(maxPositions)
			positionsProbed++
			_, occupied = positions[actualPos]
		}
		if positionsProbed >= probeLimit {
			continue // Not able to find a free spot; skip this item
		}

		positions[actualPos] = struct{}{}

		items = append(items, ringItem{
			pos:      actualPos,
			endpoint: candidate.endpoint,
		})
	}

	sort.Slice(items, func(i, j int) bool {
		return items[i].pos < items[j].pos
	})

	return items
}

func (h *hashRing) hasNormalizedEndpoints(endpoints []string) bool {
	if h == nil {
		return false
	}

	// Keep the already-normalized common path allocation-free.
	if len(h.configuredEndpoints) == len(endpoints) {
		matches := true
		for i, endpoint := range endpoints {
			if h.configuredEndpoints[i] != endpointWithPort(endpoint) {
				matches = false
				break
			}
		}
		if matches {
			return true
		}
	}

	// Resolver inputs are normally normalized already, but canonicalize a
	// reordered or duplicate-equivalent candidate before rebuilding the ring.
	normalized := normalizeEndpoints(endpoints)
	if len(h.configuredEndpoints) != len(normalized) {
		return false
	}
	for i, endpoint := range normalized {
		if h.configuredEndpoints[i] != endpoint {
			return false
		}
	}
	return true
}

func hashRingEndpoints(items []ringItem) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	for _, item := range items {
		seen[endpointWithPort(item.endpoint)] = struct{}{}
	}
	endpoints := make([]string, 0, len(seen))
	for endpoint := range seen {
		endpoints = append(endpoints, endpoint)
	}
	sort.Strings(endpoints)
	return endpoints
}

func (h *hashRing) equal(candidate *hashRing) bool {
	if candidate == nil {
		return false
	}

	if len(h.items) != len(candidate.items) {
		return false
	}
	if len(h.endpoints) != len(candidate.endpoints) {
		return false
	}
	for i := range candidate.endpoints {
		if h.endpoints[i] != candidate.endpoints[i] {
			return false
		}
	}
	for i := range candidate.items {
		if h.items[i].endpoint != candidate.items[i].endpoint {
			return false
		}
		if h.items[i].pos != candidate.items[i].pos {
			return false
		}
	}
	return true
}
