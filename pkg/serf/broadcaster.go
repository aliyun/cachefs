/*
 * Copyright 2026 Alibaba Cloud, Inc. or its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package serf

import (
	"errors"
	"fmt"
	"sync/atomic"
)

const (
	// UserEventSizeLimit fits an estimated encoded Serf event into memberlist's
	// default 1400-byte UDP packet, which stays below a typical 1500-byte MTU after
	// IP/UDP headers. It reserves 5 bytes for compound/user-message framing, up to
	// 45 bytes for encryption, and 20 bytes of slack; UserEventSize separately
	// accounts for Serf's encoding overhead.
	UserEventSizeLimit        = 1330
	userEventEncodingOverhead = 64
)

var (
	ErrBroadcastFailed  = errors.New("serf: broadcast failed")
	ErrBroadcastPartial = errors.New("serf: broadcast partially failed")
)

// UserEventSize returns an estimated upper bound on the encoded event size,
// including the event name and an allowance for Serf encoding overhead.
func UserEventSize(eventName string, payload []byte) int {
	return len(eventName) + len(payload) + userEventEncodingOverhead
}

// UserEventBudget returns the maximum application payload size that fits within
// UserEventSizeLimit after accounting for the event name and encoding overhead.
func UserEventBudget(eventName string) int {
	return UserEventSizeLimit - UserEventSize(eventName, nil)
}

// packFirstBatch greedily packs sizes into the first batch that fits within
// budget on top of baseSize, reserving one separator byte between entries.
// sizes must be non-empty. An entry that does not fit even alone forms a batch
// of its own. It returns the number of entries in the batch.
func packFirstBatch(baseSize, budget int, sizes []int) int {
	end := 1
	size := baseSize + sizes[0]
	for end < len(sizes) && size+1+sizes[end] <= budget {
		size += 1 + sizes[end]
		end++
	}
	return end
}

// PackSizes partitions sizes into consecutive size-limited batches and returns
// the exclusive end index of each batch.
func PackSizes(baseSize, budget int, sizes []int) []int {
	var ends []int
	for first := 0; first < len(sizes); {
		end := first + packFirstBatch(baseSize, budget, sizes[first:])
		ends = append(ends, end)
		first = end
	}
	return ends
}

type BroadcastOptions[T, E any] struct {
	// Build encodes the template and one batch of entries into an event payload.
	// It must not mutate its inputs; the same entries may be encoded more than once.
	Build func(template T, entries []E) ([]byte, error)

	// EntrySize estimates one entry's encoded size. Broadcast uses the estimates
	// to pack entries into batches within UserEventSizeLimit when the complete
	// event is too large. The estimate excludes the shared template and separators.
	// It is optional; if nil, Broadcast measures each entry with Build.
	EntrySize func(entry E) int
}

// Broadcaster sends list-based Serf events. Each Broadcast call provides a
// template containing metadata and a list of entries. It splits an oversized
// list into multiple events within UserEventSizeLimit, with every event containing
// the same template metadata and a subset of the entries. This centralizes
// packet-size checks and splitting for events.
// Broadcast is synchronous and does not aggregate separate calls.
type Broadcaster[T, E any] struct {
	service SerfService
	svc     *serfService // for metrics recording, nil for other implementations
	name    string
	opts    BroadcastOptions[T, E]
	closed  atomic.Bool
}

func NewBroadcaster[T, E any](s SerfService, name string, opts BroadcastOptions[T, E]) *Broadcaster[T, E] {
	// A failed assertion is fine: other implementations (e.g. test mocks) run without metrics.
	svc, _ := s.(*serfService)
	return &Broadcaster[T, E]{service: s, svc: svc, name: name, opts: opts}
}

func (b *Broadcaster[T, E]) Broadcast(template T, entries ...E) error {
	if b.closed.Load() {
		return closedBroadcastError()
	}
	budget := UserEventBudget(b.name)

	// Close may run during a multi-batch broadcast, so check it before every send.
	send := func(payload []byte) error {
		if b.closed.Load() {
			return closedBroadcastError()
		}
		return b.service.BroadCast(b.name, payload)
	}

	// A failure is partial once at least one batch has been sent.
	result := func(sent bool, cause error) error {
		if cause == nil {
			return nil
		}
		outcome := ErrBroadcastFailed
		if sent {
			outcome = ErrBroadcastPartial
		}
		return fmt.Errorf("%w: %s: %v", outcome, b.name, cause)
	}

	buildWithinBudget := func(entries []E) ([]byte, error) {
		payload, err := b.opts.Build(template, entries)
		if err == nil && len(payload) > budget {
			err = fmt.Errorf("payload size %d exceeds budget %d", len(payload), budget)
		}
		return payload, err
	}

	// Try the complete event first so the common case needs only one build and send.
	payload, err := b.opts.Build(template, entries)
	if err == nil && len(payload) <= budget {
		return result(false, send(payload))
	}
	if err == nil {
		// Count only an actual size split: a Build failure is not a split, and a
		// single oversized entry is dropped below rather than split.
		if len(entries) > 1 {
			if b.svc != nil {
				b.svc.recordSplit(b.name)
			}
		}
		err = fmt.Errorf("payload size %d exceeds budget %d", len(payload), budget)
	}
	if len(entries) == 0 {
		// The empty event failed to build or fit, and there are no entries to split.
		return result(false, err)
	}

	// The complete event was too large or failed to build, so try smaller batches.
	// Measure the empty event and each entry to estimate batch sizes. Without
	// EntrySize, building one entry and subtracting the empty event provides the estimate.
	base, err := b.opts.Build(template, nil)
	if err != nil {
		return result(false, err)
	}
	sizes := make([]int, len(entries))
	for i, entry := range entries {
		if b.opts.EntrySize != nil {
			sizes[i] = max(0, b.opts.EntrySize(entry))
		} else {
			payload, err := b.opts.Build(template, entries[i:i+1])
			if err != nil {
				sizes[i] = UserEventSizeLimit
			} else {
				sizes[i] = max(0, len(payload)-len(base))
			}
		}
	}

	var dropped error
	sentAny := false
	for first := 0; first < len(entries); {
		end := first + packFirstBatch(len(base), budget, sizes[first:])

		// Estimates can be inaccurate. Build the actual payload and shrink the batch
		// until it fits; an individually invalid or oversized entry is dropped below.
		for {
			payload, err = buildWithinBudget(entries[first:end])
			if err == nil || end == first+1 {
				break
			}
			end--
		}
		if err != nil {
			logger.Warnf("serf: drop entry %d from %s: %s", first, b.name, err)
			if b.svc != nil {
				b.svc.recordDrop()
			}
			dropped = err
		} else {
			// Stop at the first send failure; result reports whether earlier batches
			// were sent.
			if err := send(payload); err != nil {
				return result(sentAny, err)
			}
			sentAny = true
		}
		first = end
	}
	return result(sentAny, dropped)
}

func (b *Broadcaster[T, E]) Close() {
	b.closed.Store(true)
}

func closedBroadcastError() error {
	return fmt.Errorf("%w: broadcaster is closed", ErrBroadcastFailed)
}
