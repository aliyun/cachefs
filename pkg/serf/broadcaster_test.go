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
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type broadcastStub struct {
	SerfService
	send func(name string, payload []byte) error
}

func (s broadcastStub) BroadCast(name string, payload []byte) error {
	return s.send(name, payload)
}

type testEvent struct {
	Template string
	Entries  []string
}

func buildTestEvent(template string, entries []string) ([]byte, error) {
	return json.Marshal(testEvent{template, entries})
}

func TestUserEventSize(t *testing.T) {
	tests := []struct {
		name      string
		eventName string
		payload   []byte
		want      int
	}{
		{"empty", "", nil, 64},
		{"name only", "event", nil, 69},
		{"name and payload", "event", []byte("payload"), 76},
		{"UTF-8", "事件", []byte("数据"), 76},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, UserEventSize(tt.eventName, tt.payload))
		})
	}
}

func TestUserEventBudget(t *testing.T) {
	tests := []struct {
		name      string
		eventName string
	}{
		{"empty", ""},
		{"ASCII", "event"},
		{"UTF-8", "事件"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			budget := UserEventBudget(tt.eventName)
			require.Equal(t, UserEventSizeLimit, UserEventSize(tt.eventName, make([]byte, budget)))
			require.Equal(t, UserEventSizeLimit+1, UserEventSize(tt.eventName, make([]byte, budget+1)))
		})
	}
}

func TestPackFirstBatch(t *testing.T) {
	tests := []struct {
		name     string
		baseSize int
		budget   int
		sizes    []int
		want     int
	}{
		{"single fit", 10, 20, []int{5}, 1},
		{"single oversized", 10, 20, []int{100}, 1},
		{"exact fit with separator", 10, 20, []int{4, 5}, 2},
		{"separator overflow", 10, 20, []int{4, 6}, 1},
		{"stops at oversized entry", 10, 20, []int{4, 100, 5}, 1},
		{"packs until full", 0, 10, []int{3, 3, 3, 3}, 2},
		{"all fit", 0, 100, []int{1, 2, 3}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, packFirstBatch(tt.baseSize, tt.budget, tt.sizes))
		})
	}
}

func TestPackSizes(t *testing.T) {
	tests := []struct {
		name     string
		baseSize int
		budget   int
		sizes    []int
		want     []int
	}{
		{"empty", 10, 20, nil, nil},
		{"single fit", 10, 20, []int{5}, []int{1}},
		{"single oversized", 10, 20, []int{100}, []int{1}},
		{"exact fit with separator", 10, 20, []int{4, 5}, []int{2}},
		{"separator overflow", 10, 20, []int{4, 6}, []int{1, 2}},
		{"oversized in middle", 10, 20, []int{4, 100, 5}, []int{1, 2, 3}},
		{"multiple batches", 0, 10, []int{3, 3, 3, 3}, []int{2, 4}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, PackSizes(tt.baseSize, tt.budget, tt.sizes))
		})
	}
}

func TestBroadcaster(t *testing.T) {
	const name = "event"
	var payloads [][]byte
	service := broadcastStub{send: func(name string, payload []byte) error {
		require.LessOrEqual(t, UserEventSize(name, payload), UserEventSizeLimit)
		payloads = append(payloads, payload)
		return nil
	}}
	bc := NewBroadcaster(service, name, BroadcastOptions[string, string]{
		Build: buildTestEvent,
	})
	defer bc.Close()

	require.NoError(t, bc.Broadcast("empty"))
	require.NoError(t, bc.Broadcast("small", "a", "b"))
	x, y, z := strings.Repeat("a", 600), strings.Repeat("b", 600), strings.Repeat("c", 600)
	require.NoError(t, bc.Broadcast("split", x, y, z))
	require.ErrorIs(t, bc.Broadcast("partial", "valid", strings.Repeat("x", UserEventSizeLimit)), ErrBroadcastPartial)
	require.ErrorIs(t, bc.Broadcast("failed", strings.Repeat("x", UserEventSizeLimit)), ErrBroadcastFailed)
	require.Len(t, payloads, 5)
	var events []testEvent
	for _, payload := range payloads {
		var event testEvent
		require.NoError(t, json.Unmarshal(payload, &event))
		events = append(events, event)
	}
	require.Equal(t, []testEvent{
		{"empty", nil}, {"small", []string{"a", "b"}}, {"split", []string{x, y}}, {"split", []string{z}}, {"partial", []string{"valid"}},
	}, events)
	bc.Close()
	require.ErrorIs(t, bc.Broadcast("closed", "x"), ErrBroadcastFailed)

	t.Run("concurrent close", func(t *testing.T) {
		bc := NewBroadcaster(broadcastStub{send: func(_ string, _ []byte) error {
			return nil
		}}, "event", BroadcastOptions[string, string]{Build: buildTestEvent})
		var wg sync.WaitGroup
		for range 32 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = bc.Broadcast("template", "entry")
			}()
		}
		bc.Close()
		wg.Wait()
		bc.Close()
		require.ErrorIs(t, bc.Broadcast("template", "entry"), ErrBroadcastFailed)
	})
}

func TestBroadcasterFailure(t *testing.T) {
	// Stop submitting later batches after a Serf send failure.
	t.Run("send failure", func(t *testing.T) {
		calls := 0
		service := broadcastStub{send: func(name string, payload []byte) error {
			require.LessOrEqual(t, UserEventSize(name, payload), UserEventSizeLimit)
			calls++
			if calls == 2 {
				return ErrBroadcastFailed
			}
			return nil
		}}
		bc := NewBroadcaster(service, "event", BroadcastOptions[string, string]{
			Build:     buildTestEvent,
			EntrySize: func(string) int { return 1 }, // Force the final build check to shrink the batches.
		})
		defer bc.Close()
		x := strings.Repeat("x", 700)
		err := bc.Broadcast("split", x, x, x)
		require.ErrorIs(t, err, ErrBroadcastPartial)
		require.NotErrorIs(t, err, ErrBroadcastFailed)
		require.Equal(t, 2, calls)
	})

	// An invalid entry is dropped without blocking valid entries in the same request.
	t.Run("invalid entry", func(t *testing.T) {
		var payloads [][]byte
		bc := NewBroadcaster(broadcastStub{send: func(_ string, payload []byte) error {
			payloads = append(payloads, payload)
			return nil
		}}, "event", BroadcastOptions[string, string]{
			Build: func(template string, entries []string) ([]byte, error) {
				if slices.Contains(entries, "invalid") {
					return nil, errors.New("invalid entry")
				}
				return buildTestEvent(template, entries)
			},
		})
		defer bc.Close()
		err := bc.Broadcast("template", "valid", "invalid")
		require.ErrorIs(t, err, ErrBroadcastPartial)
		require.Len(t, payloads, 1)
		require.JSONEq(t, `{"Template":"template","Entries":["valid"]}`, string(payloads[0]))
	})
}
