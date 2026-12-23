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

package ratelimits

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNewBucket(t *testing.T) {
	assert.Nil(t, newBucket(0))
	assert.Nil(t, newBucket(-1))
	assert.EqualValues(t, 4096, newBucket(4096).Capacity())
}

func TestLimiter_ZeroValue(t *testing.T) {
	var l Limiter
	assert.EqualValues(t, 0, l.limit.Load())
	assert.Nil(t, l.bucket.Load())
	// Without a limit, waiting for any amount returns at once.
	start := time.Now()
	l.Wait(1 << 40)
	assert.Less(t, time.Since(start), 50*time.Millisecond)
	// A negative limit on a zero value still means no limit.
	assert.EqualValues(t, 0, l.Set(-1))
	assert.Nil(t, l.bucket.Load())
}

func TestLimiter_Set(t *testing.T) {
	var l Limiter

	// No limit until one is set.
	assert.EqualValues(t, 0, l.Set(-1))
	assert.Nil(t, l.bucket.Load())

	// A positive limit installs a bucket of that rate.
	assert.EqualValues(t, 1024, l.Set(1024))
	assert.EqualValues(t, 1024, l.limit.Load())
	bucket := l.bucket.Load()
	assert.NotNil(t, bucket)
	assert.EqualValues(t, 1024, bucket.Capacity())

	// Any negative value, and the same value again, keep the current limit and bucket.
	for _, keep := range []int64{-1, -7, 1024} {
		assert.EqualValues(t, 1024, l.Set(keep))
		assert.Same(t, bucket, l.bucket.Load())
	}

	// A changed limit gets a fresh bucket.
	assert.EqualValues(t, 2048, l.Set(2048))
	assert.NotSame(t, bucket, l.bucket.Load())
	assert.EqualValues(t, 2048, l.bucket.Load().Capacity())

	// Zero removes the limit.
	assert.EqualValues(t, 0, l.Set(0))
	assert.Nil(t, l.bucket.Load())
	assert.EqualValues(t, 0, l.Set(-1))
}

func TestLimiter_Wait(t *testing.T) {
	var l Limiter
	l.Set(20000)
	// A new bucket starts full, so its capacity is granted at once and the next
	// request waits for the refill: 5000 bytes at 20000 bytes/s is 250ms.
	start := time.Now()
	l.Wait(20000)
	assert.Less(t, time.Since(start), 50*time.Millisecond)
	start = time.Now()
	l.Wait(5000)
	elapsed := time.Since(start)
	assert.Greater(t, elapsed, 200*time.Millisecond)
	assert.Less(t, elapsed, 300*time.Millisecond)
}

// Run with -race: the data path reads the bucket while limits change. Set
// calls come from multiple goroutines, serialized by a mutex as the contract
// requires.
func TestLimiter_ConcurrentSetAndWait(t *testing.T) {
	var l Limiter
	l.Set(1 << 40)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				l.Wait(1)
			}
		}()
	}
	var mu sync.Mutex
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Each sequence ends with 1<<40, so that is the final limit
			// whichever goroutine sets last.
			for _, limit := range []int64{1 << 40, 0, 1 << 30, -1, 1 << 40} {
				mu.Lock()
				l.Set(limit)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	assert.EqualValues(t, 1<<40, l.limit.Load())
	assert.EqualValues(t, 1<<40, l.bucket.Load().Capacity())
}
