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

// Package ratelimits provides token-bucket bandwidth limiters whose limits can
// change at runtime. Limits are in bytes per second, and zero means no limit.
package ratelimits

import (
	"sync/atomic"

	"github.com/juju/ratelimit"
)

// Limits are bandwidth limits, in bytes per second.
//
// As the state of a service, or the result of an update, zero means no limit.
//
// As a request to update limits, each field is read on its own: a negative
// value (any negative value) keeps the current limit, zero removes the limit,
// and a positive value sets it. The zero value of Limits is therefore a
// request to remove every limit, and a request with all fields negative only
// queries the current limits.
type Limits struct {
	UploadLimit   int64 `json:"upload_limit"`
	DownloadLimit int64 `json:"download_limit"`
	TotalLimit    int64 `json:"total_limit"`
}

// Limiter enforces one bandwidth limit. The zero value has no limit. Wait
// takes no lock and can run while Set changes the limit, but concurrent Set
// calls must be serialized by the caller. A Limiter must not be copied after
// first use.
type Limiter struct {
	limit  atomic.Int64
	bucket atomic.Pointer[ratelimit.Bucket]
}

// Wait blocks until the limiter grants want bytes.
func (l *Limiter) Wait(want int64) {
	if b := l.bucket.Load(); b != nil {
		b.Wait(want)
	}
}

// Set applies want, which is negative to keep the current limit, and returns
// the limit in effect afterwards.
//
// A changed limit gets a fresh bucket rather than an edited one: the Bucket
// rate is fixed at creation, and a reused bucket could still hold up to a
// second of credit at the old rate.
func (l *Limiter) Set(want int64) int64 {
	if cur := l.limit.Load(); want < 0 || want == cur {
		return cur
	}
	l.bucket.Store(newBucket(want))
	l.limit.Store(want)
	return want
}

// newBucket returns a full bucket of the given rate, or nil for no limit.
func newBucket(limit int64) *ratelimit.Bucket {
	if limit <= 0 {
		return nil
	}
	return ratelimit.NewBucketWithRate(float64(limit), limit)
}
