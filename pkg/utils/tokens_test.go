/*
 * Copyright 2024 Alibaba Cloud, Inc. or its affiliates.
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

package utils

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestToken(t *testing.T) {
	ch := make(chan struct{})
	token := NewToken(4)
	worker := func(ch chan struct{}) {
		token.Get()
		ch <- struct{}{}
		token.Put()
	}

	// Has available token
	timer := time.NewTimer(time.Millisecond * 100)
	go worker(ch)
	select {
	case <-timer.C:
		t.Error("Should have available token, but timed out")
	case <-ch:
		t.Log("Got token")
	}
	time.Sleep(time.Second)

	// Has 1 available token
	for i := 0; i < 3; i++ {
		token.Get()
	}
	timer = time.NewTimer(time.Millisecond * 100)
	go worker(ch)
	select {
	case <-timer.C:
		t.Error("Should have 1 available token, but timed out")
	case <-ch:
		t.Log("Got token")
	}
	for i := 0; i < 3; i++ {
		token.Put()
	}
	time.Sleep(time.Second)

	// Take all tokens
	for i := 0; i < 4; i++ {
		token.Get()
	}
	timer = time.NewTimer(time.Millisecond * 100)
	go worker(ch)
	select {
	case <-timer.C:
		t.Log("No token, timed out")
	case <-ch:
		t.Error("Should have no available token, but got token")
	}
	for i := 0; i < 4; i++ {
		token.Put()
	}
}

func TestTokenGetWithContext(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{"available", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), time.Second)
		}, nil},
		{"already canceled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}, context.Canceled},
		{"already expired", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := tc.ctx()
			defer cancel()
			token := NewToken(1)
			err := token.GetWithContext(ctx)
			if !errors.Is(err, tc.want) {
				t.Errorf("GetWithContext = %v, want %v", err, tc.want)
			}
			want := 0
			if tc.want == nil {
				want = 1
			}
			if got := len(token.tokens); got != want {
				t.Errorf("held tokens = %d, want %d", got, want)
				return
			}
			if want == 1 {
				token.Put()
			}
		})
	}

	for _, tc := range []struct {
		name string
		want error
	}{
		{"release", nil},
		{"cancel", context.Canceled},
		{"deadline", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			timeout := time.Second
			if tc.name == "deadline" {
				timeout = 20 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			token := NewToken(1)
			token.Get()
			started := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				close(started)
				done <- token.GetWithContext(ctx)
			}()
			<-started
			if tc.name != "deadline" {
				select {
				case err := <-done:
					t.Errorf("GetWithContext returned %v before quota was released or context canceled", err)
					return
				default:
				}
			}
			switch tc.name {
			case "release":
				token.Put()
			case "cancel":
				cancel()
			}
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) {
					t.Errorf("GetWithContext = %v, want %v", err, tc.want)
				}
			case <-time.After(2 * time.Second):
				t.Error("GetWithContext did not return")
				return
			}
			if got := len(token.tokens); got != 1 {
				t.Errorf("held tokens = %d, want 1", got)
				return
			}
			token.Put()
			reuseCtx, reuseCancel := context.WithTimeout(context.Background(), time.Second)
			defer reuseCancel()
			if err := token.GetWithContext(reuseCtx); err != nil {
				t.Errorf("reuse after %s: %v", tc.name, err)
				return
			}
			token.Put()
		})
	}
}
