// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package calls

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPending(t *testing.T) {
	var p Pending

	// Answered call.
	tok, ch := p.Add()
	require.EqualValues(t, 1, p.InFlight())
	w := p.Take(tok)
	require.NotNil(t, w)
	w <- Result{Code: 0, Data: []byte("x")}
	require.Equal(t, []byte("x"), (<-ch).Data)
	require.EqualValues(t, 0, p.InFlight())

	// Not accepted by TiKV: no callback follows.
	tok, _ = p.Add()
	p.NoCallback(tok)
	require.EqualValues(t, 0, p.InFlight())

	// Abandoned (cancelled, timed out): in flight until the callback.
	tok, _ = p.Add()
	p.Abandon(tok)
	require.EqualValues(t, 1, p.InFlight())
	require.Nil(t, p.Take(tok))
	require.EqualValues(t, 0, p.InFlight())
}

func TestReleaseValidationAndReuse(t *testing.T) {
	// Invalid channels must be silently ignored and never poison the pool.
	Release(nil)
	Release(make(chan Result))
	Release(make(chan Result, 2))
	nonEmpty := make(chan Result, 1)
	nonEmpty <- Result{Code: 99}
	Release(nonEmpty)

	var p Pending
	for range 128 {
		tok, ch := p.Add()
		require.Equal(t, 1, cap(ch))
		require.Equal(t, 0, len(ch))
		w := p.Take(tok)
		w <- Result{Code: 0, Data: []byte("ok")}
		res := <-ch
		require.Equal(t, int32(0), res.Code)
		Release(ch)
	}
	require.EqualValues(t, 0, p.InFlight())
}

func TestPendingConcurrent(t *testing.T) {
	var p Pending
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 1000 {
				tok, ch := p.Add()
				if i%4 == 0 {
					p.NoCallback(tok)
					continue
				}
				if i%4 == 1 {
					wg.Add(1)
					go func(tok uint64) {
						defer wg.Done()
						if w := p.Take(tok); w != nil {
							w <- Result{}
						}
					}(tok)
					if !p.Abandon(tok) {
						<-ch
						Release(ch)
					}
					continue
				}
				go func() {
					if w := p.Take(tok); w != nil {
						w <- Result{}
					}
				}()
				<-ch
				Release(ch)
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 0, p.InFlight())
}

func TestPendingAddIfBelowAndUnderflowGuard(t *testing.T) {
	var p Pending
	t1, _, ok := p.AddIfBelow(2)
	require.True(t, ok)
	t2, _, ok := p.AddIfBelow(2)
	require.True(t, ok)
	_, _, ok = p.AddIfBelow(2)
	require.False(t, ok)
	require.EqualValues(t, 2, p.InFlight())

	require.NotNil(t, p.Take(t1))
	require.NotNil(t, p.Take(t2))
	require.EqualValues(t, 0, p.InFlight())
	// Duplicate/unknown Take must not make InFlight negative or corrupt active calls.
	require.Nil(t, p.Take(999999))
	require.EqualValues(t, 0, p.InFlight())

	t3, _, ok := p.AddIfBelow(2)
	require.True(t, ok)
	require.EqualValues(t, 1, p.InFlight())
	// Unknown token must not decrement InFlight while t3 is active.
	require.Nil(t, p.Take(999999))
	require.EqualValues(t, 1, p.InFlight())
	// Duplicate Take on an abandoned token must decrement only once.
	t4, _, ok := p.AddIfBelow(2)
	require.True(t, ok)
	require.EqualValues(t, 2, p.InFlight())
	p.Abandon(t4)
	require.EqualValues(t, 2, p.InFlight())
	require.Nil(t, p.Take(t4))
	require.EqualValues(t, 1, p.InFlight())
	require.Nil(t, p.Take(t4))
	require.EqualValues(t, 1, p.InFlight())
	require.NotNil(t, p.Take(t3))
	require.EqualValues(t, 0, p.InFlight())
}

func TestPendingSeparateCountersAndDrainAfterFence(t *testing.T) {
	var p Pending

	// 1. Separate Waiters vs AbandonedCount vs AsyncInFlight accounting.
	t1, ch1 := p.Add()
	t2, _ := p.Add()
	t3, _ := p.Add()
	require.EqualValues(t, 3, p.Waiters())
	require.EqualValues(t, 0, p.AbandonedCount())
	require.EqualValues(t, 3, p.AsyncInFlight())

	// Normal callback before wait / during wait.
	w1 := p.Take(t1)
	require.NotNil(t, w1)
	w1 <- Result{Code: 0}
	<-ch1
	Release(ch1)
	require.EqualValues(t, 2, p.Waiters())
	require.EqualValues(t, 0, p.AbandonedCount())
	require.EqualValues(t, 2, p.AsyncInFlight())

	// Caller times out / cancels -> Abandon; late callback arrives later -> Take.
	p.Abandon(t2)
	require.EqualValues(t, 1, p.Waiters())
	require.EqualValues(t, 1, p.AbandonedCount())
	require.EqualValues(t, 2, p.AsyncInFlight())
	require.Nil(t, p.Take(t2))
	require.EqualValues(t, 1, p.Waiters())
	require.EqualValues(t, 0, p.AbandonedCount())
	require.EqualValues(t, 1, p.AsyncInFlight())

	// Lost callback: t3 is abandoned and MUST stay accounted while Rust is running
	// (never reclaimed merely on a timer!).
	p.Abandon(t3)
	require.EqualValues(t, 0, p.Waiters())
	require.EqualValues(t, 1, p.AbandonedCount())
	require.EqualValues(t, 1, p.AsyncInFlight())

	// Also add t4 still in waiters when DrainAfterFence runs, then abandoned right after
	// (simulating a waiter goroutine waking from stopCh after the shutdown fence).
	t4, _ := p.Add()
	require.EqualValues(t, 1, p.Waiters())
	require.EqualValues(t, 1, p.AbandonedCount())
	require.EqualValues(t, 2, p.AsyncInFlight())

	// Shutdown fence completes -> DrainAfterFence reclaims t3 immediately.
	drained := p.DrainAfterFence()
	require.Equal(t, 1, drained)
	require.EqualValues(t, 0, p.AbandonedCount())
	require.EqualValues(t, 1, p.AsyncInFlight())

	// Late waiter wakeup calling Abandon(t4) after fence immediately reclaims t4 too!
	p.Abandon(t4)
	require.Zero(t, p.Waiters())
	require.Zero(t, p.AbandonedCount())
	require.Zero(t, p.AsyncInFlight())

	// Once fenced by DrainAfterFence, p remains permanently fenced while a fresh
	// Pending allocated for a restarted Store starts clean and isolated.
	_, _, ok := p.AddIfBelow(10)
	require.False(t, ok)
	var fresh Pending
	t5, _, ok := fresh.AddIfBelow(10)
	require.True(t, ok)
	fresh.NoCallback(t5)
	require.Zero(t, fresh.AsyncInFlight())
}

func TestPendingAbandonReturnsFalseWhenAlreadyTaken(t *testing.T) {
	var p Pending

	// Abandon wins before Take -> returns true, Take returns nil.
	t1, _ := p.Add()
	require.True(t, p.Abandon(t1))
	require.False(t, p.Abandon(t1))
	require.Nil(t, p.Take(t1))
	require.Zero(t, p.InFlight())

	// Take wins before Abandon -> Abandon returns false so caller drains & recycles ch.
	t2, ch2 := p.Add()
	w2 := p.Take(t2)
	require.NotNil(t, w2)
	require.False(t, p.Abandon(t2))
	w2 <- Result{Code: 0, Data: []byte("done")}
	res := <-ch2
	require.Equal(t, []byte("done"), res.Data)
	Release(ch2)
	require.Zero(t, p.InFlight())
	require.Zero(t, p.AbandonedCount())
}


func TestPendingGlobalMonotonicTokensAcrossInstances(t *testing.T) {
	var p1, p2 Pending
	t1, _ := p1.Add()
	require.True(t, p1.Abandon(t1))

	// A fresh Pending allocated for a subsequent Store must never reuse t1.
	t2, ch2 := p2.Add()
	require.Greater(t, t2, t1)

	// Late callback for Store 1's abandoned t1 routed to Store 2's Pending is a
	// clean no-op and never claims t2's waiter or decrements Store 2's InFlight.
	require.Nil(t, p2.Take(t1))
	require.EqualValues(t, 1, p2.Waiters())
	require.EqualValues(t, 1, p2.InFlight())

	w2 := p2.Take(t2)
	require.NotNil(t, w2)
	w2 <- Result{Code: 10, Meta: [8]uint64{888888}}
	res := <-ch2
	Release(ch2)
	require.EqualValues(t, 10, res.Code)
	require.EqualValues(t, 888888, res.Meta[0])
	require.Zero(t, p2.InFlight())

	// Concurrent allocation across 32 fresh Pending trackers produces strictly
	// unique tokens with zero collisions.
	const (
		instances = 32
		perInst   = 128
	)
	tokens := make([]uint64, instances*perInst)
	var wg sync.WaitGroup
	for i := range instances {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var inst Pending
			base := idx * perInst
			for j := range perInst {
				tok, _ := inst.Add()
				tokens[base+j] = tok
				inst.NoCallback(tok)
			}
		}(i)
	}
	wg.Wait()
	seen := make(map[uint64]struct{}, len(tokens))
	for _, tok := range tokens {
		require.NotZero(t, tok)
		_, dup := seen[tok]
		require.False(t, dup, "duplicate token %d across Pending instances", tok)
		seen[tok] = struct{}{}
	}
}
