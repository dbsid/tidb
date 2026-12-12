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
					p.Abandon(tok)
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
