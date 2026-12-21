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

// Package calls tracks the local calls submitted to the embedded TiKV until
// its completion callback answers them or the Rust shutdown callback fence
// confirms no further callbacks can fire.
package calls

import (
	"sync"
	"sync/atomic"
)

// Result is what the completion callback delivers for one call.
type Result struct {
	Code int32
	Data []byte
	Meta [8]uint64
}

const shards = 64

// globalNextToken assigns process-wide unique, monotonically increasing async
// call tokens across all Pending instances so a late C/Rust callback from an
// earlier uncleanly stopped Store can never collide with any token in a later
// Store's Pending table.
var globalNextToken atomic.Uint64

// Pending maps the token of every submitted call to the channel its caller
// waits on. The callback runs on TiKV threads, so lookups are sharded.
type Pending struct {
	inFlight       atomic.Int64
	waitersCount   atomic.Int64
	abandonedCount atomic.Int64
	shards         [shards]shard
}

type shard struct {
	mu        sync.Mutex
	fenced    bool
	waiters   map[uint64]chan Result
	abandoned map[uint64]struct{}
}

func (p *Pending) shard(token uint64) *shard { return &p.shards[token%shards] }

var chanPool = sync.Pool{
	New: func() any {
		return make(chan Result, 1)
	},
}

// Release returns an empty channel obtained from Add back to the pool after
// its single Result has been received. Never call Release on an abandoned
// channel whose callback may still send to it.
func Release(ch chan Result) {
	if ch == nil || cap(ch) != 1 || len(ch) != 0 {
		return
	}
	chanPool.Put(ch)
}

// Add registers a call before it is submitted and returns its token and the
// channel that receives its result.
func (p *Pending) Add() (uint64, chan Result) {
	token, ch, _ := p.AddIfBelow(0)
	return token, ch
}

// AddIfBelow atomically reserves an in-flight slot if maxInFlight <= 0 or
// InFlight() < maxInFlight. Returns (0, nil, false) when the cap is reached or
// when DrainAfterFence has fenced the tracker.
func (p *Pending) AddIfBelow(maxInFlight int64) (uint64, chan Result, bool) {
	if maxInFlight > 0 {
		for {
			cur := p.inFlight.Load()
			if cur >= maxInFlight {
				return 0, nil, false
			}
			if p.inFlight.CompareAndSwap(cur, cur+1) {
				break
			}
		}
	} else {
		p.inFlight.Add(1)
	}
	token := globalNextToken.Add(1)
	ch := chanPool.Get().(chan Result)
	s := p.shard(token)
	s.mu.Lock()
	if s.fenced {
		s.mu.Unlock()
		p.inFlight.Add(-1)
		Release(ch)
		return 0, nil, false
	}
	if s.waiters == nil {
		s.waiters = make(map[uint64]chan Result)
	}
	s.waiters[token] = ch
	p.waitersCount.Add(1)
	s.mu.Unlock()
	return token, ch, true
}

func (p *Pending) remove(token uint64) chan Result {
	s := p.shard(token)
	s.mu.Lock()
	ch, ok := s.waiters[token]
	if ok {
		delete(s.waiters, token)
		p.waitersCount.Add(-1)
	}
	s.mu.Unlock()
	return ch
}

// NoCallback removes a call for which no callback will come: TiKV did not
// accept it, or answered it synchronously.
func (p *Pending) NoCallback(token uint64) {
	if ch := p.remove(token); ch != nil {
		p.inFlight.Add(-1)
		Release(ch)
	}
}

// Abandon removes the waiter of a submitted call whose caller stopped
// waiting. It returns true if the waiter was still active and is now abandoned,
// or false if Take already claimed the waiter channel (meaning a completion
// result has been or is about to be sent on ch). While Rust is running, an
// abandoned call stays accounted in AsyncInFlight / AbandonedCount until its
// callback arrives via Take or until DrainAfterFence runs after the Rust
// shutdown callback fence completes.
func (p *Pending) Abandon(token uint64) bool {
	s := p.shard(token)
	s.mu.Lock()
	if _, ok := s.waiters[token]; ok {
		delete(s.waiters, token)
		p.waitersCount.Add(-1)
		if s.fenced {
			s.mu.Unlock()
			p.inFlight.Add(-1)
			return true
		}
		if s.abandoned == nil {
			s.abandoned = make(map[uint64]struct{})
		}
		s.abandoned[token] = struct{}{}
		p.abandonedCount.Add(1)
		s.mu.Unlock()
		return true
	}
	s.mu.Unlock()
	return false
}

// Take is called once by the completion callback of a submitted call. It
// ends the call and returns the waiting channel, or nil if the caller gave
// up; the callback then skips copying the response. Unknown or duplicate
// tokens are ignored without corrupting InFlight.
func (p *Pending) Take(token uint64) chan<- Result {
	s := p.shard(token)
	s.mu.Lock()
	if ch, ok := s.waiters[token]; ok {
		delete(s.waiters, token)
		p.waitersCount.Add(-1)
		s.mu.Unlock()
		p.inFlight.Add(-1)
		return ch
	}
	if s.abandoned != nil {
		if _, ok := s.abandoned[token]; ok {
			delete(s.abandoned, token)
			p.abandonedCount.Add(-1)
			s.mu.Unlock()
			p.inFlight.Add(-1)
			return nil
		}
	}
	s.mu.Unlock()
	return nil
}

// DrainAfterFence reclaims any remaining abandoned tokens strictly AFTER the
// Rust shutdown callback fence (`tikv_embed_stop` returning `TIKV_EMBED_OK`)
// has completed, proving zero callbacks can ever fire again. Never call this on
// a timer while the embedded engine is still running.
func (p *Pending) DrainAfterFence() int {
	drained := 0
	for i := range p.shards {
		s := &p.shards[i]
		s.mu.Lock()
		s.fenced = true
		n := len(s.abandoned)
		if n > 0 {
			clear(s.abandoned)
		}
		s.mu.Unlock()
		if n > 0 {
			p.abandonedCount.Add(-int64(n))
			p.inFlight.Add(-int64(n))
			drained += n
		}
	}
	return drained
}

// Waiters returns the number of active callers currently waiting on an async
// completion channel.
func (p *Pending) Waiters() int64 { return p.waitersCount.Load() }

// AbandonedCount returns the number of async tokens whose caller stopped
// waiting and whose Rust callback has not yet arrived.
func (p *Pending) AbandonedCount() int64 { return p.abandonedCount.Load() }

// AsyncInFlight returns the number of registered async calls not yet completed
// (Waiters + AbandonedCount).
func (p *Pending) AsyncInFlight() int64 { return p.inFlight.Load() }

// InFlight is an alias for AsyncInFlight.
func (p *Pending) InFlight() int64 { return p.inFlight.Load() }
