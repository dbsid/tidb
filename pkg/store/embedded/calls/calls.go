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
// its completion callback answers them.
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

// Pending maps the token of every submitted call to the channel its caller
// waits on. The callback runs on TiKV threads, so lookups are sharded.
type Pending struct {
	next     atomic.Uint64
	inFlight atomic.Int64
	shards   [shards]shard
}

type shard struct {
	mu        sync.Mutex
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
// InFlight() < maxInFlight. Returns (0, nil, false) when the cap is reached.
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
	token := p.next.Add(1)
	ch := chanPool.Get().(chan Result)
	s := p.shard(token)
	s.mu.Lock()
	if s.waiters == nil {
		s.waiters = make(map[uint64]chan Result)
	}
	s.waiters[token] = ch
	s.mu.Unlock()
	return token, ch, true
}

func (p *Pending) remove(token uint64) chan Result {
	s := p.shard(token)
	s.mu.Lock()
	ch, ok := s.waiters[token]
	if ok {
		delete(s.waiters, token)
	}
	s.mu.Unlock()
	return ch
}

// NoCallback removes a call for which no callback will come: TiKV did not
// accept it, or answered it synchronously.
func (p *Pending) NoCallback(token uint64) {
	if ch := p.remove(token); ch != nil {
		p.inFlight.Add(-1)
		chanPool.Put(ch)
	}
}

// Abandon removes the waiter of a submitted call whose caller stopped
// waiting. The call stays in flight until its callback arrives.
func (p *Pending) Abandon(token uint64) {
	s := p.shard(token)
	s.mu.Lock()
	if _, ok := s.waiters[token]; ok {
		delete(s.waiters, token)
		if s.abandoned == nil {
			s.abandoned = make(map[uint64]struct{})
		}
		s.abandoned[token] = struct{}{}
	}
	s.mu.Unlock()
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
		s.mu.Unlock()
		p.inFlight.Add(-1)
		return ch
	}
	if s.abandoned != nil {
		if _, ok := s.abandoned[token]; ok {
			delete(s.abandoned, token)
			s.mu.Unlock()
			p.inFlight.Add(-1)
			return nil
		}
	}
	s.mu.Unlock()
	return nil
}

// InFlight returns the number of registered calls that have not been answered
// (synchronously or by the callback), including abandoned ones.
func (p *Pending) InFlight() int64 { return p.inFlight.Load() }
