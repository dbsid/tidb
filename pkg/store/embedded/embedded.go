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

//go:build tidbone

// Package embedded runs CSE TiKV inside the TiDB process.
//
// CSE TiKV is linked as a static library (cse/cmd/tikv-embed) through cgo.
// After Start, requests whose target is the local store are handed to CSE TiKV
// in process: client-go encodes the request once as a protobuf
// BatchCommandsRequest.Request, CSE TiKV executes it on its own thread pools
// and delivers the protobuf response synchronously or through a borrowed-buffer
// completion callback. gRPC, HTTP/2 framing, the batch-commands stream envelope
// and the loopback socket are not involved. Requests for other stores keep
// using gRPC.
package embedded

/*
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

uint32_t tikv_embed_abi_version(void);
int32_t tikv_embed_start(const char *const *argv, int32_t argc);
int32_t tikv_embed_wait_ready(uint64_t timeout_ms);
uint64_t tikv_embed_store_id(void);
typedef void (*tikv_embed_done_v2_fn)(uint64_t token, int32_t code, const uint8_t *resp, size_t resp_len);
void tikv_embed_set_done_v2(tikv_embed_done_v2_fn done);
int32_t tikv_embed_submit(const uint8_t *req, size_t req_len, uint64_t token, uint64_t wait_us, uint8_t **resp, size_t *resp_len);
int32_t tikv_embed_health_feedback(uint8_t **out, size_t *out_len, uint64_t *interval_ms);
void tikv_embed_free(uint8_t *ptr, size_t len);
int32_t tikv_embed_stop(bool graceful, uint64_t timeout_ms);

// Implemented in Go (callback.go).
void tidbOneEmbedDone(uint64_t token, int32_t code, uint8_t *resp, size_t resp_len);

// ISO-C-safe adapter from const uint8_t* borrowed buffer to cgo export signature.
static void tidbOneEmbedDoneBridge(uint64_t token, int32_t code, const uint8_t *resp, size_t resp_len) {
	tidbOneEmbedDone(token, code, (uint8_t *)resp, resp_len);
}
static inline void tidbOneEmbedRegisterDone(void) {
	tikv_embed_set_done_v2(tidbOneEmbedDoneBridge);
}
*/
import "C"

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pingcap/tidb/pkg/store/embedded/calls"
	"github.com/tikv/client-go/v2/tikv"
)

// Expected C ABI version of cse/cmd/tikv-embed/include/tikv_embed.h.
const abiVersion = 1

// Result codes of the C ABI, see cse/cmd/tikv-embed/include/tikv_embed.h.
const (
	codeOK             = 0
	codeUnavailable    = 1
	codeBadRequest     = 2
	codeError          = 3
	codeTimeout        = 4
	codeExited         = 5
	codeAlreadyStarted = 6
	codePending        = 7
)

// Config describes the embedded CSE TiKV. Fields map to tikv-server flags.
type Config struct {
	ConfigFile          string
	Addr                string
	AdvertiseAddr       string
	StatusAddr          string
	AdvertiseStatusAddr string
	DataDir             string
	LogFile             string
	Labels              string
	Capacity            string
	PDEndpoints         []string
}

// Args returns the tikv-server style arguments for cfg.
func (cfg *Config) Args() []string {
	var args []string
	add := func(name, value string) {
		if value != "" {
			args = append(args, fmt.Sprintf("--%s=%s", name, value))
		}
	}
	add("config", cfg.ConfigFile)
	add("addr", cfg.Addr)
	add("advertise-addr", cfg.AdvertiseAddr)
	add("status-addr", cfg.StatusAddr)
	add("advertise-status-addr", cfg.AdvertiseStatusAddr)
	add("data-dir", cfg.DataDir)
	add("log-file", cfg.LogFile)
	add("labels", cfg.Labels)
	add("capacity", cfg.Capacity)
	add("pd-endpoints", strings.Join(cfg.PDEndpoints, ","))
	return args
}

// DefaultMaxInFlight is the default cap on in-flight local calls. Each call
// can hold an OS thread for up to the synchronous wait, so the cap also keeps
// the thread count below Go's limit of 10,000.
const DefaultMaxInFlight = 8192

// DefaultSyncWait is how long a local call waits synchronously for CSE TiKV
// before it switches to the completion callback.
const DefaultSyncWait = 2 * time.Millisecond

func compiledABIVersion() uint32 { return uint32(C.tikv_embed_abi_version()) }

func clampNonNegativeDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return d
}

// durationMillis converts d to milliseconds, clamping negatives to 0 and
// rounding positive sub-millisecond durations up to 1ms so callers do not
// observe an accidental 0ms immediate timeout.
func durationMillis(d time.Duration) uint64 {
	d = clampNonNegativeDuration(d)
	if d == 0 {
		return 0
	}
	ms := d.Milliseconds()
	if ms == 0 {
		return 1
	}
	return uint64(ms)
}

// effectiveSyncWaitUS bounds the synchronous wait by ctx deadline and timeout.
func effectiveSyncWaitUS(ctx context.Context, syncWaitUS int64, timeout time.Duration, now time.Time) (waitUS uint64, deadline time.Time, hasDeadline bool, expired bool) {
	if timeout > 0 {
		deadline = now.Add(timeout)
		hasDeadline = true
	}
	if ctxDeadline, ok := ctx.Deadline(); ok {
		if !hasDeadline || ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
			hasDeadline = true
		}
	}
	if syncWaitUS <= 0 {
		syncWaitUS = 0
	}
	if hasDeadline {
		rem := deadline.Sub(now)
		if rem <= 0 {
			return 0, deadline, true, true
		}
		remUS := rem.Microseconds()
		if remUS < syncWaitUS {
			syncWaitUS = remUS
		}
	}
	return uint64(syncWaitUS), deadline, hasDeadline, false
}

// Store is a handle to the in-process CSE TiKV. It implements tikv.LocalStore
// and tikv.LocalHealthReporter.
type Store struct {
	addr     string
	storeID  uint64
	calls    *calls.Pending
	maxCalls atomic.Int64
	syncWait atomic.Int64 // microseconds
	stopped  atomic.Bool
	stopOnce sync.Once
	stopCh   chan struct{}
}

// Start launches the embedded CSE TiKV and waits up to readyTimeout for it to
// serve requests. Only one Store can run in a process.
func Start(cfg *Config, readyTimeout time.Duration) (*Store, error) {
	if got := uint32(C.tikv_embed_abi_version()); got != abiVersion {
		return nil, errors.Errorf("embedded CSE TiKV ABI mismatch: got %d, want %d", got, abiVersion)
	}
	args := cfg.Args()
	cArgs := make([]*C.char, len(args))
	for i, a := range args {
		cArgs[i] = C.CString(a)
	}
	defer func() {
		for _, p := range cArgs {
			C.free(unsafe.Pointer(p))
		}
	}()
	var argv **C.char
	if len(cArgs) > 0 {
		argv = &cArgs[0]
	}
	if rc := C.tikv_embed_start(argv, C.int32_t(len(cArgs))); rc != codeOK {
		return nil, errors.Errorf("start embedded TiKV: code %d", int(rc))
	}
	switch rc := C.tikv_embed_wait_ready(C.uint64_t(durationMillis(readyTimeout))); rc {
	case codeOK:
	case codeTimeout:
		_ = C.tikv_embed_stop(C.bool(false), C.uint64_t(5000))
		return nil, errors.Errorf("embedded TiKV is not ready after %s", readyTimeout)
	case codeExited:
		return nil, errors.New("embedded TiKV exited before becoming ready")
	default:
		_ = C.tikv_embed_stop(C.bool(false), C.uint64_t(5000))
		return nil, errors.Errorf("wait for embedded TiKV: code %d", int(rc))
	}
	addr := cfg.AdvertiseAddr
	if addr == "" {
		addr = cfg.Addr
	}
	C.tidbOneEmbedRegisterDone()
	s := &Store{addr: addr, storeID: uint64(C.tikv_embed_store_id()), calls: pending, stopCh: make(chan struct{})}
	s.maxCalls.Store(DefaultMaxInFlight)
	s.SetSyncWait(DefaultSyncWait)
	return s, nil
}

// SetSyncWait sets how long a local call holds its thread waiting for CSE TiKV
// before it continues through the completion callback.
func (s *Store) SetSyncWait(d time.Duration) {
	s.syncWait.Store(clampNonNegativeDuration(d).Microseconds())
}

// SetMaxInFlight caps in-flight local calls; requests above the cap use
// gRPC. n <= 0 removes the cap.
func (s *Store) SetMaxInFlight(n int64) { s.maxCalls.Store(n) }

// InFlight returns the number of local calls CSE TiKV has not answered yet,
// including calls whose caller stopped waiting.
func (s *Store) InFlight() int64 { return s.calls.InFlight() }

// StoreID returns the ID of the local store.
func (s *Store) StoreID() uint64 { return s.storeID }

// Addr returns the advertised gRPC address of the local store.
func (s *Store) Addr() string { return s.addr }

// IsLocal implements tikv.LocalStore.
func (s *Store) IsLocal(addr string, storeID uint64) bool {
	if storeID != 0 {
		return storeID == s.storeID
	}
	return addr == s.addr
}

// Call implements tikv.LocalStore. It submits req to CSE TiKV and waits for the
// response, ctx or timeout (0: no timeout), whichever comes first; the first
// SetSyncWait of the wait is synchronous. A call given up on keeps running in
// CSE TiKV until it finishes, as a gRPC request does; its response is dropped.
func (s *Store) Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	if s.stopped.Load() {
		return tikv.ErrLocalStoreUnavailable
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if timeout < 0 {
		return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
	}
	waitUS, deadline, hasDeadline, expired := effectiveSyncWaitUS(ctx, s.syncWait.Load(), timeout, time.Now())
	if expired {
		return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
	}
	token, ch, ok := s.calls.AddIfBelow(s.maxCalls.Load())
	if !ok {
		return tikv.ErrLocalStoreUnavailable
	}
	var reqPtr *C.uint8_t
	if len(req) > 0 {
		reqPtr = (*C.uint8_t)(unsafe.Pointer(&req[0]))
	}
	var (
		out    *C.uint8_t
		outLen C.size_t
	)
	rc := C.tikv_embed_submit(reqPtr, C.size_t(len(req)), C.uint64_t(token), C.uint64_t(waitUS), &out, &outLen)
	if out != nil {
		defer C.tikv_embed_free(out, outLen)
	}
	switch rc {
	case codePending:
	case codeOK, codeError:
		// Answered within the synchronous wait; no callback follows.
		s.calls.NoCallback(token)
		data, copyOK := copyCBytes(out, outLen)
		if !copyOK {
			return errors.New("embedded TiKV response exceeds maximum slice length")
		}
		if rc != codeOK {
			return errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), data)
		}
		return resp.Unmarshal(data)
	case codeUnavailable:
		s.calls.NoCallback(token)
		return tikv.ErrLocalStoreUnavailable
	default:
		s.calls.NoCallback(token)
		return errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
	var timer <-chan time.Time
	if hasDeadline {
		rem := time.Until(deadline)
		if rem <= 0 {
			s.calls.Abandon(token)
			return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
		}
		t := time.NewTimer(rem)
		defer t.Stop()
		timer = t.C
	}
	select {
	case r := <-ch:
		if r.Code != codeOK {
			return errors.Errorf("embedded TiKV call failed (code %d): %s", int(r.Code), r.Data)
		}
		// r.Data is Go memory: kvproto decodes some byte fields
		// (sharedbytes.SharedBytes, e.g. coprocessor data) without copying.
		return resp.Unmarshal(r.Data)
	case <-ctx.Done():
		s.calls.Abandon(token)
		return errors.WithStack(ctx.Err())
	case <-timer:
		s.calls.Abandon(token)
		return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
	case <-s.stopCh:
		s.calls.Abandon(token)
		return tikv.ErrLocalStoreUnavailable
	}
}

// HealthFeedback returns the local store's health feedback and how long to
// wait before asking again. It implements tikv.LocalHealthReporter.
func (s *Store) HealthFeedback() (*kvrpcpb.HealthFeedback, time.Duration, error) {
	if s.stopped.Load() {
		return nil, 0, tikv.ErrLocalStoreUnavailable
	}
	var (
		out      *C.uint8_t
		outLen   C.size_t
		interval C.uint64_t
	)
	rc := C.tikv_embed_health_feedback(&out, &outLen, &interval)
	if out != nil {
		defer C.tikv_embed_free(out, outLen)
	}
	if rc != codeOK {
		return nil, 0, tikv.ErrLocalStoreUnavailable
	}
	fb := &kvrpcpb.HealthFeedback{}
	if out != nil && outLen > 0 {
		data, ok := copyCBytes(out, outLen)
		if !ok {
			return nil, 0, errors.New("embedded TiKV health feedback exceeds maximum slice length")
		}
		if err := fb.Unmarshal(data); err != nil {
			return nil, 0, err
		}
	}
	return fb, time.Duration(interval) * time.Millisecond, nil
}

// Stop shuts CSE TiKV down. Requests sent afterwards fall back to gRPC.
func (s *Store) Stop(graceful bool, timeout time.Duration) error {
	s.stopped.Store(true)
	if s.stopCh != nil {
		s.stopOnce.Do(func() { close(s.stopCh) })
	}
	if rc := C.tikv_embed_stop(C.bool(graceful), C.uint64_t(durationMillis(timeout))); rc != codeOK {
		return errors.Errorf("stop embedded TiKV: code %d", int(rc))
	}
	return nil
}
