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

package embedded

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/store/embedded/calls"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestConfigArgs(t *testing.T) {
	cfg := &Config{
		ConfigFile:          "/tmp/tikv.toml",
		Addr:                "127.0.0.1:23161",
		AdvertiseAddr:       "127.0.0.1:23161",
		StatusAddr:          "127.0.0.1:23181",
		AdvertiseStatusAddr: "127.0.0.1:23181",
		DataDir:             "/tmp/data",
		LogFile:             "/tmp/tikv.log",
		Labels:              "zone=z1,host=n1",
		Capacity:            "50GiB",
		PDEndpoints:         []string{"127.0.0.1:23379"},
	}
	require.Equal(t, []string{
		"--config=/tmp/tikv.toml",
		"--addr=127.0.0.1:23161",
		"--advertise-addr=127.0.0.1:23161",
		"--status-addr=127.0.0.1:23181",
		"--advertise-status-addr=127.0.0.1:23181",
		"--data-dir=/tmp/data",
		"--log-file=/tmp/tikv.log",
		"--labels=zone=z1,host=n1",
		"--capacity=50GiB",
		"--pd-endpoints=127.0.0.1:23379",
	}, cfg.Args())
}

func TestStoreIsLocal(t *testing.T) {
	s := &Store{addr: "127.0.0.1:23161", storeID: 7}
	require.True(t, s.IsLocal("127.0.0.1:23161", 7))
	require.True(t, s.IsLocal("other:9999", 7))
	require.False(t, s.IsLocal("127.0.0.1:23161", 8))
	require.True(t, s.IsLocal("127.0.0.1:23161", 0))
	require.False(t, s.IsLocal("127.0.0.1:23162", 0))
}

func TestABIVersionMatchesStaticLib(t *testing.T) {
	require.Equal(t, uint32(expectedABIVersion), compiledABIVersion())
}

func TestDurationMillisSubMsClamping(t *testing.T) {
	require.EqualValues(t, 0, durationMillis(-time.Second))
	require.EqualValues(t, 0, durationMillis(0))
	require.EqualValues(t, 1, durationMillis(100*time.Microsecond))
	require.EqualValues(t, 250, durationMillis(250*time.Millisecond))
}

func TestEffectiveSyncWaitUS(t *testing.T) {
	now := time.Now()
	// No deadline: full syncWaitUS.
	w, _, hasD, exp := effectiveSyncWaitUS(context.Background(), 2000, 0, now)
	require.False(t, hasD)
	require.False(t, exp)
	require.EqualValues(t, 2000, w)

	// Timeout shorter than syncWaitUS: clamped.
	w, _, hasD, exp = effectiveSyncWaitUS(context.Background(), 2000, 500*time.Microsecond, now)
	require.True(t, hasD)
	require.False(t, exp)
	require.EqualValues(t, 500, w)

	// Context deadline earlier than timeout: clamped to ctx deadline.
	ctx, cancel := context.WithDeadline(context.Background(), now.Add(300*time.Microsecond))
	defer cancel()
	w, _, hasD, exp = effectiveSyncWaitUS(ctx, 2000, 5*time.Millisecond, now)
	require.True(t, hasD)
	require.False(t, exp)
	require.EqualValues(t, 300, w)

	// Expired context deadline: marked expired.
	ctxExp, cancelExp := context.WithDeadline(context.Background(), now.Add(-time.Millisecond))
	defer cancelExp()
	_, _, _, exp = effectiveSyncWaitUS(ctxExp, 2000, 5*time.Millisecond, now)
	require.True(t, exp)
}

func TestWaitPendingPrewriteSafetyContracts(t *testing.T) {
	// 1. Timeout bounds wait when ctx has no deadline (F-09).
	s := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tok, ch := s.calls.Add()
	var resp tikv.LocalDirectPrewriteResp
	handled, err := s.waitPendingPrewrite(context.Background(), tok, ch, 25*time.Millisecond, &resp)
	require.True(t, handled)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
	// Abandoned call has no waiter left; late callback drops cleanly.
	require.Nil(t, s.calls.Take(tok))
	require.Zero(t, s.calls.InFlight())

	// 2. Store stop during pending wait MUST NOT return ErrLocalStoreUnavailable (F-01).
	s2 := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tok2, ch2 := s2.calls.Add()
	close(s2.stopCh)
	handled, err = s2.waitPendingPrewrite(context.Background(), tok2, ch2, time.Second, &resp)
	require.True(t, handled)
	require.Error(t, err)
	require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
	require.Nil(t, s2.calls.Take(tok2))
	require.Zero(t, s2.calls.InFlight())

	// 3. Guaranteed-uncommitted codeWouldBlock falls back cleanly (`C-01`),
	// while post-proposal codeUnavailable / codeError MUST NOT fall back (`F-01`).
	sWb := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tokWb, chWb := sWb.calls.Add()
	sWb.calls.Take(tokWb) <- calls.Result{Code: codeWouldBlock}
	handled, err = sWb.waitPendingPrewrite(context.Background(), tokWb, chWb, time.Second, &resp)
	require.False(t, handled)
	require.NoError(t, err)
	require.Zero(t, sWb.calls.InFlight())

	for _, code := range []int32{codeUnavailable, codeError} {
		s3 := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
		tok3, ch3 := s3.calls.Add()
		s3.calls.Take(tok3) <- calls.Result{Code: code, Data: []byte("raft error")}
		handled, err = s3.waitPendingPrewrite(context.Background(), tok3, ch3, time.Second, &resp)
		require.True(t, handled)
		require.Error(t, err)
		require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
		require.Zero(t, s3.calls.InFlight())
	}

	// 4. codePrewriteOK populates resp cleanly.
	s4 := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tok4, ch4 := s4.calls.Add()
	s4.calls.Take(tok4) <- calls.Result{Code: codePrewriteOK, Meta: [8]uint64{42, 100, 50, 40, 10, 1, 1, 8}}
	resp = tikv.LocalDirectPrewriteResp{}
	handled, err = s4.waitPendingPrewrite(context.Background(), tok4, ch4, time.Second, &resp)
	require.True(t, handled)
	require.NoError(t, err)
	require.EqualValues(t, 42, resp.OnePcCommitTS)
	require.Zero(t, s4.calls.InFlight())
}

func TestTryEnterSyncFencedByStopped(t *testing.T) {
	s := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	require.True(t, s.tryEnterSync())
	require.EqualValues(t, 1, s.syncInFlight.Load())
	s.leaveSync()
	require.Zero(t, s.syncInFlight.Load())

	s.stopped.Store(true)
	require.False(t, s.tryEnterSync())
	require.Zero(t, s.syncInFlight.Load())
}
