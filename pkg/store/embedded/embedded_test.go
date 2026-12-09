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

	"github.com/stretchr/testify/require"
)

func TestConfigArgs(t *testing.T) {
	cfg := &Config{
		ConfigFile:          "/tmp/cse.toml",
		Addr:                "127.0.0.1:23161",
		AdvertiseAddr:       "127.0.0.1:23161",
		StatusAddr:          "127.0.0.1:23181",
		AdvertiseStatusAddr: "127.0.0.1:23181",
		DataDir:             "/tmp/data",
		LogFile:             "/tmp/cse.log",
		Labels:              "zone=z1,host=n1",
		Capacity:            "50GiB",
		PDEndpoints:         []string{"127.0.0.1:23379"},
	}
	require.Equal(t, []string{
		"--config=/tmp/cse.toml",
		"--addr=127.0.0.1:23161",
		"--advertise-addr=127.0.0.1:23161",
		"--status-addr=127.0.0.1:23181",
		"--advertise-status-addr=127.0.0.1:23181",
		"--data-dir=/tmp/data",
		"--log-file=/tmp/cse.log",
		"--labels=zone=z1,host=n1",
		"--capacity=50GiB",
		"--pd-endpoints=127.0.0.1:23379",
	}, cfg.Args())
}

func TestClampNonNegativeDuration(t *testing.T) {
	require.Equal(t, time.Duration(0), clampNonNegativeDuration(-time.Second))
	require.Equal(t, time.Duration(0), clampNonNegativeDuration(-time.Nanosecond))
	require.Equal(t, time.Duration(0), clampNonNegativeDuration(0))
	require.Equal(t, 250*time.Millisecond, clampNonNegativeDuration(250*time.Millisecond))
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
