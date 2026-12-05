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

package embedded

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	"github.com/stretchr/testify/require"
)

func validFastContext() *kvrpcpb.Context {
	return &kvrpcpb.Context{
		RegionId:    1,
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
		Peer:        &metapb.Peer{Id: 2, StoreId: 3},
		ApiVersion:  kvrpcpb.APIVersion_V1,
	}
}

func TestCanUseFastContextAndCopRequest(t *testing.T) {
	ctx := validFastContext()
	require.True(t, canUseFastContext(ctx))

	// Witness peers must fall back.
	witnessCtx := validFastContext()
	witnessCtx.Peer.IsWitness = true
	require.False(t, canUseFastContext(witnessCtx))

	// SourceStmt (connection_id/session_alias) is attached to every SQL RPC and
	// must NOT block the fast sync path.
	srcCtx := validFastContext()
	srcCtx.SourceStmt = &kvrpcpb.SourceStmt{ConnectionId: 42}
	require.True(t, canUseFastContext(srcCtx))

	// ResourceGroupTag is attached to every SQL RPC; it must NOT block the fast
	// sync path while TopSQL is disabled, and MUST fall back when TopSQL is ON.
	tagCtx := validFastContext()
	tagCtx.ResourceGroupTag = []byte("tag")
	prevTopSQL := topsqlstate.TopSQLEnabled()
	topsqlstate.DisableTopSQL()
	require.True(t, canUseFastContext(tagCtx))
	topsqlstate.EnableTopSQL()
	require.False(t, canUseFastContext(tagCtx))
	if !prevTopSQL {
		topsqlstate.DisableTopSQL()
	}

	// Distributed trace IDs must always fall back.
	traceCtx := validFastContext()
	traceCtx.TraceId = []byte("trace")
	require.False(t, canUseFastContext(traceCtx))

	// Paged Coprocessor requests must fall back upfront (avoid double scan).
	copReq := &coprocessor.Request{Tp: 103}
	require.True(t, canUseFastCopRequest(ctx, copReq))

	pagedReq := &coprocessor.Request{Tp: 103, PagingSize: 64}
	require.False(t, canUseFastCopRequest(ctx, pagedReq))

	pagedBytesReq := &coprocessor.Request{Tp: 103, PagingSizeBytes: 1024}
	require.False(t, canUseFastCopRequest(ctx, pagedBytesReq))

	maxKeysReq := &coprocessor.Request{Tp: 103, MaxKeysRead: 10}
	require.False(t, canUseFastCopRequest(ctx, maxKeysReq))
}

func TestEffectiveMaxExecutionDurationMs(t *testing.T) {
	ms, ok := effectiveMaxExecutionDurationMs(context.Background(), 500)
	require.True(t, ok)
	require.EqualValues(t, 500, ms)

	expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	_, ok = effectiveMaxExecutionDurationMs(expiredCtx, 500)
	require.False(t, ok)

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelShort()
	ms, ok = effectiveMaxExecutionDurationMs(shortCtx, 5000)
	require.True(t, ok)
	require.GreaterOrEqual(t, ms, uint64(1))
	require.LessOrEqual(t, ms, uint64(100))

	ms, ok = effectiveMaxExecutionDurationMs(shortCtx, 10)
	require.True(t, ok)
	require.EqualValues(t, 10, ms)
}

func TestDecodeBatchGetPairsValidation(t *testing.T) {
	// Valid 2-pair payload.
	var buf []byte
	buf = binary.LittleEndian.AppendUint32(buf, 2)
	// Pair 1: key="k1", val="v1", commitTs=42
	buf = binary.LittleEndian.AppendUint32(buf, 2)
	buf = binary.LittleEndian.AppendUint32(buf, 2)
	buf = binary.LittleEndian.AppendUint64(buf, 42)
	buf = append(buf, "k1v1"...)
	// Pair 2: key="k2", val="", commitTs=99
	buf = binary.LittleEndian.AppendUint32(buf, 2)
	buf = binary.LittleEndian.AppendUint32(buf, 0)
	buf = binary.LittleEndian.AppendUint64(buf, 99)
	buf = append(buf, "k2"...)

	var b fastBatchGetRespBundle
	require.NoError(t, decodeBatchGetPairs(buf, &b))
	require.Len(t, b.resp.Pairs, 2)
	require.Equal(t, []byte("k1"), b.resp.Pairs[0].Key)
	require.Equal(t, []byte("v1"), b.resp.Pairs[0].Value)
	require.EqualValues(t, 42, b.resp.Pairs[0].CommitTs)
	require.Equal(t, []byte("k2"), b.resp.Pairs[1].Key)
	require.Empty(t, b.resp.Pairs[1].Value)
	require.EqualValues(t, 99, b.resp.Pairs[1].CommitTs)

	// Huge pair count must fail without OOM allocation.
	huge := make([]byte, 4)
	binary.LittleEndian.PutUint32(huge, 0xffffffff)
	require.Error(t, decodeBatchGetPairs(huge, &fastBatchGetRespBundle{}))

	// Trailing garbage must fail.
	require.Error(t, decodeBatchGetPairs(append(buf, 0x00), &fastBatchGetRespBundle{}))

	// Truncated buffer must fail.
	require.Error(t, decodeBatchGetPairs(buf[:len(buf)-1], &fastBatchGetRespBundle{}))
}

func TestDecodePessLockBatchValidation(t *testing.T) {
	// Valid 2-item ForceLock payload.
	var buf []byte
	buf = binary.LittleEndian.AppendUint32(buf, 2)
	// Item 0: pessResValue, flags=1 (exists, found), vLen=3, conflictTs=0, val="abc"
	buf = append(buf, pessResValue, 1)
	buf = binary.LittleEndian.AppendUint32(buf, 3)
	buf = binary.LittleEndian.AppendUint64(buf, 0)
	buf = append(buf, "abc"...)
	// Item 1: pessResLockedWithConflict, flags=1, vLen=2, conflictTs=777, val="xy"
	buf = append(buf, pessResLockedWithConflict, 1)
	buf = binary.LittleEndian.AppendUint32(buf, 2)
	buf = binary.LittleEndian.AppendUint64(buf, 777)
	buf = append(buf, "xy"...)

	var b fastPessLockBatchRespBundle
	require.NoError(t, decodePessLockBatch(buf, 2, kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock, &b))
	require.Len(t, b.resp.Results, 2)
	require.Equal(t, []byte("abc"), b.resp.Results[0].Value)
	require.Equal(t, kvrpcpb.PessimisticLockKeyResultType_LockResultLockedWithConflict, b.resp.Results[1].Type)
	require.EqualValues(t, 777, b.resp.Results[1].LockedWithConflictTs)

	// Mismatched result count vs mutations must fail (prevents panic in client-go).
	require.Error(t, decodePessLockBatch(buf, 3, kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock, &fastPessLockBatchRespBundle{}))

	// Huge result count must fail before allocating.
	huge := make([]byte, 4)
	binary.LittleEndian.PutUint32(huge, 0x7fffffff)
	require.Error(t, decodePessLockBatch(huge, 0x7fffffff, kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock, &fastPessLockBatchRespBundle{}))

	// Unknown rtype must fail.
	badType := append([]byte(nil), buf...)
	badType[4] = 99
	require.Error(t, decodePessLockBatch(badType, 2, kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock, &fastPessLockBatchRespBundle{}))

	// LockedWithConflict in Normal wake-up mode must fail.
	require.Error(t, decodePessLockBatch(buf, 2, kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeNormal, &fastPessLockBatchRespBundle{}))

	// Trailing garbage must fail.
	require.Error(t, decodePessLockBatch(append(buf, 0x01), 2, kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock, &fastPessLockBatchRespBundle{}))
}

func TestClampNonNegativeDuration(t *testing.T) {
	require.Equal(t, time.Duration(0), clampNonNegativeDuration(-time.Millisecond))
	require.Equal(t, time.Duration(0), clampNonNegativeDuration(-time.Hour))
	require.Equal(t, time.Duration(0), clampNonNegativeDuration(0))
	require.Equal(t, 250*time.Millisecond, clampNonNegativeDuration(250*time.Millisecond))
}
