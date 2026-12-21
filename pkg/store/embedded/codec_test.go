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
	"errors"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/store/embedded/calls"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/tikv"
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

	// API V1 NullspaceID and API V2 KeyspaceId + KeyspaceName must be accepted,
	// while APIVersion_V1TTL or non-KeyspaceId arms (e.g. KeyspaceIdentity) must fall back.
	v1NullspaceCtx := validFastContext()
	v1NullspaceCtx.Keyspace = &kvrpcpb.Context_KeyspaceId{KeyspaceId: ^uint32(0)}
	require.True(t, canUseFastContext(v1NullspaceCtx))

	v2Ctx := validFastContext()
	v2Ctx.ApiVersion = kvrpcpb.APIVersion_V2
	v2Ctx.Keyspace = &kvrpcpb.Context_KeyspaceId{KeyspaceId: 42}
	v2Ctx.KeyspaceName = "ks42"
	require.True(t, canUseFastContext(v2Ctx))

	v1ttlCtx := validFastContext()
	v1ttlCtx.ApiVersion = kvrpcpb.APIVersion_V1TTL
	require.False(t, canUseFastContext(v1ttlCtx))

	identityCtx := validFastContext()
	identityCtx.ApiVersion = kvrpcpb.APIVersion_V2
	identityCtx.Keyspace = &kvrpcpb.Context_KeyspaceIdentity{}
	require.False(t, canUseFastContext(identityCtx))

	// Both unpaged and paged Coprocessor requests (including non-zero SchemaVer,
	// ConnectionId, and ConnectionAlias set by TiDB SQL executors) are supported.
	copReq := &coprocessor.Request{Tp: 103, SchemaVer: 54, ConnectionId: 7, ConnectionAlias: "sess1"}
	require.True(t, canUseFastCopRequest(ctx, copReq))
	require.True(t, canUseFastCopRequest(v2Ctx, copReq))

	pagedReq := &coprocessor.Request{Tp: 103, SchemaVer: 54, PagingSize: 64}
	require.True(t, canUseFastCopRequest(ctx, pagedReq))
	require.True(t, canUseFastCopRequest(v2Ctx, pagedReq))

	pagedBytesReq := &coprocessor.Request{Tp: 103, PagingSizeBytes: 1024}
	require.True(t, canUseFastCopRequest(ctx, pagedBytesReq))

	maxKeysReq := &coprocessor.Request{Tp: 103, MaxKeysRead: 10}
	if kerneltype.IsCSE() {
		require.False(t, canUseFastCopRequest(ctx, maxKeysReq))
		require.False(t, canUseFastCopRequest(v2Ctx, maxKeysReq))
		pagedMaxKeysReq := &coprocessor.Request{Tp: 103, PagingSize: 64, MaxKeysRead: 10}
		require.False(t, canUseFastCopRequest(ctx, pagedMaxKeysReq))
	} else {
		require.True(t, canUseFastCopRequest(ctx, maxKeysReq))
	}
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

func TestDurationMillisAndEffectiveCallDeadline(t *testing.T) {
	require.EqualValues(t, 0, durationMillis(-time.Second))
	require.EqualValues(t, 0, durationMillis(0))
	require.EqualValues(t, 1, durationMillis(100*time.Microsecond))
	require.EqualValues(t, 250, durationMillis(250*time.Millisecond))

	now := time.Now()
	_, hasD, exp := effectiveCallDeadline(context.Background(), 0, now)
	require.False(t, hasD)
	require.False(t, exp)

	_, hasD, exp = effectiveCallDeadline(context.Background(), -time.Millisecond, now)
	require.True(t, hasD)
	require.True(t, exp)

	dl, hasD, exp := effectiveCallDeadline(context.Background(), 5*time.Second, now)
	require.True(t, hasD)
	require.False(t, exp)
	require.Equal(t, now.Add(5*time.Second), dl)

	ctxEarly, cancel := context.WithDeadline(context.Background(), now.Add(200*time.Millisecond))
	defer cancel()
	dl, hasD, exp = effectiveCallDeadline(ctxEarly, 5*time.Second, now)
	require.True(t, hasD)
	require.False(t, exp)
	require.Equal(t, now.Add(200*time.Millisecond), dl)

	ctxExp, cancelExp := context.WithDeadline(context.Background(), now.Add(-time.Millisecond))
	defer cancelExp()
	_, hasD, exp = effectiveCallDeadline(ctxExp, 5*time.Second, now)
	require.True(t, hasD)
	require.True(t, exp)
}

func TestDecodeFastCopPayloadValidation(t *testing.T) {
	// 1. Unpaged response: entire payload is Data, Range is nil, RUV2 counts len(Data).
	var unpaged fastCopRespBundle
	require.NoError(t, decodeFastCopPayload([]byte("rows-123"), false, 0, 0, &unpaged))
	require.Equal(t, []byte("rows-123"), []byte(unpaged.resp.Data))
	require.Nil(t, unpaged.resp.Range)
	require.EqualValues(t, 8, unpaged.ruv2.CoprocessorResponseBytes)

	// Unexpected start/end lengths when hasRange == false must fail.
	require.Error(t, decodeFastCopPayload([]byte("rows-123"), false, 1, 0, &fastCopRespBundle{}))

	// 2. Paged response: [data][range.start][range.end], RUV2 counts ONLY Data bytes,
	// and 3-index slice caps isolate Data / Start / End from overwriting neighbors.
	raw := []byte("chunk-payload" + "k_start" + "k_end")
	var paged fastCopRespBundle
	require.NoError(t, decodeFastCopPayload(raw, true, uint32(len("k_start")), uint32(len("k_end")), &paged))
	require.Equal(t, []byte("chunk-payload"), []byte(paged.resp.Data))
	require.NotNil(t, paged.resp.Range)
	require.Equal(t, []byte("k_start"), paged.resp.Range.Start)
	require.Equal(t, []byte("k_end"), paged.resp.Range.End)
	require.EqualValues(t, len("chunk-payload"), paged.ruv2.CoprocessorResponseBytes)
	require.Equal(t, len(paged.resp.Data), cap(paged.resp.Data))
	require.Equal(t, len(paged.resp.Range.Start), cap(paged.resp.Range.Start))
	require.Equal(t, len(paged.resp.Range.End), cap(paged.resp.Range.End))

	// 3. Empty data with non-empty range bounds (e.g. max_keys_read boundary).
	var emptyData fastCopRespBundle
	require.NoError(t, decodeFastCopPayload([]byte("ab"), true, 1, 1, &emptyData))
	require.Empty(t, emptyData.resp.Data)
	require.NotNil(t, emptyData.resp.Range)
	require.Equal(t, []byte("a"), emptyData.resp.Range.Start)
	require.Equal(t, []byte("b"), emptyData.resp.Range.End)
	require.EqualValues(t, 0, emptyData.ruv2.CoprocessorResponseBytes)

	// 4. Out-of-bounds / uint32 overflow range lengths must error cleanly.
	require.Error(t, decodeFastCopPayload([]byte("short"), true, 3, 3, &fastCopRespBundle{}))
	require.Error(t, decodeFastCopPayload([]byte("short"), true, 0xffffffff, 2, &fastCopRespBundle{}))
}

func TestPackDirectPrewriteMutationsAndDecodeConflict(t *testing.T) {
	muts := []tikv.LocalDirectPrewriteMutation{
		{Op: int32(kvrpcpb.Op_Put), Key: []byte("k1"), Value: []byte("val1"), Assertion: int32(kvrpcpb.Assertion_Exist)},
		{Op: int32(kvrpcpb.Op_Del), Key: []byte("k2"), Assertion: int32(kvrpcpb.Assertion_None)},
	}
	var scratch [256]byte
	packed, ok := packDirectPrewriteMutations(muts, scratch[:])
	require.True(t, ok)
	require.Equal(t, 16+2+4+16+2+0, len(packed))
	require.Equal(t, int32(kvrpcpb.Op_Put), int32(binary.LittleEndian.Uint32(packed[0:4])))
	require.Equal(t, int32(kvrpcpb.Assertion_Exist), int32(binary.LittleEndian.Uint32(packed[4:8])))
	require.Equal(t, uint32(2), binary.LittleEndian.Uint32(packed[8:12]))
	require.Equal(t, uint32(4), binary.LittleEndian.Uint32(packed[12:16]))
	require.Equal(t, []byte("k1val1"), packed[16:22])

	// Unsupported op must be rejected.
	_, ok = packDirectPrewriteMutations([]tikv.LocalDirectPrewriteMutation{{Op: int32(kvrpcpb.Op_PessimisticLock), Key: []byte("k")}}, scratch[:])
	require.False(t, ok)

	// Valid conflict round-trip.
	var raw []byte
	raw = binary.LittleEndian.AppendUint64(raw, 100)
	raw = binary.LittleEndian.AppendUint64(raw, 90)
	raw = binary.LittleEndian.AppendUint64(raw, 95)
	raw = binary.LittleEndian.AppendUint32(raw, uint32(kvrpcpb.WriteConflict_Optimistic))
	raw = binary.LittleEndian.AppendUint32(raw, 3)
	raw = binary.LittleEndian.AppendUint32(raw, 2)
	raw = append(raw, "key"...)
	raw = append(raw, "pk"...)

	var resp tikv.LocalDirectPrewriteResp
	require.NoError(t, decodePrewriteWriteConflictDirect(raw, &resp))
	require.True(t, resp.HasConflict)
	require.EqualValues(t, 100, resp.ConflictStartTS)
	require.EqualValues(t, 90, resp.ConflictTS)
	require.EqualValues(t, 95, resp.ConflictCommitTS)
	require.Equal(t, int32(kvrpcpb.WriteConflict_Optimistic), resp.ConflictReason)
	require.Equal(t, []byte("key"), resp.ConflictKey)
	require.Equal(t, []byte("pk"), resp.ConflictPrimary)

	// Truncated & trailing bytes must error.
	require.Error(t, decodePrewriteWriteConflictDirect(raw[:len(raw)-1], &tikv.LocalDirectPrewriteResp{}))
	require.Error(t, decodePrewriteWriteConflictDirect(append(raw, 0x00), &tikv.LocalDirectPrewriteResp{}))
}

func TestDispatchCompletionMalformedPrewriteOK(t *testing.T) {
	p := &calls.Pending{}
	tok, ch := p.Add()
	dispatchCompletion(p, tok, codePrewriteOK, []byte{1, 2, 3})
	res := <-ch
	calls.Release(ch)
	require.Equal(t, int32(codeError), res.Code)
	require.Contains(t, string(res.Data), "malformed prewrite ok payload")

	tok2, ch2 := p.Add()
	payload := make([]byte, 64)
	binary.LittleEndian.PutUint64(payload[0:8], 4242)
	binary.LittleEndian.PutUint64(payload[56:64], 999)
	dispatchCompletion(p, tok2, codePrewriteOK, payload)
	res2 := <-ch2
	calls.Release(ch2)
	require.Equal(t, int32(codePrewriteOK), res2.Code)
	require.EqualValues(t, 4242, res2.Meta[0])
	require.EqualValues(t, 999, res2.Meta[7])
}

func TestValidateEngineInfoIdentityLayoutAndBaselineCaps(t *testing.T) {
	sizes := abiLayoutSizes{InfoSize: 48, CtxSize: 160, SyncMetaSize: 104}
	validClassic := EngineInfo{
		ABIVersion:    expectedABIVersion,
		APIVersion:    expectedAPIVersion,
		EngineKind:    EngineKindClassicTiKV,
		InfoSize:      sizes.InfoSize,
		CtxSize:       sizes.CtxSize,
		SyncMetaSize:  sizes.SyncMetaSize,
		Capabilities:  CapFastSyncRead | CapFastCopSync | CapDirectGet | CapDirect1PCPrewrite | CapHealthFeedback | CapCopMaxKeysRead,
		EngineName:    EngineNameClassicTiKV,
		EngineGitHash: "e71bb25aa3",
	}
	validCSE := EngineInfo{
		ABIVersion:    expectedABIVersion,
		APIVersion:    expectedAPIVersion,
		EngineKind:    EngineKindCSE,
		InfoSize:      sizes.InfoSize,
		CtxSize:       sizes.CtxSize,
		SyncMetaSize:  sizes.SyncMetaSize,
		Capabilities:  CapFastSyncRead | CapFastCopSync | CapDirectGet | CapDirect1PCPrewrite | CapHealthFeedback,
		EngineName:    EngineNameCSE,
		EngineGitHash: "425de768cf",
	}

	require.NoError(t, validateEngineInfo(expectedABIVersion, validClassic, false, sizes))
	require.NoError(t, validateEngineInfo(expectedABIVersion, validCSE, true, sizes))

	// Reverse cross-link mismatches must fail closed.
	err := validateEngineInfo(expectedABIVersion, validCSE, false, sizes)
	require.Error(t, err)
	require.Contains(t, err.Error(), "embedded engine artifact mismatch")

	err = validateEngineInfo(expectedABIVersion, validClassic, true, sizes)
	require.Error(t, err)
	require.Contains(t, err.Error(), "embedded engine artifact mismatch")

	// Engine kind/name inconsistency must fail closed.
	inconsistent := validClassic
	inconsistent.EngineName = EngineNameCSE
	require.ErrorContains(t, validateEngineInfo(expectedABIVersion, inconsistent, false, sizes), "artifact mismatch")

	// ABI and API mismatches must fail closed.
	require.ErrorContains(t, validateEngineInfo(4, validClassic, false, sizes), "ABI version mismatch")
	badABI := validClassic
	badABI.ABIVersion = 4
	require.ErrorContains(t, validateEngineInfo(expectedABIVersion, badABI, false, sizes), "ABI version mismatch")
	badAPI := validClassic
	badAPI.APIVersion = 99
	require.ErrorContains(t, validateEngineInfo(expectedABIVersion, badAPI, false, sizes), "API version mismatch")

	// Struct layout size mismatches must fail closed.
	badInfoSz := validClassic
	badInfoSz.InfoSize += 8
	require.ErrorContains(t, validateEngineInfo(expectedABIVersion, badInfoSz, false, sizes), "struct layout mismatch")
	badCtxSz := validClassic
	badCtxSz.CtxSize += 8
	require.ErrorContains(t, validateEngineInfo(expectedABIVersion, badCtxSz, false, sizes), "struct layout mismatch")
	badMetaSz := validClassic
	badMetaSz.SyncMetaSize += 8
	require.ErrorContains(t, validateEngineInfo(expectedABIVersion, badMetaSz, false, sizes), "struct layout mismatch")

	// Missing git hash or missing baseline capability must fail closed.
	noHash := validClassic
	noHash.EngineGitHash = "   "
	require.ErrorContains(t, validateEngineInfo(expectedABIVersion, noHash, false, sizes), "missing engine_git_hash")

	noBaseCap := validClassic
	noBaseCap.Capabilities = CapDirectGet | CapHealthFeedback
	require.ErrorContains(t, validateEngineInfo(expectedABIVersion, noBaseCap, false, sizes), "missing required baseline capabilities")
}

func TestCanUseFastCopRequestDynamicCapabilities(t *testing.T) {
	ctx := validFastContext()
	plainReq := &coprocessor.Request{Tp: 103}
	maxKeysReq := &coprocessor.Request{Tp: 103, MaxKeysRead: 16}

	// Missing CapFastCopSync disables fast Coprocessor completely.
	require.False(t, canUseFastCopRequestWithCaps(ctx, plainReq, CapFastSyncRead))

	// With CapFastCopSync but without CapCopMaxKeysRead, plain Coprocessor is
	// enabled while MaxKeysRead != 0 falls back cleanly.
	require.True(t, canUseFastCopRequestWithCaps(ctx, plainReq, CapFastSyncRead|CapFastCopSync))
	require.False(t, canUseFastCopRequestWithCaps(ctx, maxKeysReq, CapFastSyncRead|CapFastCopSync))

	if !kerneltype.IsCSE() {
		require.True(t, canUseFastCopRequestWithCaps(ctx, maxKeysReq, CapFastSyncRead|CapFastCopSync|CapCopMaxKeysRead))
	} else {
		require.False(t, canUseFastCopRequestWithCaps(ctx, maxKeysReq, CapFastSyncRead|CapFastCopSync|CapCopMaxKeysRead))
	}
}

func TestClassifyPrewriteSubmitRCAndUnwrapResultContract(t *testing.T) {
	// 1. Pre-submit rejections (`codePreSubmitError`, `codeBadRequest`) release token
	// via NoCallback and wrap with WrapLocalPreSubmitError (NOT ErrResultUndetermined).
	for _, rc := range []int32{codePreSubmitError, codeBadRequest} {
		var p calls.Pending
		tok, _ := p.Add()
		handled, waitPending, err := classifyPrewriteSubmitRC(&p, tok, rc, 0, "cluster mismatch", nil, nil)
		require.True(t, handled)
		require.False(t, waitPending)
		require.Error(t, err)
		_, isPreSubmit := tikv.UnwrapLocalPreSubmitError(err)
		require.True(t, isPreSubmit)
		require.False(t, tikverr.IsErrorUndetermined(err))
		require.Zero(t, p.AsyncInFlight())
		require.Zero(t, p.AbandonedCount())
	}

	// 2. Outer error without pre-submit proof (`codeError`) and explicit post-async_write
	// failure with no live callback (`codeUndetermined`) MUST release token via
	// NoCallback and return ErrResultUndetermined (NEVER WrapLocalPreSubmitError!).
	for _, rc := range []int32{codeError, codeUndetermined} {
		var p calls.Pending
		tok, _ := p.Add()
		handled, waitPending, err := classifyPrewriteSubmitRC(&p, tok, rc, 0, "panic after async_write", nil, nil)
		require.True(t, handled)
		require.False(t, waitPending)
		require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		require.True(t, tikverr.IsErrorUndetermined(err))
		_, isPreSubmit := tikv.UnwrapLocalPreSubmitError(err)
		require.False(t, isPreSubmit)
		require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
		require.Zero(t, p.AsyncInFlight())
		require.Zero(t, p.AbandonedCount())
	}

	// 3. `codeUndeterminedCallbackPending` MUST Abandon(token) (NOT NoCallback!)
	// and return ErrResultUndetermined; late callback or DrainAfterFence reclaims it.
	{
		var p calls.Pending
		tokLate, _ := p.Add()
		handled, waitPending, err := classifyPrewriteSubmitRC(&p, tokLate, codeUndeterminedCallbackPending, 0, "outer panic with live task", nil, nil)
		require.True(t, handled)
		require.False(t, waitPending)
		require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		_, isPreSubmit := tikv.UnwrapLocalPreSubmitError(err)
		require.False(t, isPreSubmit)
		require.Zero(t, p.Waiters())
		require.EqualValues(t, 1, p.AbandonedCount())
		require.EqualValues(t, 1, p.AsyncInFlight())
		// Late callback arrives -> Take drops response and decrements to 0.
		dispatchCompletion(&p, tokLate, codeUndetermined, []byte("late panic fallback"))
		require.Zero(t, p.AbandonedCount())
		require.Zero(t, p.AsyncInFlight())

		// Lost callback stays held until DrainAfterFence after stop.
		tokLost, _ := p.Add()
		_, _, err = classifyPrewriteSubmitRC(&p, tokLost, codeUndeterminedCallbackPending, 0, "lost callback", nil, nil)
		require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		require.EqualValues(t, 1, p.AbandonedCount())
		require.Equal(t, 1, p.DrainAfterFence())
		require.Zero(t, p.AbandonedCount())
		require.Zero(t, p.AsyncInFlight())
	}

	// 4. Unrecognized synchronous return code fails closed with ErrResultUndetermined
	// and Abandon(token).
	{
		var p calls.Pending
		tok, _ := p.Add()
		handled, waitPending, err := classifyPrewriteSubmitRC(&p, tok, 999, 0, "unknown", nil, nil)
		require.True(t, handled)
		require.False(t, waitPending)
		require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		_, isPreSubmit := tikv.UnwrapLocalPreSubmitError(err)
		require.False(t, isPreSubmit)
		require.EqualValues(t, 1, p.AbandonedCount())
		require.Equal(t, 1, p.DrainAfterFence())
		require.Zero(t, p.AsyncInFlight())
	}

	// 5. Zero commit_ts on both synchronous codeOK and async codePrewriteOK MUST
	// return ErrResultUndetermined.
	{
		var p calls.Pending
		tok, _ := p.Add()
		handled, _, err := classifyPrewriteSubmitRC(&p, tok, codeOK, 0, "", nil, nil)
		require.True(t, handled)
		require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		require.Zero(t, p.AsyncInFlight())

		var resp tikv.LocalDirectPrewriteResp
		handled, err = unwrapPrewriteResult(calls.Result{Code: codePrewriteOK, Meta: [8]uint64{0, 10}}, &resp)
		require.True(t, handled)
		require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
	}

	// 6. Async unwrapPrewriteResult on codeUndetermined, codeError, and unknown codes
	// MUST return ErrResultUndetermined and never fall back or mark pre-submit.
	for _, code := range []int32{codeError, codeUnavailable, codeUndetermined, codeUndeterminedCallbackPending, 777} {
		var resp tikv.LocalDirectPrewriteResp
		handled, err := unwrapPrewriteResult(calls.Result{Code: code, Data: []byte("post-submit failure")}, &resp)
		require.True(t, handled)
		require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
		_, isPreSubmit := tikv.UnwrapLocalPreSubmitError(err)
		require.False(t, isPreSubmit)
	}
}

type testPrewriteReqHookWrapper struct {
	*tikv.LocalDirectPrewriteReq
	fn func() error
}

func (w *testPrewriteReqHookWrapper) RunBeforeSubmit() error {
	if w == nil || w.fn == nil {
		return nil
	}
	return w.fn()
}

func TestRunPrewriteBeforeSubmitHook(t *testing.T) {
	// 1. Plain struct without RunBeforeSubmit passes when ctx is live and
	// wraps ctx.Err() as LocalPreSubmitError when canceled.
	baseReq := &tikv.LocalDirectPrewriteReq{}
	require.NoError(t, runPrewriteBeforeSubmitHook(context.Background(), baseReq))

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	err := runPrewriteBeforeSubmitHook(canceledCtx, baseReq)
	require.Error(t, err)
	preErr, ok := tikv.UnwrapLocalPreSubmitError(err)
	require.True(t, ok)
	require.ErrorIs(t, preErr, context.Canceled)

	// 2. RunBeforeSubmit error aborts pre-submit wrapped in LocalPreSubmitError.
	errThrottle := errors.New("rc wait throttled")
	err = runPrewriteBeforeSubmitHook(context.Background(), &testPrewriteReqHookWrapper{
		LocalDirectPrewriteReq: baseReq,
		fn: func() error {
			return errThrottle
		},
	})
	require.Error(t, err)
	preErr, ok = tikv.UnwrapLocalPreSubmitError(err)
	require.True(t, ok)
	require.ErrorIs(t, preErr, errThrottle)

	// 3. Context expiring during RunBeforeSubmit wait is caught before submit.
	waitCtx, waitCancel := context.WithCancel(context.Background())
	defer waitCancel()
	err = runPrewriteBeforeSubmitHook(waitCtx, &testPrewriteReqHookWrapper{
		LocalDirectPrewriteReq: baseReq,
		fn: func() error {
			waitCancel()
			return nil
		},
	})
	require.Error(t, err)
	preErr, ok = tikv.UnwrapLocalPreSubmitError(err)
	require.True(t, ok)
	require.ErrorIs(t, preErr, context.Canceled)

	// 4. Successful RunBeforeSubmit mutates priority and penalty fields in place.
	mutReq := &tikv.LocalDirectPrewriteReq{}
	require.NoError(t, runPrewriteBeforeSubmitHook(context.Background(), &testPrewriteReqHookWrapper{
		LocalDirectPrewriteReq: mutReq,
		fn: func() error {
			mutReq.OverridePriority = 16
			mutReq.PenaltyTotalCpuTimeMs = 12.5
			mutReq.PenaltyWriteBytes = 4096
			return nil
		},
	}))
	require.EqualValues(t, 16, mutReq.OverridePriority)
	require.InDelta(t, 12.5, mutReq.PenaltyTotalCpuTimeMs, 1e-9)
	require.InDelta(t, 4096.0, mutReq.PenaltyWriteBytes, 1e-9)
}
