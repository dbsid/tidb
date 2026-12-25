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
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/store/embedded/calls"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/tikv"
)

// Result codes, engine identities, and capability bits of the C ABI, see tikv_embed.h.
const (
	expectedABIVersion = 5
	expectedAPIVersion = 1

	EngineKindUnknown     uint32 = 0
	EngineKindClassicTiKV uint32 = 1
	EngineKindCSE         uint32 = 2

	EngineNameClassicTiKV = "tikv"
	EngineNameCSE         = "cse"

	CapFastSyncRead       uint64 = 1 << 0
	CapFastCopSync        uint64 = 1 << 1
	CapDirectGet          uint64 = 1 << 2
	CapDirect1PCPrewrite  uint64 = 1 << 3
	CapHealthFeedback     uint64 = 1 << 4
	CapCopMaxKeysRead     uint64 = 1 << 5
	CapPrewritePhaseCodes uint64 = 1 << 6

	requiredBaselineCapabilities = CapFastSyncRead

	codeOK                          = 0
	codeUnavailable                 = 1
	codeBadRequest                  = 2
	codeError                       = 3
	codeTimeout                     = 4
	codeExited                      = 5
	codeAlreadyStarted              = 6
	codePending                     = 7
	codeWouldBlock                  = 8
	codeWriteConflict               = 9
	codePrewriteOK                  = 10
	codePreSubmitError              = 11
	codeUndetermined                = 12
	codeUndeterminedCallbackPending = 13
)

// EngineInfo describes the compile-time identity, ABI struct sizes, and
// capability bitmask reported by the linked libtikv_embed.a static library.
type EngineInfo struct {
	ABIVersion    uint32
	APIVersion    uint32
	EngineKind    uint32
	InfoSize      uint32
	CtxSize       uint32
	SyncMetaSize  uint32
	Capabilities  uint64
	EngineName    string
	EngineGitHash string
}

type abiLayoutSizes struct {
	InfoSize     uint32
	CtxSize      uint32
	SyncMetaSize uint32
}

func defaultFlavorCapabilities() uint64 {
	caps := CapFastSyncRead | CapFastCopSync | CapDirectGet | CapDirect1PCPrewrite | CapHealthFeedback
	if !kerneltype.IsCSE() {
		caps |= CapCopMaxKeysRead
	}
	return caps
}

func validateEngineInfo(compiledABI uint32, info EngineInfo, expectCSE bool, hostSizes abiLayoutSizes) error {
	if compiledABI != expectedABIVersion {
		return errors.Errorf("embedded engine ABI version mismatch: got %d, want %d", compiledABI, expectedABIVersion)
	}
	if info.ABIVersion != expectedABIVersion {
		return errors.Errorf("embedded engine info ABI version mismatch: got %d, want %d", info.ABIVersion, expectedABIVersion)
	}
	if info.APIVersion != expectedAPIVersion {
		return errors.Errorf("embedded engine API version mismatch: got %d, want %d", info.APIVersion, expectedAPIVersion)
	}
	if info.InfoSize != hostSizes.InfoSize || info.CtxSize != hostSizes.CtxSize || info.SyncMetaSize != hostSizes.SyncMetaSize {
		return errors.Errorf(
			"embedded engine C ABI struct layout mismatch: engine (info=%d, ctx=%d, sync_meta=%d) != Go host (info=%d, ctx=%d, sync_meta=%d)",
			info.InfoSize, info.CtxSize, info.SyncMetaSize,
			hostSizes.InfoSize, hostSizes.CtxSize, hostSizes.SyncMetaSize,
		)
	}
	wantKind := EngineKindClassicTiKV
	wantName := EngineNameClassicTiKV
	flavorDesc := "Classic TiKV (-tags tidbone without tidbone_cse)"
	if expectCSE {
		wantKind = EngineKindCSE
		wantName = EngineNameCSE
		flavorDesc = "CSE (-tags tidbone,tidbone_cse)"
	}
	if info.EngineKind != wantKind || info.EngineName != wantName {
		return errors.Errorf(
			"embedded engine artifact mismatch: Go binary built for %s expects engine %q (kind=%d), but linked static library is %q (kind=%d, git=%q)",
			flavorDesc, wantName, wantKind, info.EngineName, info.EngineKind, info.EngineGitHash,
		)
	}
	if strings.TrimSpace(info.EngineGitHash) == "" {
		return errors.New("embedded engine info missing engine_git_hash")
	}
	if missing := requiredBaselineCapabilities &^ info.Capabilities; missing != 0 {
		return errors.Errorf(
			"embedded engine %q missing required baseline capabilities: missing=0x%x, reported=0x%x",
			info.EngineName, missing, info.Capabilities,
		)
	}
	return nil
}

const (
	pessResEmpty              = 0
	pessResValue              = 1
	pessResExistence          = 2
	pessResLockedWithConflict = 3
)

type fastGetRespBundle struct {
	resp kvrpcpb.GetResponse
	det  kvrpcpb.ExecDetailsV2
	td   kvrpcpb.TimeDetail
	tdv2 kvrpcpb.TimeDetailV2
	sd   kvrpcpb.ScanDetailV2
	ruv2 kvrpcpb.RUV2
}

type fastBatchGetRespBundle struct {
	resp  kvrpcpb.BatchGetResponse
	det   kvrpcpb.ExecDetailsV2
	td    kvrpcpb.TimeDetail
	tdv2  kvrpcpb.TimeDetailV2
	sd    kvrpcpb.ScanDetailV2
	ruv2  kvrpcpb.RUV2
	pairs [16]kvrpcpb.KvPair
	ptrs  [16]*kvrpcpb.KvPair
}

type fastPessLockRespBundle struct {
	resp        kvrpcpb.PessimisticLockResponse
	det         kvrpcpb.ExecDetailsV2
	td          kvrpcpb.TimeDetail
	tdv2        kvrpcpb.TimeDetailV2
	sd          kvrpcpb.ScanDetailV2
	wd          kvrpcpb.WriteDetail
	keyRes      kvrpcpb.PessimisticLockKeyResult
	keyResSlice [1]*kvrpcpb.PessimisticLockKeyResult
	vals        [1][]byte
	notFounds   [1]bool
}

type fastPessLockBatchRespBundle struct {
	resp        kvrpcpb.PessimisticLockResponse
	det         kvrpcpb.ExecDetailsV2
	td          kvrpcpb.TimeDetail
	tdv2        kvrpcpb.TimeDetailV2
	sd          kvrpcpb.ScanDetailV2
	wd          kvrpcpb.WriteDetail
	keyRes      [16]kvrpcpb.PessimisticLockKeyResult
	keyResSlice [16]*kvrpcpb.PessimisticLockKeyResult
	vals        [16][]byte
	notFounds   [16]bool
}

type fastCopRespBundle struct {
	resp     coprocessor.Response
	copRange coprocessor.KeyRange
	det      kvrpcpb.ExecDetailsV2
	td       kvrpcpb.TimeDetail
	tdv2     kvrpcpb.TimeDetailV2
	sd       kvrpcpb.ScanDetailV2
	ruv2     kvrpcpb.RUV2
}

func canUseFastContext(c *kvrpcpb.Context) bool {
	if c == nil || c.Peer == nil || c.Peer.IsWitness || c.RegionEpoch == nil {
		return false
	}
	if c.ApiVersion != kvrpcpb.APIVersion_V1 && c.ApiVersion != kvrpcpb.APIVersion_V2 {
		return false
	}
	if c.Keyspace != nil {
		if _, ok := c.Keyspace.(*kvrpcpb.Context_KeyspaceId); !ok {
			return false
		}
	}
	// Note: SourceStmt (connection_id / session_alias) and ResourceGroupTag are
	// attached by TiDB to every SQL RPC even when TopSQL is disabled, and
	// codecV2 populates KeyspaceName alongside KeyspaceId on API V2 requests.
	// Fast sync reads/locks/coprocessor calls do not consume SourceStmt or
	// KeyspaceName, and blocking lock waits or slow/deadline Coprocessor calls
	// fall back to async with the full Context intact. When TopSQL is enabled,
	// fall back so resource metering records local KV work.
	if c.ReplicaRead || c.StaleRead || c.IsRetryRequest ||
		c.DiskFullOpt != 0 ||
		c.TraceContext != nil ||
		(len(c.ResourceGroupTag) != 0 && topsqlstate.TopSQLEnabled()) ||
		len(c.TraceId) != 0 || c.TraceControlFlags != 0 ||
		c.TxnProtocolVersion != 0 ||
		len(c.ResolvedLocks) > 4 || len(c.CommittedLocks) != 0 ||
		c.AppliedIndex != 0 ||
		c.TxnSource != 0 {
		return false
	}
	return true
}

func canUseFastCopRequest(reqCtx *kvrpcpb.Context, req *coprocessor.Request) bool {
	return canUseFastCopRequestWithCaps(reqCtx, req, defaultFlavorCapabilities())
}

func canUseFastCopRequestWithCaps(reqCtx *kvrpcpb.Context, req *coprocessor.Request, caps uint64) bool {
	// Note: TiDB populates SchemaVer (from InfoSchema.SchemaMetaVersion()),
	// ConnectionId, and ConnectionAlias on every SQL Coprocessor request, while
	// TiKV ignores SchemaVer (only schema-ful TiFlash consumes it). Allow
	// non-zero SchemaVer here so real SQL TableReader/IndexReader queries take
	// the synchronous fast path.
	// Engines without CapCopMaxKeysRead (such as CSE, where tikv_embed_cop_sync
	// returns TIKV_EMBED_WOULD_BLOCK for max_keys_read > 0) send such requests
	// straight to the async path instead of paying for a wasted FFI round-trip.
	if caps&CapFastCopSync == 0 {
		return false
	}
	if req == nil || req.Tp != 103 ||
		len(req.Tasks) != 0 || len(req.VersionedRanges) != 0 || len(req.TableShardInfos) != 0 ||
		req.IsTraceEnabled || (req.MaxKeysRead != 0 && (caps&CapCopMaxKeysRead == 0 || kerneltype.IsCSE())) ||
		len(req.Ranges) > 512 || !canUseFastContext(reqCtx) {
		return false
	}
	return true
}

// decodeFastCopPayload decodes the payload returned by tikv_embed_cop_sync into
// b, slicing any trailing paged KeyRange ([data][range.start][range.end]) with
// capped capacities and accounting only resp.Data bytes toward RUV2.
func decodeFastCopPayload(raw []byte, hasRange bool, startLen, endLen uint32, b *fastCopRespBundle) error {
	if !hasRange {
		if startLen != 0 || endLen != 0 {
			return errors.Errorf(
				"malformed embedded cop response: unexpected range lengths (%d, %d) without has_cop_range",
				startLen, endLen,
			)
		}
		b.resp.Data = raw
		b.resp.Range = nil
		b.ruv2.CoprocessorResponseBytes = uint64(len(raw))
		return nil
	}
	rangeBytes := uint64(startLen) + uint64(endLen)
	if rangeBytes > uint64(len(raw)) {
		return errors.Errorf(
			"malformed embedded cop response range (start_len=%d, end_len=%d, total_len=%d)",
			startLen, endLen, len(raw),
		)
	}
	sLen := int(startLen)
	eLen := int(endLen)
	dataLen := len(raw) - sLen - eLen
	if dataLen > 0 {
		b.resp.Data = raw[:dataLen:dataLen]
	} else {
		b.resp.Data = nil
	}
	startKey := []byte{}
	if sLen > 0 {
		startKey = raw[dataLen : dataLen+sLen : dataLen+sLen]
	}
	endKey := []byte{}
	if eLen > 0 {
		endKey = raw[dataLen+sLen : len(raw) : len(raw)]
	}
	b.copRange = coprocessor.KeyRange{Start: startKey, End: endKey}
	b.resp.Range = &b.copRange
	b.ruv2.CoprocessorResponseBytes = uint64(dataLen)
	return nil
}

// effectiveCallDeadline returns the earlier of now+timeout (when timeout > 0)
// and ctx.Deadline(), and reports whether that deadline has already expired.
func effectiveCallDeadline(ctx context.Context, timeout time.Duration, now time.Time) (deadline time.Time, hasDeadline bool, expired bool) {
	if timeout < 0 {
		return now, true, true
	}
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
	if hasDeadline && !deadline.After(now) {
		return deadline, true, true
	}
	return deadline, hasDeadline, false
}

// effectiveMaxExecutionDurationMs clamps baseMs to the remaining deadline on
// ctx. When ctx's deadline has already expired, ok is false.
func effectiveMaxExecutionDurationMs(ctx context.Context, baseMs uint64) (ms uint64, ok bool) {
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		return baseMs, true
	}
	rem := time.Until(deadline)
	if rem <= 0 {
		return 0, false
	}
	remMs := uint64(rem.Milliseconds())
	if remMs == 0 {
		remMs = 1
	}
	if baseMs == 0 || remMs < baseMs {
		return remMs, true
	}
	return baseMs, true
}

func packBatchGetKeys(keys [][]byte, scratch []byte) ([]byte, bool) {
	total := 0
	for _, k := range keys {
		if len(k) > math.MaxUint32 || total > math.MaxInt-4-len(k) {
			return nil, false
		}
		total += 4 + len(k)
	}
	var out []byte
	if total <= len(scratch) {
		out = scratch[:total]
	} else {
		out = make([]byte, total)
	}
	off := 0
	for _, k := range keys {
		binary.LittleEndian.PutUint32(out[off:off+4], uint32(len(k)))
		off += 4
		copy(out[off:off+len(k)], k)
		off += len(k)
	}
	return out, true
}

func decodeBatchGetPairs(raw []byte, b *fastBatchGetRespBundle) error {
	if len(raw) < 4 {
		return errors.Errorf("malformed embedded batch get response (len=%d)", len(raw))
	}
	pairCntU32 := binary.LittleEndian.Uint32(raw[:4])
	maxPairs := uint64(len(raw)-4) / 16
	if uint64(pairCntU32) > maxPairs {
		return errors.Errorf("malformed embedded batch get response (pair_count=%d, len=%d)", pairCntU32, len(raw))
	}
	pairCnt := int(pairCntU32)
	if pairCnt == 0 {
		if len(raw) != 4 {
			return errors.Errorf("malformed embedded batch get response: trailing bytes (len=%d)", len(raw))
		}
		return nil
	}
	var (
		pairs []kvrpcpb.KvPair
		ptrs  []*kvrpcpb.KvPair
	)
	if pairCnt <= len(b.pairs) {
		pairs = b.pairs[:pairCnt]
		ptrs = b.ptrs[:pairCnt]
	} else {
		pairs = make([]kvrpcpb.KvPair, pairCnt)
		ptrs = make([]*kvrpcpb.KvPair, pairCnt)
	}
	pos := 4
	for i := 0; i < pairCnt; i++ {
		if len(raw)-pos < 16 {
			return errors.Errorf("malformed embedded batch get response at item %d", i)
		}
		keyLenU32 := binary.LittleEndian.Uint32(raw[pos : pos+4])
		vLenU32 := binary.LittleEndian.Uint32(raw[pos+4 : pos+8])
		commitTs := binary.LittleEndian.Uint64(raw[pos+8 : pos+16])
		pos += 16
		if uint64(keyLenU32) > uint64(len(raw)-pos) {
			return errors.Errorf("malformed embedded batch get response key at item %d", i)
		}
		keyLen := int(keyLenU32)
		pairs[i].Key = raw[pos : pos+keyLen : pos+keyLen]
		pos += keyLen
		if uint64(vLenU32) > uint64(len(raw)-pos) {
			return errors.Errorf("malformed embedded batch get response value at item %d", i)
		}
		vLen := int(vLenU32)
		pairs[i].Value = raw[pos : pos+vLen : pos+vLen]
		pos += vLen
		pairs[i].CommitTs = commitTs
		ptrs[i] = &pairs[i]
	}
	if pos != len(raw) {
		return errors.Errorf("malformed embedded batch get response: trailing bytes (%d != %d)", pos, len(raw))
	}
	b.resp.Pairs = ptrs
	return nil
}

func packPessLockMutations(mutations []*kvrpcpb.Mutation, scratch []byte) ([]byte, bool) {
	total := 0
	for _, m := range mutations {
		if m == nil || m.Op != kvrpcpb.Op_PessimisticLock {
			return nil, false
		}
		if len(m.Key) > math.MaxUint32 || total > math.MaxInt-5-len(m.Key) {
			return nil, false
		}
		total += 5 + len(m.Key)
	}
	var out []byte
	if total <= len(scratch) {
		out = scratch[:total]
	} else {
		out = make([]byte, total)
	}
	off := 0
	for _, m := range mutations {
		binary.LittleEndian.PutUint32(out[off:off+4], uint32(len(m.Key)))
		if m.Assertion == kvrpcpb.Assertion_NotExist {
			out[off+4] = 1
		} else {
			out[off+4] = 0
		}
		off += 5
		copy(out[off:off+len(m.Key)], m.Key)
		off += len(m.Key)
	}
	return out, true
}

func decodePessLockBatch(raw []byte, expectedMutations int, wakeUpMode kvrpcpb.PessimisticLockWakeUpMode, b *fastPessLockBatchRespBundle) error {
	if len(raw) < 4 {
		return errors.Errorf("malformed embedded pessimistic lock batch response (len=%d)", len(raw))
	}
	resCntU32 := binary.LittleEndian.Uint32(raw[:4])
	maxItems := uint64(len(raw)-4) / 14
	if uint64(resCntU32) > maxItems {
		return errors.Errorf("malformed embedded pessimistic lock batch response (count=%d, len=%d)", resCntU32, len(raw))
	}
	resCnt := int(resCntU32)
	if resCnt != expectedMutations {
		return errors.Errorf("malformed embedded pessimistic lock batch response: result count %d != mutations %d", resCnt, expectedMutations)
	}
	if resCnt == 0 {
		if len(raw) != 4 {
			return errors.Errorf("malformed embedded pessimistic lock batch response: trailing bytes (len=%d)", len(raw))
		}
		return nil
	}
	if wakeUpMode == kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock {
		var (
			items []kvrpcpb.PessimisticLockKeyResult
			ptrs  []*kvrpcpb.PessimisticLockKeyResult
		)
		if resCnt <= len(b.keyRes) {
			items = b.keyRes[:resCnt]
			ptrs = b.keyResSlice[:resCnt]
		} else {
			items = make([]kvrpcpb.PessimisticLockKeyResult, resCnt)
			ptrs = make([]*kvrpcpb.PessimisticLockKeyResult, resCnt)
		}
		pos := 4
		for i := 0; i < resCnt; i++ {
			if len(raw)-pos < 14 {
				return errors.Errorf("malformed embedded pessimistic lock batch response at item %d", i)
			}
			rtype := raw[pos]
			flags := raw[pos+1]
			vLenU32 := binary.LittleEndian.Uint32(raw[pos+2 : pos+6])
			conflictTs := binary.LittleEndian.Uint64(raw[pos+6 : pos+14])
			pos += 14
			if uint64(vLenU32) > uint64(len(raw)-pos) {
				return errors.Errorf("malformed embedded pessimistic lock batch response value at item %d", i)
			}
			vLen := int(vLenU32)
			var val []byte
			if vLen > 0 {
				val = raw[pos : pos+vLen : pos+vLen]
			} else if (rtype == pessResValue || rtype == pessResLockedWithConflict) && (flags&2) == 0 {
				val = []byte{}
			}
			pos += vLen
			switch rtype {
			case pessResEmpty:
				items[i].Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
			case pessResValue:
				items[i].Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
				items[i].Existence = (flags & 1) != 0
				items[i].Value = val
			case pessResExistence:
				items[i].Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
				items[i].Existence = (flags & 1) != 0
			case pessResLockedWithConflict:
				items[i].Type = kvrpcpb.PessimisticLockKeyResultType_LockResultLockedWithConflict
				items[i].Existence = (flags & 1) != 0
				items[i].Value = val
				items[i].LockedWithConflictTs = conflictTs
			default:
				return errors.Errorf("malformed embedded pessimistic lock batch response: unknown result type %d at item %d", rtype, i)
			}
			ptrs[i] = &items[i]
		}
		if pos != len(raw) {
			return errors.Errorf("malformed embedded pessimistic lock batch response: trailing bytes (%d != %d)", pos, len(raw))
		}
		b.resp.Results = ptrs
		return nil
	}

	var (
		vals      [][]byte
		notFounds []bool
		hasValues bool
		hasNF     bool
	)
	if resCnt <= len(b.vals) {
		vals = b.vals[:resCnt]
		notFounds = b.notFounds[:resCnt]
	} else {
		vals = make([][]byte, resCnt)
		notFounds = make([]bool, resCnt)
	}
	pos := 4
	for i := 0; i < resCnt; i++ {
		if len(raw)-pos < 14 {
			return errors.Errorf("malformed embedded pessimistic lock batch response at item %d", i)
		}
		rtype := raw[pos]
		flags := raw[pos+1]
		vLenU32 := binary.LittleEndian.Uint32(raw[pos+2 : pos+6])
		pos += 14
		if uint64(vLenU32) > uint64(len(raw)-pos) {
			return errors.Errorf("malformed embedded pessimistic lock batch response value at item %d", i)
		}
		vLen := int(vLenU32)
		var val []byte
		if vLen > 0 {
			val = raw[pos : pos+vLen : pos+vLen]
		} else if rtype == pessResValue && (flags&2) == 0 {
			val = []byte{}
		}
		pos += vLen
		switch rtype {
		case pessResEmpty:
		case pessResExistence:
			hasNF = true
			notFounds[i] = (flags & 1) == 0
		case pessResValue:
			hasValues = true
			hasNF = true
			vals[i] = val
			notFounds[i] = (flags & 2) != 0
		default:
			return errors.Errorf("malformed embedded pessimistic lock batch response: unexpected result type %d at item %d", rtype, i)
		}
	}
	if pos != len(raw) {
		return errors.Errorf("malformed embedded pessimistic lock batch response: trailing bytes (%d != %d)", pos, len(raw))
	}
	if hasValues {
		b.resp.Values = vals
	}
	if hasNF {
		b.resp.NotFounds = notFounds
	}
	return nil
}

func packCopRanges(ranges []*coprocessor.KeyRange, scratch []byte) ([]byte, bool) {
	total := 0
	for _, r := range ranges {
		if r == nil || len(r.Start) > math.MaxUint32 || len(r.End) > math.MaxUint32 {
			return nil, false
		}
		if total > math.MaxInt-8-len(r.Start) || total+8+len(r.Start) > math.MaxInt-len(r.End) {
			return nil, false
		}
		total += 8 + len(r.Start) + len(r.End)
	}
	var out []byte
	if total <= len(scratch) {
		out = scratch[:total]
	} else {
		out = make([]byte, total)
	}
	off := 0
	for _, r := range ranges {
		binary.LittleEndian.PutUint32(out[off:off+4], uint32(len(r.Start)))
		binary.LittleEndian.PutUint32(out[off+4:off+8], uint32(len(r.End)))
		off += 8
		copy(out[off:off+len(r.Start)], r.Start)
		off += len(r.Start)
		copy(out[off:off+len(r.End)], r.End)
		off += len(r.End)
	}
	return out, true
}

func packDirectPrewriteMutations(mutations []tikv.LocalDirectPrewriteMutation, scratch []byte) ([]byte, bool) {
	total := 0
	for i := range mutations {
		m := &mutations[i]
		switch kvrpcpb.Op(m.Op) {
		case kvrpcpb.Op_Put, kvrpcpb.Op_Del, kvrpcpb.Op_Lock, kvrpcpb.Op_Insert, kvrpcpb.Op_CheckNotExists:
		default:
			return nil, false
		}
		if len(m.Key) > math.MaxUint32 || len(m.Value) > math.MaxUint32 {
			return nil, false
		}
		if total > math.MaxInt-16-len(m.Key) || total+16+len(m.Key) > math.MaxInt-len(m.Value) {
			return nil, false
		}
		total += 16 + len(m.Key) + len(m.Value)
	}
	var out []byte
	if total <= len(scratch) {
		out = scratch[:total]
	} else {
		out = make([]byte, total)
	}
	off := 0
	for i := range mutations {
		m := &mutations[i]
		binary.LittleEndian.PutUint32(out[off:off+4], uint32(m.Op))
		binary.LittleEndian.PutUint32(out[off+4:off+8], uint32(m.Assertion))
		binary.LittleEndian.PutUint32(out[off+8:off+12], uint32(len(m.Key)))
		binary.LittleEndian.PutUint32(out[off+12:off+16], uint32(len(m.Value)))
		off += 16
		copy(out[off:off+len(m.Key)], m.Key)
		off += len(m.Key)
		copy(out[off:off+len(m.Value)], m.Value)
		off += len(m.Value)
	}
	return out, true
}

func decodePrewriteWriteConflictDirect(raw []byte, resp *tikv.LocalDirectPrewriteResp) error {
	if len(raw) < 36 {
		return errors.Errorf("malformed embedded prewrite conflict response (len=%d)", len(raw))
	}
	startTS := binary.LittleEndian.Uint64(raw[0:8])
	conflictTS := binary.LittleEndian.Uint64(raw[8:16])
	conflictCommitTS := binary.LittleEndian.Uint64(raw[16:24])
	reason := int32(binary.LittleEndian.Uint32(raw[24:28]))
	keyLenU32 := binary.LittleEndian.Uint32(raw[28:32])
	pLenU32 := binary.LittleEndian.Uint32(raw[32:36])
	pos := 36
	if uint64(keyLenU32) > uint64(len(raw)-pos) {
		return errors.Errorf("malformed embedded prewrite conflict key (len=%d)", len(raw))
	}
	keyLen := int(keyLenU32)
	key := make([]byte, keyLen)
	copy(key, raw[pos:pos+keyLen])
	pos += keyLen
	if uint64(pLenU32) > uint64(len(raw)-pos) {
		return errors.Errorf("malformed embedded prewrite conflict primary (len=%d)", len(raw))
	}
	pLen := int(pLenU32)
	primary := make([]byte, pLen)
	copy(primary, raw[pos:pos+pLen])
	pos += pLen
	if pos != len(raw) {
		return errors.Errorf("malformed embedded prewrite conflict trailing bytes (%d != %d)", pos, len(raw))
	}
	resp.HasConflict = true
	resp.ConflictStartTS = startTS
	resp.ConflictTS = conflictTS
	resp.ConflictCommitTS = conflictCommitTS
	resp.ConflictReason = reason
	resp.ConflictKey = key
	resp.ConflictPrimary = primary
	return nil
}

// durationMillis converts d to milliseconds, clamping non-positive values to 0
// and rounding positive sub-millisecond durations up to 1ms so callers do not
// observe an accidental 0ms immediate timeout.
func durationMillis(d time.Duration) uint64 {
	if d <= 0 {
		return 0
	}
	ms := d.Milliseconds()
	if ms == 0 {
		return 1
	}
	return uint64(ms)
}

// dispatchCompletion delivers one async completion to the waiting caller in p.
// payload is borrowed and must not be retained after dispatchCompletion returns.
func dispatchCompletion(p *calls.Pending, token uint64, code int32, payload []byte) {
	if p == nil {
		return
	}
	ch := p.Take(token)
	if ch == nil {
		return
	}
	if code == codePrewriteOK {
		if len(payload) != 64 {
			ch <- calls.Result{
				Code: codeError,
				Data: []byte(fmt.Sprintf("embedded: malformed prewrite ok payload len=%d", len(payload))),
			}
			return
		}
		var meta [8]uint64
		for i := 0; i < 8; i++ {
			meta[i] = binary.LittleEndian.Uint64(payload[i*8 : i*8+8])
		}
		ch <- calls.Result{Code: code, Meta: meta}
		return
	}
	var data []byte
	if len(payload) > 0 {
		data = make([]byte, len(payload))
		copy(data, payload)
	}
	ch <- calls.Result{Code: code, Data: data}
}

func undeterminedPrewriteErrorf(format string, args ...any) error {
	msg := fmt.Sprintf(format, args...)
	return fmt.Errorf("%s: %w", msg, tikverr.ErrResultUndetermined)
}

// classifyPrewriteSubmitRC enforces the P1-I 1PC commit result & callback
// ownership contract for synchronous return codes from tikv_embed_prewrite_submit.
func classifyPrewriteSubmitRC(
	p *calls.Pending,
	token uint64,
	rc int32,
	commitTS uint64,
	errMsg string,
	decodeConflict func() error,
	fillOK func(),
) (handled bool, waitPending bool, err error) {
	switch rc {
	case codePending:
		return false, true, nil
	case codeOK:
		p.NoCallback(token)
		if commitTS == 0 {
			return true, false, undeterminedPrewriteErrorf("embedded TiKV sync prewrite returned zero commit_ts")
		}
		if fillOK != nil {
			fillOK()
		}
		return true, false, nil
	case codeWriteConflict:
		p.NoCallback(token)
		if decodeConflict != nil {
			if decErr := decodeConflict(); decErr != nil {
				return true, false, undeterminedPrewriteErrorf("embedded TiKV malformed prewrite conflict: %v", decErr)
			}
		}
		return true, false, nil
	case codeWouldBlock:
		p.NoCallback(token)
		return false, false, nil
	case codeUnavailable:
		p.NoCallback(token)
		return true, false, tikv.ErrLocalStoreUnavailable
	case codePreSubmitError, codeBadRequest:
		p.NoCallback(token)
		return true, false, tikv.WrapLocalPreSubmitError(
			errors.Errorf("embedded TiKV pre-submit rejection (code %d): %s", int(rc), errMsg),
		)
	case codeError, codeUndetermined:
		// Legacy outer error without pre-submit proof (`codeError`) or explicit
		// post-async_write failure with no live callback (`codeUndetermined`):
		// no callback will fire, and commit status is undetermined.
		p.NoCallback(token)
		return true, false, undeterminedPrewriteErrorf(
			"embedded TiKV 1PC prewrite outcome undetermined (code %d): %s",
			int(rc), errMsg,
		)
	case codeUndeterminedCallbackPending:
		// A background task may still invoke the completion callback for `token`.
		// Abandon (do NOT NoCallback) so `token` stays tracked until Take or
		// post-stop DrainAfterFence.
		p.Abandon(token)
		return true, false, undeterminedPrewriteErrorf(
			"embedded TiKV 1PC prewrite outcome undetermined with callback pending (code %d): %s",
			int(rc), errMsg,
		)
	default:
		// Fail closed on any unrecognized return code: never mark pre-submit, and
		// use Abandon so a newer-ABI code with a pending callback cannot corrupt
		// token state (reclaimed cleanly by DrainAfterFence on Stop).
		p.Abandon(token)
		return true, false, undeterminedPrewriteErrorf(
			"embedded TiKV returned unrecognized prewrite code %d: %s",
			int(rc), errMsg,
		)
	}
}

func unwrapPrewriteResult(r calls.Result, resp *tikv.LocalDirectPrewriteResp) (bool, error) {
	switch r.Code {
	case codePrewriteOK:
		if r.Meta[0] == 0 {
			return true, undeterminedPrewriteErrorf("embedded TiKV async prewrite returned zero commit_ts")
		}
		*resp = tikv.LocalDirectPrewriteResp{
			OnePcCommitTS:         r.Meta[0],
			TotalRPCWallTimeNs:    r.Meta[1],
			ProcessWallTimeNs:     r.Meta[2],
			WaitWallTimeNs:        r.Meta[3],
			GetSnapshotNanos:      r.Meta[4],
			TotalVersions:         r.Meta[5],
			ProcessedVersions:     r.Meta[6],
			ProcessedVersionsSize: r.Meta[7],
		}
		return true, nil
	case codeWouldBlock:
		// Guaranteed-uncommitted pre-apply Raft/region rejection
		// (`WriteEvent::RejectedBeforeAppend`): zero MVCC writes can commit on any
		// replica, so safely fall back (`handled = false`).
		return false, nil
	case codeError, codeUnavailable, codeUndetermined, codeUndeterminedCallbackPending:
		return true, undeterminedPrewriteErrorf(
			"embedded TiKV async prewrite failed after proposal (code %d): %s",
			int(r.Code), r.Data,
		)
	default:
		return true, undeterminedPrewriteErrorf(
			"embedded TiKV returned unrecognized async prewrite code %d: %s",
			int(r.Code), r.Data,
		)
	}
}

// runPrewriteBeforeSubmitHook invokes req.RunBeforeSubmit() when available
// (client-go deferred direct-prewrite RC precharge hook) and re-checks ctx
// cancellation/deadline before local FFI submission, wrapping any failure as a
// guaranteed-uncommitted LocalPreSubmitError.
func runPrewriteBeforeSubmitHook(ctx context.Context, req any) error {
	if hook, ok := req.(interface{ RunBeforeSubmit() error }); ok {
		if err := hook.RunBeforeSubmit(); err != nil {
			return tikv.WrapLocalPreSubmitError(err)
		}
	}
	if err := ctx.Err(); err != nil {
		return tikv.WrapLocalPreSubmitError(errors.WithStack(err))
	}
	return nil
}
