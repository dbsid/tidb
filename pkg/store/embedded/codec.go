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
	"math"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
)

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
	resp coprocessor.Response
	det  kvrpcpb.ExecDetailsV2
	td   kvrpcpb.TimeDetail
	tdv2 kvrpcpb.TimeDetailV2
	sd   kvrpcpb.ScanDetailV2
	ruv2 kvrpcpb.RUV2
}

func canUseFastContext(c *kvrpcpb.Context) bool {
	if c == nil || c.Peer == nil || c.Peer.IsWitness || c.RegionEpoch == nil {
		return false
	}
	if c.ApiVersion != kvrpcpb.APIVersion_V1 {
		return false
	}
	if c.Keyspace != nil && c.GetKeyspaceId() != ^uint32(0) {
		return false
	}
	// Note: SourceStmt (connection_id / session_alias) and ResourceGroupTag are
	// attached by TiDB to every SQL RPC even when TopSQL is disabled. Fast sync
	// reads/locks do not consume them, and blocking lock waits or slow/deadline
	// Coprocessor calls fall back to async with the full Context intact. When
	// TopSQL is enabled, fall back so resource metering records local KV work.
	if c.ReplicaRead || c.StaleRead || c.IsRetryRequest ||
		c.DiskFullOpt != 0 || c.KeyspaceName != "" ||
		c.TraceContext != nil ||
		(len(c.ResourceGroupTag) != 0 && topsqlstate.TopSQLEnabled()) ||
		len(c.TraceId) != 0 || c.TraceControlFlags != 0 ||
		c.TxnProtocolVersion != 0 ||
		(c.ResourceControlContext != nil && c.ResourceControlContext.Penalty != nil) ||
		len(c.ResolvedLocks) > 4 || len(c.CommittedLocks) != 0 ||
		c.AppliedIndex != 0 ||
		c.TxnSource != 0 {
		return false
	}
	return true
}

func canUseFastCopRequest(reqCtx *kvrpcpb.Context, req *coprocessor.Request) bool {
	if req == nil || req.Tp != 103 ||
		len(req.Tasks) != 0 || len(req.VersionedRanges) != 0 || len(req.TableShardInfos) != 0 ||
		req.SchemaVer != 0 || req.IsTraceEnabled ||
		req.PagingSize > 0 || req.PagingSizeBytes > 0 || req.MaxKeysRead > 0 ||
		len(req.Ranges) > 512 || !canUseFastContext(reqCtx) {
		return false
	}
	return true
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
		kLenU32 := binary.LittleEndian.Uint32(raw[pos : pos+4])
		vLenU32 := binary.LittleEndian.Uint32(raw[pos+4 : pos+8])
		commitTs := binary.LittleEndian.Uint64(raw[pos+8 : pos+16])
		pos += 16
		if uint64(kLenU32) > uint64(len(raw)-pos) {
			return errors.Errorf("malformed embedded batch get response key at item %d", i)
		}
		kLen := int(kLenU32)
		pairs[i].Key = raw[pos : pos+kLen : pos+kLen]
		pos += kLen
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

func clampNonNegativeDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return d
}
