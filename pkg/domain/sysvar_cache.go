// Copyright 2021 PingCAP, Inc.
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

package domain

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/syncutil"
	"go.uber.org/zap"
)

// The sysvar cache replaces the GlobalVariableCache.
// It is an improvement because it operates similar to privilege cache:
// - it caches for 30s instead of 2s
// - the cache is invalidated on update
// - an etcd notification is sent to other tidb servers.

// sysVarCache represents the cache of system variables broken up into session and global scope.
type sysVarCache struct {
	syncutil.RWMutex // protects global and session maps
	global           map[string]string
	session          map[string]string
	rebuildLock      syncutil.Mutex // protects concurrent rebuild
}

var (
	embeddedSysVarReloadBetweenReadsHook    atomic.Pointer[func()]
	embeddedSysVarBeforeHealRejectedHook    atomic.Pointer[func()]
	embeddedMemLimitSkipBindCommitTSForTest atomic.Bool
)

// SetEmbeddedMemLimitSkipBindCommitTSForTest disables post-commit immediate
// CommitTS binding in tests so the unbound crash window can be exercised
// deterministically. It returns a restore function.
func SetEmbeddedMemLimitSkipBindCommitTSForTest(skip bool) func() {
	old := embeddedMemLimitSkipBindCommitTSForTest.Swap(skip)
	return func() {
		embeddedMemLimitSkipBindCommitTSForTest.Store(old)
	}
}

// SetEmbeddedSysVarReloadBetweenReadsHookForTest installs a test-only callback
// invoked during ordinary embedded sysvar cache reloads strictly between reading
// mysql.global_variables and reading mysql.tidb inside the single-snapshot read
// transaction. It returns a restore function.
func SetEmbeddedSysVarReloadBetweenReadsHookForTest(fn func()) func() {
	var old *func()
	if fn == nil {
		old = embeddedSysVarReloadBetweenReadsHook.Swap(nil)
	} else {
		old = embeddedSysVarReloadBetweenReadsHook.Swap(&fn)
	}
	return func() {
		embeddedSysVarReloadBetweenReadsHook.Store(old)
	}
}

// SetEmbeddedSysVarBeforeHealRejectedHookForTest installs a test-only callback
// invoked during ordinary embedded sysvar cache reloads right after the
// single-snapshot read observes a rejected pending tip and strictly before
// healRejectedEmbeddedMemoryLimit opens its pessimistic healing transaction.
// It returns a restore function.
func SetEmbeddedSysVarBeforeHealRejectedHookForTest(fn func()) func() {
	var old *func()
	if fn == nil {
		old = embeddedSysVarBeforeHealRejectedHook.Swap(nil)
	} else {
		old = embeddedSysVarBeforeHealRejectedHook.Swap(&fn)
	}
	return func() {
		embeddedSysVarBeforeHealRejectedHook.Store(old)
	}
}

// EncodeSystemTableVarRowKey encodes the KV record key for a system table
// (mysql.tidb or mysql.global_variables) row keyed by VARIABLE_NAME on both
// clustered (CommonHandle) and non-clustered (_tidb_rowid) table layouts.
func EncodeSystemTableVarRowKey(
	sctx sessionctx.Context,
	tblInfo *model.TableInfo,
	varName string,
	rowID int64,
) (kv.Key, error) {
	if tblInfo == nil {
		return nil, fmt.Errorf("missing system table metadata for %s", varName)
	}
	if tblInfo.IsCommonHandle {
		pkIdx := tblInfo.GetPrimaryKey()
		if pkIdx == nil || len(pkIdx.Columns) != 1 {
			return nil, fmt.Errorf("unexpected clustered primary key on mysql.%s", tblInfo.Name.O)
		}
		pkCol := tblInfo.Columns[pkIdx.Columns[0].Offset]
		var dt types.Datum
		dt.SetString(varName, pkCol.GetCollate())
		dts := []types.Datum{dt}
		tablecodec.TruncateIndexValues(tblInfo, pkIdx, dts)
		handleBytes, err := codec.EncodeKey(sctx.GetSessionVars().StmtCtx.TimeZone(), nil, dts...)
		if err != nil {
			return nil, err
		}
		h, err := kv.NewCommonHandle(handleBytes)
		if err != nil {
			return nil, err
		}
		return tablecodec.EncodeRowKeyWithHandle(tblInfo.ID, h), nil
	}
	return tablecodec.EncodeRowKeyWithHandle(tblInfo.ID, kv.IntHandle(rowID)), nil
}

// EncodeEmbeddedMemoryLimitStateRowKey encodes the KV record key for the
// mysql.tidb EmbeddedMemoryLimitStateKey row on both clustered (CommonHandle)
// and non-clustered (_tidb_rowid) table layouts.
func EncodeEmbeddedMemoryLimitStateRowKey(
	sctx sessionctx.Context,
	tblInfo *model.TableInfo,
	rowID int64,
) (kv.Key, error) {
	return EncodeSystemTableVarRowKey(sctx, tblInfo, memory.EmbeddedMemoryLimitStateKey, rowID)
}

func (do *Domain) safeInfoSchema() infoschema.InfoSchema {
	if do == nil || do.infoCache == nil {
		return nil
	}
	return do.infoCache.GetLatest()
}

// LookupSystemTableInfo looks up tableName in the mysql system database using
// sctx's active InfoSchema (falling back to fallbackIS) and wraps any lookup
// error with clear context instead of swallowing it.
func LookupSystemTableInfo(
	ctx context.Context,
	sctx sessionctx.Context,
	fallbackIS infoschema.InfoSchema,
	tableName string,
	stage string,
) (*model.TableInfo, error) {
	var is infoschema.InfoSchema
	if sctx != nil {
		if ctxIS, ok := sctx.GetInfoSchema().(infoschema.InfoSchema); ok && ctxIS != nil {
			is = ctxIS
		}
	}
	if is == nil {
		is = fallbackIS
	}
	if is == nil {
		return nil, fmt.Errorf("missing infoschema while looking up mysql.%s (%s)", tableName, stage)
	}
	tbl, err := is.TableByName(ctx, ast.NewCIStr(mysql.SystemDB), ast.NewCIStr(tableName))
	if err != nil {
		return nil, fmt.Errorf("lookup mysql.%s metadata (%s): %w", tableName, stage, err)
	}
	if tbl == nil || tbl.Meta() == nil {
		return nil, fmt.Errorf("missing mysql.%s table metadata (%s)", tableName, stage)
	}
	return tbl.Meta(), nil
}

// LockGlobalVariablesRowForUpdate acquires a pessimistic FOR UPDATE lock on the
// mysql.global_variables row for varName inside the caller's active transaction,
// verifies that mysql.global_variables was not physically replaced before the
// lock took effect (re-locking against the updated table metadata if swapped),
// and returns the authoritative live row state, encoded record key, and
// physical table ID. InfoSchema lookup errors are wrapped and propagated.
func LockGlobalVariablesRowForUpdate(
	ctx context.Context,
	sctx sessionctx.Context,
	fallbackIS infoschema.InfoSchema,
	varName string,
) (hasLiveRow bool, curVal string, curLiveKey kv.Key, curTableID int64, err error) {
	sqlExec := sctx.GetSQLExecutor()
	drainRows := func(rs sqlexec.RecordSet) ([]chunk.Row, error) {
		defer func() { _ = rs.Close() }()
		return sqlexec.DrainRecordSet(ctx, rs, sctx.GetSessionVars().MaxChunkSize)
	}

	gvTblInfo, err := LookupSystemTableInfo(ctx, sctx, fallbackIS, mysql.GlobalVariablesTable, "before FOR UPDATE lock")
	if err != nil {
		return false, "", nil, 0, err
	}

	lockWithMeta := func(tblInfo *model.TableInfo) (bool, string, kv.Key, error) {
		if tblInfo.IsCommonHandle {
			rs, qErr := sqlExec.ExecuteInternal(
				ctx,
				`SELECT VARIABLE_NAME, VARIABLE_VALUE FROM %n.%n WHERE VARIABLE_NAME = %? FOR UPDATE`,
				mysql.SystemDB,
				mysql.GlobalVariablesTable,
				varName,
			)
			if qErr != nil {
				return false, "", nil, qErr
			}
			rows, dErr := drainRows(rs)
			if dErr != nil {
				return false, "", nil, dErr
			}
			if len(rows) == 0 {
				return false, "", nil, nil
			}
			rowName := rows[0].GetString(0)
			val := ""
			if !rows[0].IsNull(1) {
				val = rows[0].GetString(1)
			}
			liveKey, keyErr := EncodeSystemTableVarRowKey(sctx, tblInfo, rowName, 0)
			if keyErr != nil {
				return false, "", nil, keyErr
			}
			return true, val, liveKey, nil
		}
		rs, qErr := sqlExec.ExecuteInternal(
			ctx,
			`SELECT VARIABLE_VALUE, _tidb_rowid FROM %n.%n WHERE VARIABLE_NAME = %? FOR UPDATE`,
			mysql.SystemDB,
			mysql.GlobalVariablesTable,
			varName,
		)
		if qErr != nil {
			return false, "", nil, qErr
		}
		rows, dErr := drainRows(rs)
		if dErr != nil {
			return false, "", nil, dErr
		}
		if len(rows) == 0 {
			return false, "", nil, nil
		}
		val := ""
		if !rows[0].IsNull(0) {
			val = rows[0].GetString(0)
		}
		liveKey, keyErr := EncodeSystemTableVarRowKey(sctx, tblInfo, "", rows[0].GetInt64(1))
		if keyErr != nil {
			return false, "", nil, keyErr
		}
		return true, val, liveKey, nil
	}

	for attempt := 0; attempt < 3; attempt++ {
		hasLiveRow, curVal, curLiveKey, err = lockWithMeta(gvTblInfo)
		if err != nil {
			return false, "", nil, 0, err
		}
		postTblInfo, postErr := LookupSystemTableInfo(ctx, sctx, fallbackIS, mysql.GlobalVariablesTable, "after FOR UPDATE lock")
		if postErr != nil {
			return false, "", nil, 0, postErr
		}
		if postTblInfo.ID == gvTblInfo.ID {
			return hasLiveRow, curVal, curLiveKey, gvTblInfo.ID, nil
		}
		gvTblInfo = postTblInfo
	}
	return false, "", nil, 0, fmt.Errorf("mysql.%s table identity changed repeatedly while locking %s", mysql.GlobalVariablesTable, varName)
}

// LoadEmbeddedMemoryLimitStateForUpdate locks and decodes the mysql.tidb
// EmbeddedMemoryLimitStateKey row inside the caller's active pessimistic
// transaction, returning the decoded state, encoded KV row key, COMMENT column,
// and whether a non-empty state row exists.
func LoadEmbeddedMemoryLimitStateForUpdate(
	ctx context.Context,
	sctx sessionctx.Context,
	fallbackIS infoschema.InfoSchema,
) (state memory.EmbeddedMemoryLimitPersistState, stateKey kv.Key, stateComment string, hasState bool, err error) {
	sqlExec := sctx.GetSQLExecutor()
	drainRows := func(rs sqlexec.RecordSet) ([]chunk.Row, error) {
		defer func() { _ = rs.Close() }()
		return sqlexec.DrainRecordSet(ctx, rs, sctx.GetSessionVars().MaxChunkSize)
	}

	tidbTblInfo, err := LookupSystemTableInfo(ctx, sctx, fallbackIS, mysql.TiDBTable, "before state FOR UPDATE lock")
	if err != nil {
		return state, nil, "", false, err
	}

	lockStateWithMeta := func(tblInfo *model.TableInfo) ([]chunk.Row, int64, error) {
		if tblInfo.IsCommonHandle {
			rs, qErr := sqlExec.ExecuteInternal(
				ctx,
				`SELECT VARIABLE_VALUE, COMMENT FROM %n.%n WHERE VARIABLE_NAME = %? FOR UPDATE`,
				mysql.SystemDB,
				mysql.TiDBTable,
				memory.EmbeddedMemoryLimitStateKey,
			)
			if qErr != nil {
				return nil, 0, qErr
			}
			rows, dErr := drainRows(rs)
			return rows, 0, dErr
		}
		rs, qErr := sqlExec.ExecuteInternal(
			ctx,
			`SELECT VARIABLE_VALUE, COMMENT, _tidb_rowid FROM %n.%n WHERE VARIABLE_NAME = %? FOR UPDATE`,
			mysql.SystemDB,
			mysql.TiDBTable,
			memory.EmbeddedMemoryLimitStateKey,
		)
		if qErr != nil {
			return nil, 0, qErr
		}
		rows, dErr := drainRows(rs)
		if dErr != nil {
			return nil, 0, dErr
		}
		var rowID int64
		if len(rows) > 0 {
			rowID = rows[0].GetInt64(2)
		}
		return rows, rowID, nil
	}

	var (
		rows  []chunk.Row
		rowID int64
	)
	matched := false
	for attempt := 0; attempt < 3; attempt++ {
		rows, rowID, err = lockStateWithMeta(tidbTblInfo)
		if err != nil {
			return state, nil, "", false, err
		}
		postTblInfo, postErr := LookupSystemTableInfo(ctx, sctx, fallbackIS, mysql.TiDBTable, "after state FOR UPDATE lock")
		if postErr != nil {
			return memory.EmbeddedMemoryLimitPersistState{}, nil, "", false, postErr
		}
		if postTblInfo.ID == tidbTblInfo.ID {
			tidbTblInfo = postTblInfo
			matched = true
			break
		}
		tidbTblInfo = postTblInfo
	}
	if !matched {
		return memory.EmbeddedMemoryLimitPersistState{}, nil, "", false, fmt.Errorf("mysql.%s table identity changed repeatedly while locking %s", mysql.TiDBTable, memory.EmbeddedMemoryLimitStateKey)
	}
	if len(rows) == 0 || rows[0].IsNull(0) {
		return state, nil, "", false, nil
	}
	raw := rows[0].GetString(0)
	if raw == "" {
		return state, nil, "", false, nil
	}
	if !rows[0].IsNull(1) {
		stateComment = rows[0].GetString(1)
	}
	state, err = memory.DecodeEmbeddedMemoryLimitPersistState(raw)
	if err != nil {
		return memory.EmbeddedMemoryLimitPersistState{}, nil, "", false, err
	}
	stateKey, err = EncodeEmbeddedMemoryLimitStateRowKey(sctx, tidbTblInfo, rowID)
	if err != nil {
		return memory.EmbeddedMemoryLimitPersistState{}, nil, "", false, err
	}
	return state, stateKey, stateComment, true, nil
}

// SaveEmbeddedMemoryLimitStateInTxn persists state into mysql.tidb inside the
// caller's active transaction with an incremented StateSeq and matching
// canonical COMMENT. Returns the newly persisted StateSeq.
func SaveEmbeddedMemoryLimitStateInTxn(
	ctx context.Context,
	sctx sessionctx.Context,
	prevSeq uint64,
	state memory.EmbeddedMemoryLimitPersistState,
) (uint64, error) {
	state.StateSeq = prevSeq + 1
	encoded, err := memory.EncodeEmbeddedMemoryLimitPersistState(state)
	if err != nil {
		return 0, err
	}
	rs, err := sctx.GetSQLExecutor().ExecuteInternal(
		ctx,
		`REPLACE INTO %n.%n (variable_name, variable_value, comment) VALUES (%?, %?, %?)`,
		mysql.SystemDB,
		mysql.TiDBTable,
		memory.EmbeddedMemoryLimitStateKey,
		encoded,
		memory.FormatEmbeddedMemoryLimitStateComment(state.StateSeq),
	)
	if err != nil {
		return 0, err
	}
	if rs != nil {
		if closeErr := rs.Close(); closeErr != nil {
			return 0, closeErr
		}
	}
	return state.StateSeq, nil
}

// SaveEmbeddedMemoryLimitStateOnlyInTxn persists a mysql.tidb-only state update
// (one that did NOT rewrite mysql.global_variables in the same transaction).
// It enforces that an unbound pending tip (ActiveCommitTS == 0, or
// !Restored && OrigCommitTS == 0) is never persisted without an atomic
// mysql.global_variables write in the same commit.
func SaveEmbeddedMemoryLimitStateOnlyInTxn(
	ctx context.Context,
	sctx sessionctx.Context,
	prevSeq uint64,
	state memory.EmbeddedMemoryLimitPersistState,
) (uint64, error) {
	if len(state.Pending) > 0 {
		tip := state.Pending[len(state.Pending)-1]
		if tip.ActiveCommitTS == 0 || (!tip.Restored && tip.OrigCommitTS == 0) {
			return 0, fmt.Errorf(
				"refusing mysql.tidb-only embedded memory limit state save with unbound pending tip (restored=%v, origCommitTS=%d, activeCommitTS=%d)",
				tip.Restored,
				tip.OrigCommitTS,
				tip.ActiveCommitTS,
			)
		}
	}
	return SaveEmbeddedMemoryLimitStateInTxn(ctx, sctx, prevSeq, state)
}

// ReconcileLocalEmbeddedPendingWritersFromState reconciles the process-local
// closed pending writer registry against an authoritative committed
// mysql.tidb state snapshot at snapshotTS. Callers must invoke it only after
// hydrating any unbound pending tip.
func ReconcileLocalEmbeddedPendingWritersFromState(
	snapshotTS uint64,
	state memory.EmbeddedMemoryLimitPersistState,
	hasState bool,
) {
	if snapshotTS == 0 {
		return
	}
	if !hasState || len(state.Pending) == 0 {
		memory.ReconcileLocalEmbeddedPendingWriters(snapshotTS, nil)
		return
	}
	active := make([]uint64, 0, len(state.Pending))
	for _, entry := range state.Pending {
		if entry.OrigCommitTS == 0 {
			// Unhydrated entry (for example when store is nil in unit tests):
			// skip reconciliation rather than pruning an entry whose TS is unknown.
			return
		}
		active = append(active, entry.OrigCommitTS)
	}
	memory.ReconcileLocalEmbeddedPendingWriters(snapshotTS, active)
}

// BindEmbeddedMemoryLimitTipCommitTS durably stamps the exact commitTS of a
// just-committed tentative write or predecessor restore onto the pending stack
// tip in mysql.tidb so subsequent metadata-only updates (such as COMMENT edits)
// can never distort the tip's MVCC ownership proof.
func BindEmbeddedMemoryLimitTipCommitTS(
	ctx context.Context,
	sctx sessionctx.Context,
	fallbackIS infoschema.InfoSchema,
	expectedStateSeq uint64,
	expectedActiveKeyHex string,
	commitTS uint64,
) error {
	if embeddedMemLimitSkipBindCommitTSForTest.Load() || expectedStateSeq == 0 || expectedActiveKeyHex == "" || commitTS == 0 {
		return nil
	}
	sqlExec := sctx.GetSQLExecutor()
	backoffs := [...]time.Duration{0, 5 * time.Millisecond, 15 * time.Millisecond}
	var lastErr error
	for _, delay := range backoffs {
		if delay > 0 {
			time.Sleep(delay)
		}
		err := func() error {
			if rs, err := sqlExec.ExecuteInternal(ctx, "BEGIN PESSIMISTIC"); err != nil {
				return err
			} else if rs != nil {
				_ = rs.Close()
			}
			committed := false
			defer func() {
				if !committed {
					if rbRS, rbErr := sqlExec.ExecuteInternal(ctx, "ROLLBACK"); rbErr == nil && rbRS != nil {
						_ = rbRS.Close()
					}
				}
			}()
			state, _, _, hasState, err := LoadEmbeddedMemoryLimitStateForUpdate(ctx, sctx, fallbackIS)
			if err != nil {
				return err
			}
			if !hasState || len(state.Pending) == 0 || state.StateSeq != expectedStateSeq {
				return nil
			}
			tip := &state.Pending[len(state.Pending)-1]
			if tip.ActiveKeyHex != expectedActiveKeyHex {
				return nil
			}
			changed := false
			if tip.Restored {
				if tip.ActiveCommitTS == 0 {
					tip.ActiveCommitTS = commitTS
					changed = true
				}
			} else {
				if tip.OrigCommitTS == 0 {
					tip.OrigCommitTS = commitTS
					changed = true
				}
				if tip.ActiveCommitTS == 0 {
					tip.ActiveCommitTS = commitTS
					changed = true
				}
			}
			if !changed {
				return nil
			}
			if _, err := SaveEmbeddedMemoryLimitStateOnlyInTxn(ctx, sctx, state.StateSeq, state); err != nil {
				return err
			}
			if rs, err := sqlExec.ExecuteInternal(ctx, "COMMIT"); err != nil {
				return err
			} else if rs != nil {
				_ = rs.Close()
			}
			committed = true
			return nil
		}()
		if err == nil {
			return nil
		}
		lastErr = err
	}
	return lastErr
}

// OwnsPendingEntryLiveRowAtSnapshot verifies that entry owns the live row in
// the current physical mysql.global_variables table at snap: value matches,
// physical table ID matches, KV record key matches, and MVCC CommitTS matches.
func OwnsPendingEntryLiveRowAtSnapshot(
	ctx context.Context,
	snap kv.Snapshot,
	entry memory.PendingEmbeddedMemoryLimitEntry,
	hasLiveRow bool,
	curVal string,
	curTableID int64,
	curLiveKey kv.Key,
) (bool, uint64, error) {
	if !hasLiveRow || curVal != entry.Val || len(curLiveKey) == 0 {
		return false, 0, nil
	}
	expectedTS := entry.ActiveCommitTS
	expectedKeyHex := entry.ActiveKeyHex
	if !entry.Restored {
		if expectedTS == 0 {
			expectedTS = entry.OrigCommitTS
		}
		if expectedKeyHex == "" {
			expectedKeyHex = entry.OrigKeyHex
		}
	}
	if expectedTS == 0 || expectedKeyHex == "" {
		return false, 0, nil
	}
	expectedKey, decErr := hex.DecodeString(expectedKeyHex)
	if decErr != nil || len(expectedKey) == 0 {
		return false, 0, nil
	}
	if tablecodec.DecodeTableID(expectedKey) != curTableID || !bytes.Equal(curLiveKey, expectedKey) {
		return false, 0, nil
	}
	liveEntry, getErr := snap.Get(ctx, expectedKey, kv.WithReturnCommitTS())
	if getErr != nil {
		if kv.IsErrNotFound(getErr) {
			return false, 0, nil
		}
		return false, 0, fmt.Errorf("read embedded memory limit MVCC key %x: %w", expectedKey, getErr)
	}
	if liveEntry.CommitTS == expectedTS {
		return true, liveEntry.CommitTS, nil
	}
	return false, 0, nil
}

// HydrateEmbeddedMemoryLimitTipFromStateKey hydrates an unhydrated pending tip
// commitTS from the exact KV CommitTS of the mysql.tidb state row, which
// committed atomically in the same transaction as the tentative write or
// predecessor restore. While the tip's CommitTS is still unbound, it validates
// both the canonical seq-bound COMMENT and the live mysql.global_variables row
// at the same MVCC snapshot so external COMMENT edit+restore or mysql.tidb
// table copy/swap tampering fails closed without promoting unconfirmed pending
// values, while legitimate mysql.global_variables table swaps (H5) and external
// post-commit updates/deletes continue to resolve accurately.
func HydrateEmbeddedMemoryLimitTipFromStateKey(
	ctx context.Context,
	snap kv.Snapshot,
	stateKey kv.Key,
	stateComment string,
	state *memory.EmbeddedMemoryLimitPersistState,
	hasLiveRow bool,
	curTableID int64,
	curLiveKey kv.Key,
) error {
	if state == nil || len(state.Pending) == 0 || len(stateKey) == 0 {
		return nil
	}
	tip := &state.Pending[len(state.Pending)-1]
	needsHydrate := false
	if tip.Restored {
		needsHydrate = tip.ActiveCommitTS == 0
	} else {
		needsHydrate = tip.OrigCommitTS == 0 || tip.ActiveCommitTS == 0
	}
	if !needsHydrate {
		return nil
	}
	expectedComment := memory.FormatEmbeddedMemoryLimitStateComment(state.StateSeq)
	if stateComment != expectedComment {
		return fmt.Errorf(
			"mysql.tidb state row metadata modified externally while pending commitTS unbound (comment=%q, expected=%q); cannot verify ownership",
			stateComment,
			expectedComment,
		)
	}
	entry, getErr := snap.Get(ctx, stateKey, kv.WithReturnCommitTS())
	if getErr != nil {
		if kv.IsErrNotFound(getErr) {
			return nil
		}
		return fmt.Errorf("read embedded memory limit MVCC key %x: %w", []byte(stateKey), getErr)
	}
	stateRowCommitTS := entry.CommitTS
	if stateRowCommitTS == 0 {
		return nil
	}

	expectedKeyHex := tip.ActiveKeyHex
	if expectedKeyHex == "" && !tip.Restored {
		expectedKeyHex = tip.OrigKeyHex
	}
	expectedKey, decErr := hex.DecodeString(expectedKeyHex)
	if decErr != nil || len(expectedKey) == 0 {
		return fmt.Errorf(
			"embedded tidb_server_memory_limit state metadata invalid: missing or malformed pending tip key while commitTS unbound (key=%q)",
			expectedKeyHex,
		)
	}

	hydrateTS := stateRowCommitTS
	if hasLiveRow && len(curLiveKey) > 0 &&
		tablecodec.DecodeTableID(expectedKey) == curTableID &&
		bytes.Equal(curLiveKey, expectedKey) {
		gvEntry, gvErr := snap.Get(ctx, curLiveKey, kv.WithReturnCommitTS())
		if gvErr != nil {
			if !kv.IsErrNotFound(gvErr) {
				return fmt.Errorf("read embedded memory limit MVCC key %x: %w", []byte(curLiveKey), gvErr)
			}
		} else {
			if gvEntry.CommitTS < stateRowCommitTS {
				return fmt.Errorf(
					"embedded tidb_server_memory_limit state metadata modified externally: state row commitTS exceeds unbound pending business write (stateCommitTS=%d, gvCommitTS=%d)",
					stateRowCommitTS,
					gvEntry.CommitTS,
				)
			}
			if gvEntry.CommitTS == stateRowCommitTS {
				hydrateTS = gvEntry.CommitTS
			}
		}
	}

	if tip.Restored {
		if tip.ActiveCommitTS == 0 {
			tip.ActiveCommitTS = hydrateTS
		}
	} else {
		if tip.OrigCommitTS == 0 {
			tip.OrigCommitTS = hydrateTS
		}
		if tip.ActiveCommitTS == 0 {
			tip.ActiveCommitTS = hydrateTS
		}
	}
	return nil
}

func (do *Domain) rebuildSysVarCacheIfNeeded() (err error) {
	do.sysVarCache.RLock()
	cacheNeedsRebuild := len(do.sysVarCache.session) == 0 || len(do.sysVarCache.global) == 0
	do.sysVarCache.RUnlock()
	if cacheNeedsRebuild {
		logutil.BgLogger().Warn("sysvar cache is empty, triggering rebuild")
		if err = do.rebuildSysVarCache(nil); err != nil {
			logutil.BgLogger().Error("rebuilding sysvar cache failed", zap.Error(err))
		}
	}
	return err
}

// GetSessionCache gets a copy of the session sysvar cache.
// The intention is to copy it directly to the systems[] map
// on creating a new session.
func (do *Domain) GetSessionCache() (map[string]string, error) {
	if err := do.rebuildSysVarCacheIfNeeded(); err != nil {
		return nil, err
	}
	do.sysVarCache.RLock()
	defer do.sysVarCache.RUnlock()
	// Perform a deep copy since this will be assigned directly to the session
	return maps.Clone(do.sysVarCache.session), nil
}

// GetGlobalVar gets an individual global var from the sysvar cache.
func (do *Domain) GetGlobalVar(name string) (string, error) {
	if err := do.rebuildSysVarCacheIfNeeded(); err != nil {
		return "", err
	}
	do.sysVarCache.RLock()
	defer do.sysVarCache.RUnlock()

	if val, ok := do.sysVarCache.global[name]; ok {
		return val, nil
	}
	logutil.BgLogger().Warn("could not find key in global cache", zap.String("name", name))
	return "", variable.ErrUnknownSystemVar.GenWithStackByArgs(name)
}

// SyncLocalEmbeddedServerMemoryLimitCache updates only the local cached entry
// for tidb_server_memory_limit after a defensive local runtime revert when
// compensation RebuildSysVarCacheSync exhausts retries.
func (do *Domain) SyncLocalEmbeddedServerMemoryLimitCache(effective string) {
	do.sysVarCache.Lock()
	defer do.sysVarCache.Unlock()
	if do.sysVarCache.global != nil {
		do.sysVarCache.global[vardef.TiDBServerMemoryLimit] = effective
	}
	if do.sysVarCache.session != nil {
		if _, ok := do.sysVarCache.session[vardef.TiDBServerMemoryLimit]; ok {
			do.sysVarCache.session[vardef.TiDBServerMemoryLimit] = effective
		}
	}
}

// SyncLocalEmbeddedServerMemoryLimitCacheFromRuntime synchronizes the local
// cached tidb_server_memory_limit entry with the current runtime value under
// the full rebuildLock -> Publish -> sysVarCache lock hierarchy.
func (do *Domain) SyncLocalEmbeddedServerMemoryLimitCacheFromRuntime() {
	do.sysVarCache.rebuildLock.Lock()
	defer do.sysVarCache.rebuildLock.Unlock()
	memory.LockEmbeddedServerMemoryLimitPublish()
	defer memory.UnlockEmbeddedServerMemoryLimitPublish()
	effective := memory.ServerMemoryLimitOriginText.Load()
	do.sysVarCache.Lock()
	defer do.sysVarCache.Unlock()
	if do.sysVarCache.global != nil {
		do.sysVarCache.global[vardef.TiDBServerMemoryLimit] = effective
	}
	if do.sysVarCache.session != nil {
		if _, ok := do.sysVarCache.session[vardef.TiDBServerMemoryLimit]; ok {
			do.sysVarCache.session[vardef.TiDBServerMemoryLimit] = effective
		}
	}
}

// RevertLocalEmbeddedServerMemoryLimitIfUnchanged reverts runtime, arbitrator,
// and local sysvar cache back to (prevOrigin, prevLimitBytes) ONLY when no newer
// reload, peer publication, or SET INSTANCE update has published since
// expectedSeq and the currently active runtime text still equals
// expectedCandidateVal. Returns true if the revert was performed.
func (do *Domain) RevertLocalEmbeddedServerMemoryLimitIfUnchanged(
	expectedSeq uint64,
	expectedCandidateVal string,
	prevOrigin string,
	prevLimitBytes uint64,
) bool {
	if expectedSeq == 0 {
		return false
	}
	do.sysVarCache.rebuildLock.Lock()
	defer do.sysVarCache.rebuildLock.Unlock()
	memory.LockEmbeddedServerMemoryLimitPublish()
	defer memory.UnlockEmbeddedServerMemoryLimitPublish()
	if memory.CurrentEmbeddedServerMemoryLimitPublishSeq() != expectedSeq {
		return false
	}
	if memory.ServerMemoryLimitOriginText.Load() != expectedCandidateVal {
		return false
	}
	variable.RestoreOrDegradeServerMemoryLimitSnapshot(prevOrigin, prevLimitBytes)
	effective := memory.ServerMemoryLimitOriginText.Load()
	do.sysVarCache.Lock()
	defer do.sysVarCache.Unlock()
	if do.sysVarCache.global != nil {
		do.sysVarCache.global[vardef.TiDBServerMemoryLimit] = effective
	}
	if do.sysVarCache.session != nil {
		if _, ok := do.sysVarCache.session[vardef.TiDBServerMemoryLimit]; ok {
			do.sysVarCache.session[vardef.TiDBServerMemoryLimit] = effective
		}
	}
	return true
}

func (*Domain) fetchTableValues(sctx sessionctx.Context) (map[string]string, error) {
	tableContents := make(map[string]string)
	// Copy all variables from the table to tableContents
	exec := sctx.GetRestrictedSQLExecutor()
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnSysVar)
	rows, _, err := exec.ExecRestrictedSQL(ctx, nil, `SELECT variable_name, variable_value FROM mysql.global_variables`)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		name := row.GetString(0)
		val := row.GetString(1)
		tableContents[name] = val
	}
	return tableContents, nil
}

func (do *Domain) fetchTableValuesAndEmbeddedLimitState(
	sctx sessionctx.Context,
	borrowedFromPool bool,
	invokeBetweenReadsHook bool,
) (map[string]string, memory.EmbeddedMemoryLimitPersistState, bool, bool, error) {
	if !memory.IsEmbeddedMemoryBudgetActive() {
		tableContents, err := do.fetchTableValues(sctx)
		return tableContents, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}

	// Always read mysql.global_variables and mysql.tidb from ONE SINGLE MVCC
	// snapshot so an ordinary reload on Node B can never mix a pre-rollback
	// mysql.global_variables row with a post-rollback empty Pending state.
	// Using BEGIN OPTIMISTIC on an isolated internal session from sysSessionPool
	// guarantees a single StartTS across both SELECTs even when the cluster
	// runs with transaction_isolation = READ-COMMITTED.
	var readCtx sessionctx.Context
	if borrowedFromPool {
		readCtx = sctx
	} else if do.sysSessionPool != nil {
		res, err := do.sysSessionPool.Get()
		if err != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
		}
		if res != nil {
			defer do.sysSessionPool.Put(res)
			readCtx = res.(sessionctx.Context)
		}
	}

	if readCtx != nil {
		return do.fetchTableValuesAndEmbeddedLimitStateOptimistic(readCtx, invokeBetweenReadsHook)
	}
	return do.fetchTableValuesAndEmbeddedLimitStateUnion(sctx)
}

func (do *Domain) fetchTableValuesAndEmbeddedLimitStateOptimistic(
	readCtx sessionctx.Context,
	invokeBetweenReadsHook bool,
) (map[string]string, memory.EmbeddedMemoryLimitPersistState, bool, bool, error) {
	if !memory.IsEmbeddedMemoryBudgetActive() {
		tableContents, err := do.fetchTableValues(readCtx)
		return tableContents, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}
	sqlExec := readCtx.GetSQLExecutor()
	execCtx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnSysVar)
	execStmt := func(sql string, args ...any) (sqlexec.RecordSet, error) {
		return sqlExec.ExecuteInternal(execCtx, sql, args...)
	}
	drainRows := func(rs sqlexec.RecordSet) ([]chunk.Row, error) {
		defer func() { _ = rs.Close() }()
		return sqlexec.DrainRecordSet(execCtx, rs, readCtx.GetSessionVars().MaxChunkSize)
	}

	if rs, err := execStmt("BEGIN OPTIMISTIC"); err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	} else if rs != nil {
		_ = rs.Close()
	}
	defer func() {
		if rbRS, rbErr := execStmt("ROLLBACK"); rbErr == nil && rbRS != nil {
			_ = rbRS.Close()
		}
	}()

	gvTblInfo, err := LookupSystemTableInfo(execCtx, readCtx, do.safeInfoSchema(), mysql.GlobalVariablesTable, "before optimistic sysvar read")
	if err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}

	readGVRows := func(tblInfo *model.TableInfo) ([]chunk.Row, error) {
		query := `SELECT variable_name, variable_value, _tidb_rowid FROM mysql.global_variables`
		if tblInfo.IsCommonHandle {
			query = `SELECT variable_name, variable_value FROM mysql.global_variables`
		}
		gvRS, qErr := execStmt(query)
		if qErr != nil {
			return nil, qErr
		}
		return drainRows(gvRS)
	}

	gvRows, err := readGVRows(gvTblInfo)
	if err != nil {
		// If mysql.global_variables changed clustered layout right before our
		// first statement pinned the optimistic snapshot, retry once with the
		// updated table metadata.
		postGVInfo, pErr := LookupSystemTableInfo(execCtx, readCtx, do.safeInfoSchema(), mysql.GlobalVariablesTable, "retry optimistic sysvar read")
		if pErr != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, fmt.Errorf("optimistic sysvar read failed: %w (metadata retry lookup also failed: %w)", err, pErr)
		}
		if postGVInfo.IsCommonHandle != gvTblInfo.IsCommonHandle {
			gvTblInfo = postGVInfo
			gvRows, err = readGVRows(gvTblInfo)
		}
		if err != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
		}
	}
	postGVInfo, err := LookupSystemTableInfo(execCtx, readCtx, do.safeInfoSchema(), mysql.GlobalVariablesTable, "after optimistic sysvar read")
	if err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}
	if postGVInfo.ID != gvTblInfo.ID {
		needReselect := postGVInfo.IsCommonHandle != gvTblInfo.IsCommonHandle
		gvTblInfo = postGVInfo
		if needReselect {
			gvRows, err = readGVRows(gvTblInfo)
			if err != nil {
				return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
			}
		}
	}
	snapTS1 := readCtx.GetSessionVars().TxnCtx.StartTS

	if invokeBetweenReadsHook {
		if hook := embeddedSysVarReloadBetweenReadsHook.Load(); hook != nil {
			(*hook)()
		}
	}

	tidbTblInfo, err := LookupSystemTableInfo(execCtx, readCtx, do.safeInfoSchema(), mysql.TiDBTable, "before optimistic state read")
	if err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}
	var (
		stRows    []chunk.Row
		tidbRowID int64
	)
	if tidbTblInfo.IsCommonHandle {
		stRS, qErr := execStmt(
			`SELECT VARIABLE_VALUE, COMMENT FROM %n.%n WHERE VARIABLE_NAME = %?`,
			mysql.SystemDB,
			mysql.TiDBTable,
			memory.EmbeddedMemoryLimitStateKey,
		)
		if qErr != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, qErr
		}
		stRows, err = drainRows(stRS)
		if err != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
		}
	} else {
		stRS, qErr := execStmt(
			`SELECT VARIABLE_VALUE, COMMENT, _tidb_rowid FROM %n.%n WHERE VARIABLE_NAME = %?`,
			mysql.SystemDB,
			mysql.TiDBTable,
			memory.EmbeddedMemoryLimitStateKey,
		)
		if qErr != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, qErr
		}
		stRows, err = drainRows(stRS)
		if err != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
		}
		if len(stRows) > 0 {
			tidbRowID = stRows[0].GetInt64(2)
		}
	}
	snapTS2 := readCtx.GetSessionVars().TxnCtx.StartTS
	if snapTS1 == 0 || snapTS2 != snapTS1 {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, fmt.Errorf(
			"embedded sysvar cache reload snapshot mismatch: startTS1=%d startTS2=%d",
			snapTS1,
			snapTS2,
		)
	}

	tableContents := make(map[string]string, len(gvRows))
	var (
		hasGVMemLimit   bool
		gvMemLimitName  string
		gvMemLimitVal   string
		gvMemLimitRowID int64
	)
	for _, row := range gvRows {
		name := row.GetString(0)
		val := ""
		if !row.IsNull(1) {
			val = row.GetString(1)
		}
		tableContents[name] = val
		if strings.EqualFold(name, vardef.TiDBServerMemoryLimit) {
			hasGVMemLimit = true
			gvMemLimitName = name
			gvMemLimitVal = val
			if !gvTblInfo.IsCommonHandle {
				gvMemLimitRowID = row.GetInt64(2)
			}
		}
	}
	if len(stRows) == 0 || stRows[0].IsNull(0) {
		ReconcileLocalEmbeddedPendingWritersFromState(snapTS1, memory.EmbeddedMemoryLimitPersistState{}, false)
		return tableContents, memory.EmbeddedMemoryLimitPersistState{}, false, false, nil
	}
	raw := stRows[0].GetString(0)
	if raw == "" {
		ReconcileLocalEmbeddedPendingWritersFromState(snapTS1, memory.EmbeddedMemoryLimitPersistState{}, false)
		return tableContents, memory.EmbeddedMemoryLimitPersistState{}, false, false, nil
	}
	stateComment := ""
	if !stRows[0].IsNull(1) {
		stateComment = stRows[0].GetString(1)
	}
	state, err := memory.DecodeEmbeddedMemoryLimitPersistState(raw)
	if err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}

	tipOwnsLive := false
	if len(state.Pending) > 0 {
		if do.store == nil {
			if hasGVMemLimit {
				tip := state.Pending[len(state.Pending)-1]
				tipKeyHex := tip.ActiveKeyHex
				if tipKeyHex == "" {
					tipKeyHex = tip.OrigKeyHex
				}
				if tipKey, decErr := hex.DecodeString(tipKeyHex); decErr == nil && len(tipKey) > 0 &&
					tablecodec.DecodeTableID(tipKey) == gvTblInfo.ID && gvMemLimitVal == tip.Val {
					tipOwnsLive = true
				}
			}
		} else {
			var curLiveKey kv.Key
			if hasGVMemLimit {
				var keyErr error
				curLiveKey, keyErr = EncodeSystemTableVarRowKey(readCtx, gvTblInfo, gvMemLimitName, gvMemLimitRowID)
				if keyErr != nil {
					return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, keyErr
				}
			}
			postTiDBInfo, postTiDBErr := LookupSystemTableInfo(execCtx, readCtx, do.safeInfoSchema(), mysql.TiDBTable, "after optimistic state read")
			if postTiDBErr != nil {
				return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, postTiDBErr
			}
			stateKey, skErr := EncodeEmbeddedMemoryLimitStateRowKey(readCtx, postTiDBInfo, tidbRowID)
			if skErr != nil {
				return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, skErr
			}
			snap := do.store.GetSnapshot(kv.NewVersion(snapTS1))
			if hErr := HydrateEmbeddedMemoryLimitTipFromStateKey(execCtx, snap, stateKey, stateComment, &state, hasGVMemLimit, gvTblInfo.ID, curLiveKey); hErr != nil {
				return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, hErr
			}
			if hasGVMemLimit {
				tip := state.Pending[len(state.Pending)-1]
				owns, _, ownsErr := OwnsPendingEntryLiveRowAtSnapshot(execCtx, snap, tip, hasGVMemLimit, gvMemLimitVal, gvTblInfo.ID, curLiveKey)
				if ownsErr != nil {
					return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, ownsErr
				}
				tipOwnsLive = owns
			}
		}
	}
	ReconcileLocalEmbeddedPendingWritersFromState(snapTS1, state, true)
	return tableContents, state, true, tipOwnsLive, nil
}

func (do *Domain) fetchTableValuesAndEmbeddedLimitStateUnion(
	sctx sessionctx.Context,
) (map[string]string, memory.EmbeddedMemoryLimitPersistState, bool, bool, error) {
	if !memory.IsEmbeddedMemoryBudgetActive() {
		tableContents, err := do.fetchTableValues(sctx)
		return tableContents, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}
	exec := sctx.GetRestrictedSQLExecutor()
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnSysVar)
	gvTblInfo, err := LookupSystemTableInfo(ctx, sctx, do.safeInfoSchema(), mysql.GlobalVariablesTable, "before union sysvar read")
	if err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}
	tidbTblInfo, err := LookupSystemTableInfo(ctx, sctx, do.safeInfoSchema(), mysql.TiDBTable, "before union state read")
	if err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}

	var (
		snapTS uint64
		opts   []sqlexec.OptionFuncAlias
	)
	if do.store != nil {
		ver, verErr := do.store.CurrentVersion(kv.GlobalTxnScope)
		if verErr != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, verErr
		}
		snapTS = ver.Ver
		opts = []sqlexec.OptionFuncAlias{sqlexec.ExecOptionWithSnapshot(snapTS)}
	}

	readUnion := func(gvMeta, tidbMeta *model.TableInfo) ([]chunk.Row, error) {
		gvQuery := `SELECT 0 AS src, variable_name, variable_value, '' AS comment, _tidb_rowid AS row_id FROM %n.%n`
		if gvMeta.IsCommonHandle {
			gvQuery = `SELECT 0 AS src, variable_name, variable_value, '' AS comment, 0 AS row_id FROM %n.%n`
		}
		tidbQuery := `SELECT 1 AS src, variable_name, variable_value, IFNULL(comment, '') AS comment, _tidb_rowid AS row_id FROM %n.%n WHERE variable_name = %?`
		if tidbMeta.IsCommonHandle {
			tidbQuery = `SELECT 1 AS src, variable_name, variable_value, IFNULL(comment, '') AS comment, 0 AS row_id FROM %n.%n WHERE variable_name = %?`
		}
		rows, _, qErr := exec.ExecRestrictedSQL(
			ctx,
			opts,
			gvQuery+` UNION ALL `+tidbQuery,
			mysql.SystemDB,
			mysql.GlobalVariablesTable,
			mysql.SystemDB,
			mysql.TiDBTable,
			memory.EmbeddedMemoryLimitStateKey,
		)
		return rows, qErr
	}

	rows, err := readUnion(gvTblInfo, tidbTblInfo)
	if err != nil {
		postGV, gvErr := LookupSystemTableInfo(ctx, sctx, do.safeInfoSchema(), mysql.GlobalVariablesTable, "retry union sysvar read")
		if gvErr != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, fmt.Errorf("union sysvar read failed: %w (metadata retry lookup also failed: %w)", err, gvErr)
		}
		postTiDB, tidbErr := LookupSystemTableInfo(ctx, sctx, do.safeInfoSchema(), mysql.TiDBTable, "retry union state read")
		if tidbErr != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, fmt.Errorf("union sysvar read failed: %w (state metadata retry lookup also failed: %w)", err, tidbErr)
		}
		if postGV.IsCommonHandle != gvTblInfo.IsCommonHandle || postTiDB.IsCommonHandle != tidbTblInfo.IsCommonHandle {
			gvTblInfo = postGV
			tidbTblInfo = postTiDB
			rows, err = readUnion(gvTblInfo, tidbTblInfo)
		}
		if err != nil {
			return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
		}
	}
	postGV, err := LookupSystemTableInfo(ctx, sctx, do.safeInfoSchema(), mysql.GlobalVariablesTable, "after union sysvar read")
	if err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}
	postTiDB, err := LookupSystemTableInfo(ctx, sctx, do.safeInfoSchema(), mysql.TiDBTable, "after union state read")
	if err != nil {
		return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
	}
	if postGV.ID != gvTblInfo.ID || postTiDB.ID != tidbTblInfo.ID {
		needReselect := postGV.IsCommonHandle != gvTblInfo.IsCommonHandle || postTiDB.IsCommonHandle != tidbTblInfo.IsCommonHandle
		gvTblInfo = postGV
		tidbTblInfo = postTiDB
		if needReselect {
			rows, err = readUnion(gvTblInfo, tidbTblInfo)
			if err != nil {
				return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, err
			}
		}
	}

	tableContents := make(map[string]string, len(rows))
	var (
		hasGVMemLimit   bool
		gvMemLimitName  string
		gvMemLimitVal   string
		gvMemLimitRowID int64
		state           memory.EmbeddedMemoryLimitPersistState
		stateComment    string
		tidbRowID       int64
		hasState        bool
	)
	for _, row := range rows {
		src := row.GetInt64(0)
		if src == 0 {
			name := row.GetString(1)
			val := ""
			if !row.IsNull(2) {
				val = row.GetString(2)
			}
			tableContents[name] = val
			if strings.EqualFold(name, vardef.TiDBServerMemoryLimit) {
				hasGVMemLimit = true
				gvMemLimitName = name
				gvMemLimitVal = val
				if !gvTblInfo.IsCommonHandle {
					gvMemLimitRowID = row.GetInt64(4)
				}
			}
			continue
		}
		if !row.IsNull(2) {
			raw := row.GetString(2)
			if raw != "" {
				decoded, decErr := memory.DecodeEmbeddedMemoryLimitPersistState(raw)
				if decErr != nil {
					return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, decErr
				}
				state = decoded
				if !row.IsNull(3) {
					stateComment = row.GetString(3)
				}
				if !tidbTblInfo.IsCommonHandle {
					tidbRowID = row.GetInt64(4)
				}
				hasState = true
			}
		}
	}
	if !hasState {
		ReconcileLocalEmbeddedPendingWritersFromState(snapTS, state, false)
		return tableContents, state, false, false, nil
	}
	tipOwnsLive := false
	if len(state.Pending) > 0 {
		if do.store == nil {
			if hasGVMemLimit {
				tip := state.Pending[len(state.Pending)-1]
				tipKeyHex := tip.ActiveKeyHex
				if tipKeyHex == "" {
					tipKeyHex = tip.OrigKeyHex
				}
				if tipKey, decErr := hex.DecodeString(tipKeyHex); decErr == nil && len(tipKey) > 0 &&
					tablecodec.DecodeTableID(tipKey) == gvTblInfo.ID && gvMemLimitVal == tip.Val {
					tipOwnsLive = true
				}
			}
		} else {
			var curLiveKey kv.Key
			if hasGVMemLimit {
				var keyErr error
				curLiveKey, keyErr = EncodeSystemTableVarRowKey(sctx, gvTblInfo, gvMemLimitName, gvMemLimitRowID)
				if keyErr != nil {
					return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, keyErr
				}
			}
			stateKey, skErr := EncodeEmbeddedMemoryLimitStateRowKey(sctx, tidbTblInfo, tidbRowID)
			if skErr != nil {
				return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, skErr
			}
			snap := do.store.GetSnapshot(kv.NewVersion(snapTS))
			if hErr := HydrateEmbeddedMemoryLimitTipFromStateKey(ctx, snap, stateKey, stateComment, &state, hasGVMemLimit, gvTblInfo.ID, curLiveKey); hErr != nil {
				return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, hErr
			}
			if hasGVMemLimit {
				tip := state.Pending[len(state.Pending)-1]
				owns, _, ownsErr := OwnsPendingEntryLiveRowAtSnapshot(ctx, snap, tip, hasGVMemLimit, gvMemLimitVal, gvTblInfo.ID, curLiveKey)
				if ownsErr != nil {
					return nil, memory.EmbeddedMemoryLimitPersistState{}, false, false, ownsErr
				}
				tipOwnsLive = owns
			}
		}
	}
	ReconcileLocalEmbeddedPendingWritersFromState(snapTS, state, true)
	return tableContents, state, true, tipOwnsLive, nil
}

type embeddedLimitRebuildCandidate struct {
	commitTS uint64
	val      string
}

// EmbeddedLimitPublishSnapshot records the publication generation and the
// pre-candidate runtime snapshot captured under rebuildLock and
// LockEmbeddedServerMemoryLimitPublish when RebuildSysVarCacheSyncForEmbeddedLimit
// applied a candidate locally. PublishSeq is 0 if the candidate was not applied.
type EmbeddedLimitPublishSnapshot struct {
	PublishSeq     uint64
	EffectiveVal   string
	PrevOrigin     string
	PrevLimitBytes uint64
}

// RebuildSysVarCacheSync synchronously rebuilds the local sysvar cache and
// returns both any tidb_server_memory_limit SetGlobal hook error and any
// cache-rebuild infrastructure error.
func (do *Domain) RebuildSysVarCacheSync(ctx sessionctx.Context) (memLimitErr error, err error) {
	_, memLimitErr, err = do.rebuildSysVarCacheInternal(ctx, nil)
	return memLimitErr, err
}

// RebuildSysVarCacheSyncForEmbeddedLimit synchronously validates and publishes
// an in-flight SET GLOBAL tidb_server_memory_limit candidate under rebuildLock
// before confirmation, honoring any strictly newer already-confirmed baseline
// and returning the local publication generation snapshot for safe conditional
// fallback if confirmation and compensation rebuilds later fail.
func (do *Domain) RebuildSysVarCacheSyncForEmbeddedLimit(
	ctx sessionctx.Context,
	candidateTS uint64,
	candidateVal string,
) (snap EmbeddedLimitPublishSnapshot, memLimitErr error, err error) {
	return do.rebuildSysVarCacheInternal(ctx, &embeddedLimitRebuildCandidate{
		commitTS: candidateTS,
		val:      candidateVal,
	})
}

// HealRejectedEmbeddedMemoryLimitForTest invokes healRejectedEmbeddedMemoryLimit
// directly to simulate an independent cluster node healing rejected state
// without sharing this Domain's local rebuildLock.
func (do *Domain) HealRejectedEmbeddedMemoryLimitForTest() (resolvedOverride bool, resolvedHad bool, resolvedVal string, err error) {
	return do.healRejectedEmbeddedMemoryLimit(nil, false)
}

// FetchTableValuesAndEmbeddedLimitStateUnionForTest invokes
// fetchTableValuesAndEmbeddedLimitStateUnion directly so tests can verify full
// ownership proof (H5 + I8 + fail-closed lookup) on the UNION fallback path.
func (do *Domain) FetchTableValuesAndEmbeddedLimitStateUnionForTest(
	sctx sessionctx.Context,
) (map[string]string, memory.EmbeddedMemoryLimitPersistState, bool, bool, error) {
	return do.fetchTableValuesAndEmbeddedLimitStateUnion(sctx)
}

// rebuildSysVarCache rebuilds the sysvar cache both globally and for session vars.
// It needs to be called when sysvars are added or removed.
func (do *Domain) rebuildSysVarCache(ctx sessionctx.Context) error {
	_, _, err := do.rebuildSysVarCacheInternal(ctx, nil)
	return err
}

func (do *Domain) healRejectedEmbeddedMemoryLimit(
	sctx sessionctx.Context,
	borrowedFromPool bool,
) (resolvedOverride bool, resolvedHad bool, resolvedVal string, err error) {
	if !memory.IsEmbeddedMemoryBudgetActive() {
		return false, false, "", nil
	}
	healCtx := sctx
	if !borrowedFromPool && do.sysSessionPool != nil {
		res, getErr := do.sysSessionPool.Get()
		if getErr != nil {
			return false, false, "", getErr
		}
		if res != nil {
			defer do.sysSessionPool.Put(res)
			healCtx = res.(sessionctx.Context)
		}
	}

	sqlExec := healCtx.GetSQLExecutor()
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnSysVar)
	execStmt := func(sql string, args ...any) (sqlexec.RecordSet, error) {
		return sqlExec.ExecuteInternal(ctx, sql, args...)
	}

	if rs, err := execStmt("BEGIN PESSIMISTIC"); err != nil {
		return false, false, "", err
	} else if rs != nil {
		_ = rs.Close()
	}
	committed := false
	defer func() {
		if !committed {
			if rbRS, rbErr := execStmt("ROLLBACK"); rbErr == nil && rbRS != nil {
				_ = rbRS.Close()
			}
		}
	}()

	hasLiveRow, curVal, curLiveKey, gvTableID, err := LockGlobalVariablesRowForUpdate(ctx, healCtx, do.safeInfoSchema(), vardef.TiDBServerMemoryLimit)
	if err != nil {
		return false, false, "", err
	}

	state, stateKey, stateComment, hasState, err := LoadEmbeddedMemoryLimitStateForUpdate(ctx, healCtx, do.safeInfoSchema())
	if err != nil {
		return false, false, "", err
	}
	forUpdateTS := healCtx.GetSessionVars().TxnCtx.GetForUpdateTS()
	if forUpdateTS == 0 {
		forUpdateTS = healCtx.GetSessionVars().TxnCtx.StartTS
	}
	if !hasState {
		ReconcileLocalEmbeddedPendingWritersFromState(forUpdateTS, state, false)
		return true, hasLiveRow, curVal, nil
	}
	if len(state.Pending) == 0 {
		// Another healer, confirmation, or rollback already cleared Pending
		// between our T1 snapshot and this pessimistic T2 read; return the
		// authoritative live global_variables row so the caller does not
		// fall back to stale T1 state.
		ReconcileLocalEmbeddedPendingWritersFromState(forUpdateTS, state, true)
		return true, hasLiveRow, curVal, nil
	}

	if forUpdateTS == 0 {
		return false, false, "", fmt.Errorf("missing transaction snapshot ts while healing rejected %s", vardef.TiDBServerMemoryLimit)
	}
	snap := do.store.GetSnapshot(kv.NewVersion(forUpdateTS))
	if err := HydrateEmbeddedMemoryLimitTipFromStateKey(ctx, snap, stateKey, stateComment, &state, hasLiveRow, gvTableID, curLiveKey); err != nil {
		return false, false, "", err
	}
	ReconcileLocalEmbeddedPendingWritersFromState(forUpdateTS, state, true)

	tip := state.Pending[len(state.Pending)-1]
	ownsLiveTip, tipLiveCommitTS, ownsErr := OwnsPendingEntryLiveRowAtSnapshot(ctx, snap, tip, hasLiveRow, curVal, gvTableID, curLiveKey)
	if ownsErr != nil {
		return false, false, "", ownsErr
	}
	if !tip.Rejected {
		// A non-rejected pending tip is now active at T2. Only mask with
		// Accepted baseline if the tip still owns the current live row.
		if ownsLiveTip {
			return true, state.AcceptedHad, state.AcceptedVal, nil
		}
		return true, hasLiveRow, curVal, nil
	}
	if !ownsLiveTip {
		// External SQL modified, deleted, or replaced the physical table of the
		// rejected row; clear Pending without clobbering the external state and
		// return the authoritative live row to the caller so tableContents never
		// retains the stale rejected value from snapshot T1.
		clearedPending := state.Pending
		nextState := memory.EmbeddedMemoryLimitPersistState{
			AcceptedHad: hasLiveRow,
			AcceptedVal: curVal,
			AcceptedTS:  state.AcceptedTS,
		}
		if _, sErr := SaveEmbeddedMemoryLimitStateOnlyInTxn(ctx, healCtx, state.StateSeq, nextState); sErr != nil {
			return false, false, "", sErr
		}
		if rs, cErr := execStmt("COMMIT"); cErr != nil {
			return false, false, "", cErr
		} else if rs != nil {
			_ = rs.Close()
		}
		committed = true
		memory.UnregisterLocalEmbeddedPendingWriters(clearedPending)
		return true, hasLiveRow, curVal, nil
	}

	rem := state.Pending
	var poppedRejected []memory.PendingEmbeddedMemoryLimitEntry
	for len(rem) > 0 && rem[len(rem)-1].Rejected {
		poppedRejected = append(poppedRejected, rem[len(rem)-1])
		rem = rem[:len(rem)-1]
	}
	wroteGV := false
	restoredTipNeedsBind := false
	restoredTipKeyHex := ""
	if len(rem) > 0 {
		target := &rem[len(rem)-1]
		target.ActiveKeyHex = tip.ActiveKeyHex
		target.Restored = true
		if target.Val == tip.Val {
			// Row value is unchanged; keep exact commitTS without a no-op UPDATE.
			target.ActiveCommitTS = tipLiveCommitTS
		} else {
			rs, uErr := execStmt(
				`UPDATE %n.%n SET VARIABLE_VALUE = %? WHERE VARIABLE_NAME = %? AND CAST(VARIABLE_VALUE AS BINARY) = CAST(%? AS BINARY)`,
				mysql.SystemDB,
				mysql.GlobalVariablesTable,
				target.Val,
				vardef.TiDBServerMemoryLimit,
				tip.Val,
			)
			if uErr != nil {
				return false, false, "", uErr
			}
			if rs != nil {
				_ = rs.Close()
			}
			if healCtx.GetSessionVars().StmtCtx.AffectedRows() > 0 {
				wroteGV = true
				target.ActiveCommitTS = 0
				restoredTipNeedsBind = true
				restoredTipKeyHex = target.ActiveKeyHex
			} else {
				target.ActiveCommitTS = tipLiveCommitTS
			}
		}
		state.Pending = rem
	} else {
		if state.AcceptedHad {
			if state.AcceptedVal != tip.Val {
				rs, uErr := execStmt(
					`UPDATE %n.%n SET VARIABLE_VALUE = %? WHERE VARIABLE_NAME = %? AND CAST(VARIABLE_VALUE AS BINARY) = CAST(%? AS BINARY)`,
					mysql.SystemDB,
					mysql.GlobalVariablesTable,
					state.AcceptedVal,
					vardef.TiDBServerMemoryLimit,
					tip.Val,
				)
				if uErr != nil {
					return false, false, "", uErr
				}
				if rs != nil {
					_ = rs.Close()
				}
				wroteGV = healCtx.GetSessionVars().StmtCtx.AffectedRows() > 0
			}
		} else {
			rs, dErr := execStmt(
				`DELETE FROM %n.%n WHERE VARIABLE_NAME = %? AND CAST(VARIABLE_VALUE AS BINARY) = CAST(%? AS BINARY)`,
				mysql.SystemDB,
				mysql.GlobalVariablesTable,
				vardef.TiDBServerMemoryLimit,
				tip.Val,
			)
			if dErr != nil {
				return false, false, "", dErr
			}
			if rs != nil {
				_ = rs.Close()
			}
			wroteGV = healCtx.GetSessionVars().StmtCtx.AffectedRows() > 0
		}
		state.Pending = nil
	}

	var savedSeq uint64
	if wroteGV {
		savedSeq, err = SaveEmbeddedMemoryLimitStateInTxn(ctx, healCtx, state.StateSeq, state)
	} else {
		savedSeq, err = SaveEmbeddedMemoryLimitStateOnlyInTxn(ctx, healCtx, state.StateSeq, state)
	}
	if err != nil {
		return false, false, "", err
	}
	innerTxn, _ := healCtx.Txn(false)
	if rs, err := execStmt("COMMIT"); err != nil {
		return false, false, "", err
	} else if rs != nil {
		_ = rs.Close()
	}
	committed = true
	memory.UnregisterLocalEmbeddedPendingWriters(poppedRejected)
	if restoredTipNeedsBind {
		healCommitTS := healCtx.GetSessionVars().LastCommitTS
		if healCommitTS == 0 && innerTxn != nil {
			healCommitTS = innerTxn.CommitTS()
		}
		if bindErr := BindEmbeddedMemoryLimitTipCommitTS(ctx, healCtx, do.safeInfoSchema(), savedSeq, restoredTipKeyHex, healCommitTS); bindErr != nil {
			logutil.BgLogger().Warn("bind restored embedded memory limit tip commitTS after heal failed", zap.Error(bindErr))
		}
	}
	return true, state.AcceptedHad, state.AcceptedVal, nil
}

func (do *Domain) resolveEmbeddedMemoryLimitTableValues(
	sctx sessionctx.Context,
	borrowedFromPool bool,
	tableContents map[string]string,
	state memory.EmbeddedMemoryLimitPersistState,
	hasState bool,
	tipOwnsLive bool,
	candidate *embeddedLimitRebuildCandidate,
) (candidateSelected bool, err error) {
	if !memory.IsEmbeddedMemoryBudgetActive() {
		return false, nil
	}
	applyAccepted := func(st memory.EmbeddedMemoryLimitPersistState) {
		if st.AcceptedHad {
			tableContents[vardef.TiDBServerMemoryLimit] = st.AcceptedVal
		} else {
			delete(tableContents, vardef.TiDBServerMemoryLimit)
		}
	}
	if candidate != nil {
		if hasState && state.AcceptedTS > candidate.commitTS {
			applyAccepted(state)
			return false, nil
		}
		tableContents[vardef.TiDBServerMemoryLimit] = candidate.val
		return true, nil
	}
	if !hasState || len(state.Pending) == 0 {
		return false, nil
	}
	tip := state.Pending[len(state.Pending)-1]
	curVal, hasCur := tableContents[vardef.TiDBServerMemoryLimit]
	if !hasCur || curVal != tip.Val {
		return false, nil
	}
	if tip.Rejected {
		if hook := embeddedSysVarBeforeHealRejectedHook.Load(); hook != nil {
			(*hook)()
		}
		resolvedOverride, resolvedHad, resolvedVal, healErr := do.healRejectedEmbeddedMemoryLimit(sctx, borrowedFromPool)
		if healErr != nil {
			logutil.BgLogger().Warn("heal rejected embedded memory limit during sysvar cache rebuild failed", zap.Error(healErr))
		} else if resolvedOverride {
			if resolvedHad {
				tableContents[vardef.TiDBServerMemoryLimit] = resolvedVal
			} else {
				delete(tableContents, vardef.TiDBServerMemoryLimit)
			}
			return false, nil
		}
	}
	if !tipOwnsLive {
		// Physical mysql.global_variables table was swapped or its live row was
		// externally rewritten; do NOT mask the live row with stale AcceptedVal.
		return false, nil
	}
	applyAccepted(state)
	return false, nil
}

func (do *Domain) rebuildSysVarCacheInternal(
	ctx sessionctx.Context,
	candidate *embeddedLimitRebuildCandidate,
) (publishSnap EmbeddedLimitPublishSnapshot, memLimitErr error, err error) {
	borrowedFromPool := false
	if ctx == nil {
		res, err := do.sysSessionPool.Get()
		if err != nil {
			return EmbeddedLimitPublishSnapshot{}, nil, err
		}
		defer do.sysSessionPool.Put(res)
		ctx = res.(sessionctx.Context)
		borrowedFromPool = true
	}
	// Only one rebuild can be in progress at a time, this prevents a lost update race
	// where an earlier fetchTableValues() finishes last.
	do.sysVarCache.rebuildLock.Lock()
	defer do.sysVarCache.rebuildLock.Unlock()
	tableContents, state, hasState, tipOwnsLive, err := do.fetchTableValuesAndEmbeddedLimitState(ctx, borrowedFromPool, candidate == nil)
	if err != nil {
		return EmbeddedLimitPublishSnapshot{}, nil, err
	}
	candidateSelected, err := do.resolveEmbeddedMemoryLimitTableValues(ctx, borrowedFromPool, tableContents, state, hasState, tipOwnsLive, candidate)
	if err != nil {
		return EmbeddedLimitPublishSnapshot{}, nil, err
	}

	var (
		prevOrigin       string
		prevLimitBytes   uint64
		prePublishSeq    uint64
		memLimitHookRan  bool
		candidateApplied bool
	)

	newSessionCache, newGlobalCache := variable.SysVarCacheValues(tableContents)
	for _, sv := range variable.GetSysVars() {
		sVal, ok := newGlobalCache[sv.Name]
		// Call the SetGlobal func for this sysvar if it exists.
		// SET GLOBAL only calls the SetGlobal func on the calling instances.
		// This ensures it is run on all tidb servers.
		// This does not apply to INSTANCE scoped vars (HasGlobalScope() is false)
		if ok && sv.SetGlobal != nil && !sv.SkipSysvarCache() {
			sVal = sv.ValidateWithRelaxedValidation(ctx.GetSessionVars(), sVal, vardef.ScopeGlobal)
			if sv.Name == vardef.TiDBServerMemoryLimit && memory.IsEmbeddedMemoryBudgetActive() {
				memory.LockEmbeddedServerMemoryLimitPublish()
				prevOrigin = memory.ServerMemoryLimitOriginText.Load()
				prevLimitBytes = memory.ServerMemoryLimit.Load()
				prePublishSeq = memory.CurrentEmbeddedServerMemoryLimitPublishSeq()
				_, pinnedNow := memory.EmbeddedInstanceServerMemoryLimit()
				candidateApplied = candidateSelected && !sv.IsInitedFromConfig && !pinnedNow
				memory.UnlockEmbeddedServerMemoryLimitPublish()
				memLimitHookRan = true
			}
			hookErr := sv.SetGlobal(context.Background(), ctx.GetSessionVars(), sVal)
			if hookErr != nil {
				logutil.BgLogger().Error(fmt.Sprintf("load global variable %s error", sv.Name), zap.Error(hookErr))
				if sv.Name == vardef.TiDBServerMemoryLimit {
					memLimitErr = hookErr
					candidateApplied = false
					if memory.IsEmbeddedMemoryBudgetActive() {
						effective := memory.ServerMemoryLimitOriginText.Load()
						newGlobalCache[sv.Name] = effective
						if _, hasSession := newSessionCache[sv.Name]; hasSession {
							newSessionCache[sv.Name] = effective
						}
					}
				}
			} else if sv.Name == vardef.TiDBServerMemoryLimit && memory.IsEmbeddedMemoryBudgetActive() {
				effective := memory.ServerMemoryLimitOriginText.Load()
				newGlobalCache[sv.Name] = effective
				if _, hasSession := newSessionCache[sv.Name]; hasSession {
					newSessionCache[sv.Name] = effective
				}
			}
		}
	}

	logutil.BgLogger().Debug("rebuilding sysvar cache")

	if memory.IsEmbeddedMemoryBudgetActive() {
		memory.LockEmbeddedServerMemoryLimitPublish()
		defer memory.UnlockEmbeddedServerMemoryLimitPublish()
		effective := memory.ServerMemoryLimitOriginText.Load()
		if _, hasMemLimit := newGlobalCache[vardef.TiDBServerMemoryLimit]; hasMemLimit {
			newGlobalCache[vardef.TiDBServerMemoryLimit] = effective
			if _, hasSession := newSessionCache[vardef.TiDBServerMemoryLimit]; hasSession {
				newSessionCache[vardef.TiDBServerMemoryLimit] = effective
			}
		}
		if memLimitHookRan && memLimitErr == nil {
			curSeq := memory.CurrentEmbeddedServerMemoryLimitPublishSeq()
			if curSeq == prePublishSeq {
				curSeq = memory.NextEmbeddedServerMemoryLimitPublishSeq()
			}
			if candidateApplied {
				publishSnap = EmbeddedLimitPublishSnapshot{
					PublishSeq:     curSeq,
					EffectiveVal:   effective,
					PrevOrigin:     prevOrigin,
					PrevLimitBytes: prevLimitBytes,
				}
			}
		}
	}

	do.sysVarCache.Lock()
	defer do.sysVarCache.Unlock()
	do.sysVarCache.session = newSessionCache
	do.sysVarCache.global = newGlobalCache
	do.infoCache.ReSize(int(vardef.SchemaVersionCacheLimit.Load()))
	return publishSnap, memLimitErr, nil
}
