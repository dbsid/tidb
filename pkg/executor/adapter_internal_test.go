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

package executor

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	pingcaperrors "github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/pingcap/tidb/pkg/util/topsql"
	topsqlmock "github.com/pingcap/tidb/pkg/util/topsql/collector/mock"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	"github.com/pingcap/tidb/pkg/util/topsql/stmtstats"
	"github.com/stretchr/testify/require"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	clientkv "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/pd/client/opt"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

type stmtStatsTestContext struct {
	*mock.Context
	stmtStats *stmtstats.StatementStats
}

type maxExecutionTimeTestContext struct {
	*mock.Context
	processInfo *sessmgr.ProcessInfo
}

func (c *maxExecutionTimeTestContext) ShowProcess() *sessmgr.ProcessInfo {
	return c.processInfo
}

type sharedLockMemBufferForTest struct {
	kv.MemBuffer
	getLocal func(key []byte) ([]byte, error)
	rLocks   int
	rUnlocks int
}

func (m *sharedLockMemBufferForTest) GetLocal(_ context.Context, key []byte) ([]byte, error) {
	return m.getLocal(key)
}

func (m *sharedLockMemBufferForTest) RLock() {
	m.rLocks++
}

func (m *sharedLockMemBufferForTest) RUnlock() {
	m.rUnlocks++
}

type sharedLockTxnForTest struct {
	kv.Transaction
	memBuffer kv.MemBuffer
}

func (t *sharedLockTxnForTest) GetMemBuffer() kv.MemBuffer {
	return t.memBuffer
}

func (c *stmtStatsTestContext) GetStmtStats() *stmtstats.StatementStats {
	return c.stmtStats
}

func resetTopProfilingStateForTest(t *testing.T) {
	t.Helper()
	topsqlstate.DisableTopSQL()
	for topsqlstate.TopRUEnabled() {
		topsqlstate.DisableTopRU()
	}
	t.Cleanup(func() {
		topsqlstate.DisableTopSQL()
		for topsqlstate.TopRUEnabled() {
			topsqlstate.DisableTopRU()
		}
	})
}

func newExecStmtWithStmtStatsForTest(goCtx context.Context, t *testing.T) (*ExecStmt, *stmtstats.StatementStats) {
	t.Helper()

	stats := stmtstats.CreateStatementStats()
	t.Cleanup(stats.SetFinished)

	sctx := mock.NewContext()
	sctx.GetSessionVars().User = &auth.UserIdentity{Username: "u1", Hostname: "%"}
	sc := sctx.GetSessionVars().StmtCtx
	sc.OriginalSQL = "select * from t where a = 1"
	_, sqlDigest := sc.SQLDigest()
	require.NotNil(t, sqlDigest)
	const normalizedPlan = "TableReader(table:t)->Selection(eq(test.t.a, ?))"
	planDigest := parser.NewDigest([]byte("topru-plan-digest"))
	sc.SetPlanDigest(normalizedPlan, planDigest)

	return &ExecStmt{
		Ctx: &stmtStatsTestContext{
			Context:   sctx,
			stmtStats: stats,
		},
		GoCtx: goCtx,
	}, stats
}

func newFinishedRecordSetForTest() *recordSet {
	ft := types.NewFieldType(mysql.TypeLonglong)
	return &recordSet{
		schema: expression.NewSchema(&expression.Column{RetType: ft}),
		stmt:   &ExecStmt{Ctx: mock.NewContext()},
	}
}

func TestRecordSetNewChunkAfterFinish(t *testing.T) {
	rs := newFinishedRecordSetForTest()

	req := rs.NewChunk(nil)
	require.NotNil(t, req)
	require.Equal(t, 1, req.NumCols())

	req = rs.NewChunk(chunk.NewAllocator())
	require.NotNil(t, req)
	require.Equal(t, 1, req.NumCols())
}

func TestRecordSetNextAfterFinish(t *testing.T) {
	rs := newFinishedRecordSetForTest()

	err := rs.Next(context.Background(), chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, 1))
	require.Error(t, err)
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(err), err)
}

func TestCheckMaxExecutionTimeExceededPreservesPendingKillReason(t *testing.T) {
	sctx := &maxExecutionTimeTestContext{
		Context: mock.NewContext(),
		processInfo: &sessmgr.ProcessInfo{
			Time:             time.Now().Add(-time.Hour),
			MaxExecutionTime: 1,
		},
	}
	sctx.GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)

	err := checkMaxExecutionTimeExceeded(sctx)
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(err), err)
}

func ruKeyForStmt(t *testing.T, stmt *ExecStmt) stmtstats.RUKey {
	t.Helper()

	sqlDigest, planDigest := stmt.getSQLPlanDigest()
	require.NotNil(t, sqlDigest)
	require.NotNil(t, planDigest)
	return stmtstats.RUKey{
		User:       stmt.Ctx.GetSessionVars().User.String(),
		SQLDigest:  stmtstats.BinaryDigest(sqlDigest),
		PlanDigest: stmtstats.BinaryDigest(planDigest),
	}
}

func TestMoveWrittenSharedLockKeysToExclusive(t *testing.T) {
	injectedErr := errors.New("injected get local error")

	tests := []struct {
		name              string
		exclusiveKeys     []kv.Key
		sharedKeys        []kv.Key
		writtenKeys       map[string]struct{}
		getLocalErrors    map[string]error
		wantExclusiveKeys []kv.Key
		wantSharedKeys    []kv.Key
		wantErr           error
	}{
		{
			name:              "no shared keys",
			exclusiveKeys:     []kv.Key{kv.Key("exclusive")},
			wantExclusiveKeys: []kv.Key{kv.Key("exclusive")},
		},
		{
			name:          "deduplicate exclusive and promote written keys",
			exclusiveKeys: []kv.Key{kv.Key("exclusive")},
			sharedKeys: []kv.Key{
				kv.Key("exclusive"),
				kv.Key("written"),
				kv.Key("shared"),
			},
			writtenKeys: map[string]struct{}{
				"written": {},
			},
			wantExclusiveKeys: []kv.Key{kv.Key("exclusive"), kv.Key("written")},
			wantSharedKeys:    []kv.Key{kv.Key("shared")},
		},
		{
			name: "propagate get local error",
			sharedKeys: []kv.Key{
				kv.Key("bad"),
			},
			getLocalErrors: map[string]error{
				"bad": injectedErr,
			},
			wantErr: injectedErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			memBuffer := &sharedLockMemBufferForTest{
				getLocal: func(key []byte) ([]byte, error) {
					if err, ok := tt.getLocalErrors[string(key)]; ok {
						return nil, err
					}
					if _, ok := tt.writtenKeys[string(key)]; ok {
						return []byte("value"), nil
					}
					return nil, kv.ErrNotExist
				},
			}
			txn := &sharedLockTxnForTest{memBuffer: memBuffer}

			exclusiveKeys, sharedKeys, err := moveWrittenSharedLockKeysToExclusive(
				context.Background(),
				txn,
				tt.exclusiveKeys,
				tt.sharedKeys,
			)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.Nil(t, exclusiveKeys)
				require.Nil(t, sharedKeys)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.wantExclusiveKeys, exclusiveKeys)
				require.Equal(t, tt.wantSharedKeys, sharedKeys)
			}
			if len(tt.sharedKeys) > 0 {
				require.Equal(t, 1, memBuffer.rLocks)
				require.Equal(t, 1, memBuffer.rUnlocks)
			} else {
				require.Zero(t, memBuffer.rLocks)
				require.Zero(t, memBuffer.rUnlocks)
			}
		})
	}
}

// TestObserveStmtBeginOnTopProfiling verifies SQL and plan registration on profiling begin.
func TestObserveStmtBeginOnTopProfiling(t *testing.T) {
	topsqlstate.DisableTopSQL()
	for topsqlstate.TopRUEnabled() {
		topsqlstate.DisableTopRU()
	}
	topsqlstate.EnableTopRU()
	t.Cleanup(func() {
		topsqlstate.DisableTopSQL()
		for topsqlstate.TopRUEnabled() {
			topsqlstate.DisableTopRU()
		}
	})

	topCollector := topsqlmock.NewTopSQLCollector()
	topsql.SetupTopProfilingForTest(topCollector)

	sctx := mock.NewContext()
	sc := sctx.GetSessionVars().StmtCtx
	sc.OriginalSQL = "select * from t where a = 1"
	normalizedSQL, sqlDigest := sc.SQLDigest()
	require.NotNil(t, sqlDigest)
	const normalizedPlan = "TableReader(table:t)->Selection(eq(test.t.a, ?))"
	planDigest := parser.NewDigest([]byte("topru-plan-digest"))
	sc.SetPlanDigest(normalizedPlan, planDigest)

	stmt := &ExecStmt{
		Ctx:   sctx,
		GoCtx: context.Background(),
	}
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())

	require.Equal(t, normalizedSQL, topCollector.GetSQL(sqlDigest.Bytes()))
	require.Equal(t, normalizedPlan, topCollector.GetPlan(planDigest.Bytes()))
}

// TestObserveStmtFinishedOnTopProfiling verifies stale RU exec context is cleared
// before the first tick after re-enable.
// Flow: begin-on -> disable -> finish -> re-enable -> tick-before-new-begin
func TestObserveStmtFinishedOnTopProfiling(t *testing.T) {
	resetTopProfilingStateForTest(t)
	topsqlstate.EnableTopRU()

	ru := util.NewRUDetailsWith(0, 0, 0)
	stmt, stats := newExecStmtWithStmtStatsForTest(context.WithValue(context.Background(), util.RUDetailsCtxKey, ru), t)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())
	key := ruKeyForStmt(t, stmt)

	ru.Merge(util.NewRUDetailsWith(10, 0, 0))
	topsqlstate.DisableTopSQL()
	for topsqlstate.TopRUEnabled() {
		topsqlstate.DisableTopRU()
	}

	stmt.Ctx.GetSessionVars().StartTime = time.Now().Add(-time.Second)
	stmt.observeStmtFinishedForTopProfiling()

	topsqlstate.EnableTopRU()
	m := stats.MergeRUInto()
	require.Len(t, m, 1)
	incr, ok := m[key]
	require.True(t, ok)
	require.Equal(t, uint64(1), incr.ExecCount)
	require.InDelta(t, 0.0, incr.TotalRU, 1e-9)

	// Use a non-zero sentinel RU bump (5 is arbitrary) to prove stale execCtx
	// has been cleared; otherwise the next MergeRUInto would leak a positive delta.
	ru.Merge(util.NewRUDetailsWith(5, 0, 0))
	require.Len(t, stats.MergeRUInto(), 0)
}

// TestObserveStmtFinishedOnTopProfilingDoes verifies stale baseline is not reused
// across TopRU toggle windows.
// Flow: begin-on -> disable -> finish -> begin-off(same key) -> re-enable -> finish-on
func TestObserveStmtFinishedOnTopProfilingDoes(t *testing.T) {
	resetTopProfilingStateForTest(t)
	topsqlstate.EnableTopRU()

	ruA := util.NewRUDetailsWith(0, 0, 0)
	stmt, stats := newExecStmtWithStmtStatsForTest(context.WithValue(context.Background(), util.RUDetailsCtxKey, ruA), t)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())
	key := ruKeyForStmt(t, stmt)

	ruA.Merge(util.NewRUDetailsWith(10, 0, 0))
	topsqlstate.DisableTopSQL()
	for topsqlstate.TopRUEnabled() {
		topsqlstate.DisableTopRU()
	}

	stmt.Ctx.GetSessionVars().StartTime = time.Now().Add(-time.Second)
	stmt.observeStmtFinishedForTopProfiling()

	// TopRU is still disabled here; begin-off must not create/reuse an RU execCtx.
	ruB := util.NewRUDetailsWith(20, 0, 0)
	stmt.GoCtx = context.WithValue(context.Background(), util.RUDetailsCtxKey, ruB)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())

	topsqlstate.EnableTopRU()
	stmt.Ctx.GetSessionVars().StartTime = time.Now().Add(-time.Second)
	stmt.observeStmtFinishedForTopProfiling()

	// Expect only the begin-based execution count and no RU delta from stale baseline.
	m := stats.MergeRUInto()
	require.Len(t, m, 1)
	incr, ok := m[key]
	require.True(t, ok)
	require.Equal(t, uint64(1), incr.ExecCount)
	require.InDelta(t, 0.0, incr.TotalRU, 1e-9)
}

// TestObserveStmtFinishedOnTopProfilingKeeps verifies TopSQL-only finish stats are
// preserved when TopRU is disabled.
// Flow: begin(topSQL-on/topRU-off) -> finish -> verify duration/network-out stats
func TestObserveStmtFinishedOnTopProfilingKeeps(t *testing.T) {
	resetTopProfilingStateForTest(t)
	topsqlstate.EnableTopSQL()

	stmt, stats := newExecStmtWithStmtStatsForTest(context.Background(), t)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())

	vars := stmt.Ctx.GetSessionVars()
	vars.OutPacketBytes.Store(123)
	vars.StartTime = time.Now().Add(-time.Second)

	stmt.observeStmtFinishedForTopProfiling()

	data := stats.Take()
	require.Len(t, data, 1)
	for _, item := range data {
		require.Equal(t, uint64(1), item.ExecCount)
		require.Equal(t, uint64(1), item.DurationCount)
		require.Greater(t, item.SumDurationNs, uint64(0))
		require.Equal(t, uint64(123), item.NetworkOutBytes)
	}
}

// TestObserveStmtFinishedOnTopProfilingIgnores verifies unexpected RUDetails
// context types do not panic and keep TopRU sampling stable.
// Flow: begin(topRU-on, bad RUDetails type) -> finish -> no panic -> zero RU delta
func TestObserveStmtFinishedOnTopProfilingIgnores(t *testing.T) {
	resetTopProfilingStateForTest(t)
	topsqlstate.EnableTopRU()

	stmt, stats := newExecStmtWithStmtStatsForTest(context.WithValue(context.Background(), util.RUDetailsCtxKey, "bad-type"), t)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())
	key := ruKeyForStmt(t, stmt)

	stmt.Ctx.GetSessionVars().StartTime = time.Now().Add(-time.Second)
	require.NotPanics(t, func() {
		stmt.observeStmtFinishedForTopProfiling()
	})

	m := stats.MergeRUInto()
	require.Len(t, m, 1)
	incr, ok := m[key]
	require.True(t, ok)
	require.Equal(t, uint64(1), incr.ExecCount)
	require.InDelta(t, 0.0, incr.TotalRU, 1e-9)
}

func TestRUDetailsForStatementLogPreservesUnfinalizedRU(t *testing.T) {
	ctx := mock.NewContext()
	ctx.BindDomainAndSchValidator(newMockDomainWithRUVersion(t, rmclient.RUVersionV2), nil)
	stmt := &ExecStmt{Ctx: ctx}
	ruDetails := util.NewRUDetailsWith(11, 7, 20*time.Millisecond)

	unfinalized := stmt.ruDetailsForStatementLog(ruDetails, nil)
	require.Same(t, ruDetails, unfinalized)
	require.Equal(t, 11.0, unfinalized.RRU())
	require.Equal(t, 7.0, unfinalized.WRU())

	finalizedZero := stmt.ruDetailsForStatementLog(ruDetails, []float64{0})
	require.NotSame(t, ruDetails, finalizedZero)
	require.Zero(t, finalizedZero.RRU())
	require.Zero(t, finalizedZero.WRU())
	require.Equal(t, 20*time.Millisecond, finalizedZero.RUWaitDuration())
}

type mockResourceGroupProvider struct {
	rmclient.ResourceGroupProvider
	config *rmclient.Config
}

func newMockResourceGroupProvider(t *testing.T, config *rmclient.Config) *mockResourceGroupProvider {
	t.Helper()
	baseProvider, ok := infosync.NewMockResourceManagerClient(1).(rmclient.ResourceGroupProvider)
	require.True(t, ok)
	return &mockResourceGroupProvider{
		ResourceGroupProvider: baseProvider,
		config:                config,
	}
}

func newMockDomainWithRUVersion(t *testing.T, version rmclient.RUVersion) *domain.Domain {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	cfg := rmclient.DefaultConfig()
	cfg.RUVersionPolicy = &rmclient.RUVersionPolicy{Default: version}
	provider := newMockResourceGroupProvider(t, cfg)
	controller, err := rmclient.NewResourceGroupController(ctx, 1, provider, nil, 1)
	require.NoError(t, err)

	do := domain.NewMockDomain()
	do.SetResourceGroupsController(controller)
	return do
}

func (m *mockResourceGroupProvider) Get(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	value, err := json.Marshal(m.config)
	if err != nil {
		return nil, err
	}
	return &meta_storagepb.GetResponse{
		Kvs: []*meta_storagepb.KeyValue{{Value: value}},
	}, nil
}

var _ rmclient.ResourceGroupProvider = (*mockResourceGroupProvider)(nil)

func TestLastPointGetSpecAndPriorityToKV(t *testing.T) {
	require.Equal(t, kv.PriorityNormal, mysqlPriorityToKV(mysql.NoPriority))
	require.Equal(t, kv.PriorityNormal, mysqlPriorityToKV(mysql.DelayedPriority))
	require.Equal(t, kv.PriorityLow, mysqlPriorityToKV(mysql.LowPriority))
	require.Equal(t, kv.PriorityHigh, mysqlPriorityToKV(mysql.HighPriority))

	sctx := mock.NewContext()
	sv := sctx.GetSessionVars()
	ft := types.NewFieldType(mysql.TypeLonglong)
	colInfo := &model.ColumnInfo{ID: 1, Name: ast.NewCIStr("id"), FieldType: *ft, State: model.StatePublic}
	tblInfo := &model.TableInfo{
		ID:         42,
		UpdateTS:   100,
		Revision:   3,
		Name:       ast.NewCIStr("t"),
		Columns:    []*model.ColumnInfo{colInfo},
		PKIsHandle: true,
	}
	schema := expression.NewSchema(&expression.Column{ID: 1, RetType: ft})
	key := kv.Key([]byte("t_row_key_1"))
	rawVal := []byte("row-payload-v1")

	txn, err := sctx.Txn(false)
	require.NoError(t, err)
	e := &PointGetExecutor{
		BaseExecutor:     exec.NewBaseExecutor(sctx, schema, 1),
		tblInfo:          tblInfo,
		txn:              txn,
		speculativeMaxTS: true,
	}

	// 1. Matching LastPointGetSpec hits once, copies specKey (no buffer aliasing),
	// and invalidates itself (one-shot).
	sv.LastPointGetSpec.Valid = true
	sv.LastPointGetSpec.TblID = 42
	sv.LastPointGetSpec.TblUpdateTS = 100
	sv.LastPointGetSpec.TblRevision = 3
	sv.LastPointGetSpec.CommitTS = 777
	sv.LastPointGetSpec.KeyBuf = append(sv.LastPointGetSpec.KeyBuf[:0], key...)
	sv.LastPointGetSpec.ValBuf = append(sv.LastPointGetSpec.ValBuf[:0], rawVal...)

	got, err := e.get(context.Background(), key)
	require.NoError(t, err)
	require.Equal(t, rawVal, got)
	require.Equal(t, uint64(777), e.specCommitTS)
	require.Equal(t, kv.Key("t_row_key_1"), e.specKey)
	require.False(t, sv.LastPointGetSpec.Valid)

	// Mutating caller key buffer must not corrupt e.specKey.
	key[0] = 'X'
	require.Equal(t, kv.Key("t_row_key_1"), e.specKey)

	// 2. SetInTxn(true) invalidates LastPointGetSpec.
	sv.LastPointGetSpec.Valid = true
	sv.SetInTxn(true)
	require.False(t, sv.LastPointGetSpec.Valid)

	// 3. ResetContextOfStmt preserves LastPointGetSpec for UPDATE, clears for non-UPDATE.
	sv.LastPointGetSpec.Valid = true
	require.NoError(t, ResetContextOfStmt(sctx, &ast.UpdateStmt{}))
	require.True(t, sv.LastPointGetSpec.Valid)
	require.NoError(t, ResetContextOfStmt(sctx, &ast.DeleteStmt{}))
	require.False(t, sv.LastPointGetSpec.Valid)
	sv.LastPointGetSpec.Valid = true
	require.NoError(t, ResetContextOfStmt(sctx, &ast.SelectStmt{}))
	require.False(t, sv.LastPointGetSpec.Valid)

	// 4. Speculative PointGet checks SQLKiller before LastPointGetSpec cache hit AND before snapshot.Get (F-22, R-16).
	sv.LastPointGetSpec.Valid = true
	sv.LastPointGetSpec.KeyBuf = append(sv.LastPointGetSpec.KeyBuf[:0], "k_killed"...)
	sv.SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	_, err = e.get(context.Background(), kv.Key("k_killed"))
	require.Error(t, err)
	sv.LastPointGetSpec.Valid = false
	_, err = e.get(context.Background(), kv.Key("k_killed"))
	require.Error(t, err)
	sv.SQLKiller.Reset()
}

func TestSpecUpdateChangedCheckAndPureExpr(t *testing.T) {
	sctx := mock.NewContext()
	ftVarBin := types.NewFieldType(mysql.TypeVarchar)
	ftVarBin.SetFlag(mysql.NotNullFlag)
	col0 := &table.Column{ColumnInfo: &model.ColumnInfo{ID: 1, Name: ast.NewCIStr("id"), FieldType: *types.NewFieldType(mysql.TypeLonglong)}}
	col1 := &table.Column{ColumnInfo: &model.ColumnInfo{ID: 2, Name: ast.NewCIStr("b"), FieldType: *ftVarBin}}
	cols := []*table.Column{col0, col1}

	u := &UpdateExec{
		BaseExecutor: exec.NewBaseExecutor(sctx, expression.NewSchema(), 1),
		assignFlag:   []int{-1, 0},
	}

	// KindString (decoded from chunk) vs KindBytes (cast for VARBINARY/BINARY) with identical bytes is a no-op.
	oldRow := []types.Datum{types.NewIntDatum(1), types.NewStringDatum("hello")}
	sameNewRow := []types.Datum{types.NewIntDatum(1), types.NewBytesDatum([]byte("hello"))}
	require.False(t, u.anyAssignedColumnDefinitelyChanged(oldRow, sameNewRow, cols))

	// Distinct bytes with KindString vs KindBytes is definitely changed.
	diffNewRow := []types.Datum{types.NewIntDatum(1), types.NewBytesDatum([]byte("world"))}
	require.True(t, u.anyAssignedColumnDefinitelyChanged(oldRow, diffNewRow, cols))

	// Setting a NOT NULL column to NULL must return false so HandleBadNull runs against real txn.StartTS().
	nullNewRow := []types.Datum{types.NewIntDatum(1), types.NewDatum(nil)}
	require.False(t, u.anyAssignedColumnDefinitelyChanged(oldRow, nullNewRow, cols))

	// isPureSpecExpr / allUpdateAssignmentsPure: deferred NOW() is rejected, pure constant and CAST(constant) accepted.
	plainConst := &expression.Constant{Value: types.NewIntDatum(1), RetType: types.NewFieldType(mysql.TypeLonglong)}
	nowFn, err := expression.NewFunctionBase(sctx.GetExprCtx(), ast.Now, types.NewFieldType(mysql.TypeDatetime))
	require.NoError(t, err)
	deferredNow := &expression.Constant{Value: types.NewIntDatum(1), RetType: types.NewFieldType(mysql.TypeDatetime), DeferredExpr: nowFn}
	castConst := expression.BuildCastFunction(sctx.GetExprCtx(), plainConst, types.NewFieldType(mysql.TypeVarchar))
	deferredCastConst := &expression.Constant{Value: types.NewStringDatum("1"), RetType: types.NewFieldType(mysql.TypeVarchar), DeferredExpr: castConst}
	castNow := expression.BuildCastFunction(sctx.GetExprCtx(), deferredNow, types.NewFieldType(mysql.TypeVarchar))

	require.True(t, isPureSpecExpr(plainConst))
	require.False(t, isPureSpecExpr(deferredNow))
	require.True(t, isPureSpecExpr(castConst))
	require.True(t, isPureSpecExpr(deferredCastConst))
	require.False(t, isPureSpecExpr(castNow))
	require.False(t, allUpdateAssignmentsPure([]*expression.Assignment{{Expr: deferredNow}}))
	require.True(t, allUpdateAssignmentsPure([]*expression.Assignment{{Expr: deferredCastConst}}))
}

type stubLocalStoreForInternalTest struct{}

func (stubLocalStoreForInternalTest) IsLocal(string, uint64) bool { return false }
func (stubLocalStoreForInternalTest) Call(context.Context, []byte, *tikvpb.BatchCommandsResponse_Response, time.Duration) error {
	return tikv.ErrLocalStoreUnavailable
}

type stubOracleFuture struct{}

func (stubOracleFuture) Wait() (uint64, error) { return 100, nil }

type stubPartitionedTable struct {
	table.PartitionedTable
	meta *model.TableInfo
	cols []*table.Column
}

func (t *stubPartitionedTable) Meta() *model.TableInfo         { return t.meta }
func (t *stubPartitionedTable) Cols() []*table.Column          { return t.cols }
func (t *stubPartitionedTable) GetPartitionColumnNames() []ast.CIStr {
	return []ast.CIStr{ast.NewCIStr("p")}
}

type stubErrChildExec struct {
	exec.BaseExecutor
	err   error
	calls int
}

func (e *stubErrChildExec) Next(context.Context, *chunk.Chunk) error {
	e.calls++
	return e.err
}

func TestSpeculativeUpdateTimeoutAndPartitionReorgGuards(t *testing.T) {
	// C-03: Child executor `max_execution_time` `context.DeadlineExceeded`
	// (when parent `ctx.Err() == nil`) MUST NOT be swallowed by the F-10
	// speculative schema-decode fallback in `UpdateExec.updateRows`.
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	childSchema := expression.NewSchema(&expression.Column{Index: 0, RetType: ftInt})
	child := &stubErrChildExec{
		BaseExecutor: exec.NewBaseExecutor(sctx, childSchema, 1),
		err:          pingcaperrors.WithStack(context.DeadlineExceeded),
	}
	ptExec := &PointGetExecutor{
		BaseExecutor:     exec.NewBaseExecutor(sctx, childSchema, 1),
		speculativeMaxTS: true,
	}
	updExec := &UpdateExec{
		BaseExecutor:              exec.NewBaseExecutor(sctx, expression.NewSchema(), 2, child),
		specPointGet:              ptExec,
		allAssignmentsAreConstant: true,
		memTracker:                memory.NewTracker(2, -1),
	}
	_, err := updExec.updateRows(context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, child.calls)
	require.True(t, ptExec.speculativeMaxTS, "timeout must not trigger fallbackToRealTxnSnapshot")

	// C-06: `canDeferUpdateTxnActivation` must allow steady-state partitioned
	// tables (`DDLState == StateNone`, no `AddingDefinitions`/`DroppingDefinitions`),
	// and reject tables undergoing online partition reorganization DDL.
	topsqlstate.DisableTopSQL()
	tikv.SetDefaultLocalStore(stubLocalStoreForInternalTest{})
	t.Cleanup(func() { tikv.SetDefaultLocalStore(nil) })

	require.NoError(t, sctx.PrepareTSFuture(context.Background(), stubOracleFuture{}, "global"))
	sv := sctx.GetSessionVars()
	sv.SetStatusFlag(mysql.ServerStatusAutocommit, true)
	sv.SetInTxn(false)
	sv.TxnCtx.IsPessimistic = false
	sv.Enable1PC = true
	sv.RetryLimit = 10
	sv.DiskFullOpt = kvrpcpb.DiskFullOpt_NotAllowedOnFull

	pkType := types.NewFieldType(mysql.TypeLonglong)
	pkType.SetFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	valType := types.NewFieldType(mysql.TypeLonglong)
	colID := &model.ColumnInfo{ID: 1, Offset: 0, Name: ast.NewCIStr("id"), State: model.StatePublic, FieldType: *pkType}
	colP := &model.ColumnInfo{ID: 2, Offset: 1, Name: ast.NewCIStr("p"), State: model.StatePublic, FieldType: *valType}
	colV := &model.ColumnInfo{ID: 3, Offset: 2, Name: ast.NewCIStr("v"), State: model.StatePublic, FieldType: *valType}
	tblMeta := &model.TableInfo{
		ID:           100,
		PKIsHandle:   true,
		Columns:      []*model.ColumnInfo{colID, colP, colV},
		Partition:    &model.PartitionInfo{Enable: true, DDLState: model.StateNone},
	}
	tbl := &stubPartitionedTable{
		meta: tblMeta,
		cols: []*table.Column{
			{ColumnInfo: colID},
			{ColumnInfo: colP},
			{ColumnInfo: colV},
		},
	}
	assignV := &expression.Assignment{
		Col:  &expression.Column{Index: 2, RetType: valType},
		Expr: &expression.Constant{Value: types.NewIntDatum(99), RetType: valType},
	}
	updPlan := &physicalop.Update{
		SelectPlan:               &physicalop.PointGetPlan{TblInfo: tblMeta},
		OrderedList:              []*expression.Assignment{assignV},
		VirtualAssignmentsOffset: 1,
		TblColPosInfos:           physicalop.TblColPosInfoSlice{{TblID: 100, Start: 0, End: 3}},
	}

	require.True(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	tblMeta.Partition.DDLState = model.StateWriteReorganization
	require.False(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	tblMeta.Partition.DDLState = model.StateNone
	tblMeta.Partition.AddingDefinitions = []model.PartitionDefinition{{ID: 201}}
	require.False(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	tblMeta.Partition.AddingDefinitions = nil
	tblMeta.Partition.DroppingDefinitions = []model.PartitionDefinition{{ID: 202}}
	require.False(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	// Reset partition DDL and verify C-1 (partial index AffectColumn), H-1 (RetryLimit <= 0),
	// and M-2 (StoreLimit, Binlog, TxnScope) rejection gates.
	tblMeta.Partition.DroppingDefinitions = nil
	require.True(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	// C-1: Partial index referencing assigned column `v` via AffectColumn must be rejected.
	tblMeta.Indices = []*model.IndexInfo{{
		ID:                  1,
		Name:                ast.NewCIStr("uk_p_partial"),
		Unique:              true,
		Columns:             []*model.IndexColumn{{Name: ast.NewCIStr("p"), Offset: 1}},
		AffectColumn:        []*model.IndexColumn{{Name: ast.NewCIStr("v"), Offset: 2}},
		ConditionExprString: "`v` = 1",
	}}
	require.False(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	// C-1: Partial index with unpopulated AffectColumn must also be rejected defensively.
	tblMeta.Indices = []*model.IndexInfo{{
		ID:                  1,
		Name:                ast.NewCIStr("uk_p_partial"),
		Unique:              true,
		Columns:             []*model.IndexColumn{{Name: ast.NewCIStr("p"), Offset: 1}},
		ConditionExprString: "`v` = 1",
	}}
	require.False(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	tblMeta.Indices = nil
	require.True(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	// H-1: Negative RetryLimit (-1) disables commit retries and must be rejected.
	sv.RetryLimit = -1
	require.False(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))
	sv.RetryLimit = 10
	require.True(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	// M-2: StoreLimit > 0 must be rejected.
	prevStoreLimit := clientkv.StoreLimit.Swap(100)
	t.Cleanup(func() { clientkv.StoreLimit.Store(prevStoreLimit) })
	require.False(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))
	clientkv.StoreLimit.Store(0)
	require.True(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))

	// M-2: Active Binlog must be rejected.
	sv.TxnCtx.Binlog = struct{}{}
	require.False(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))
	sv.TxnCtx.Binlog = nil
	require.True(t, canDeferUpdateTxnActivation(sctx, updPlan, tbl))
}

type errOnlySnapshot struct {
	kv.Snapshot
	err error
}

func (s errOnlySnapshot) Get(context.Context, kv.Key, ...kv.GetOption) (kv.ValueEntry, error) {
	return kv.ValueEntry{}, s.err
}

func TestSpeculativePointGetPropagatesNonNotExistErrorsAndStatsSubtract(t *testing.T) {
	sctx := mock.NewContext()
	sv := sctx.GetSessionVars()
	wantErr := errors.New("resource group throttled")
	txn, err := sctx.Txn(false)
	require.NoError(t, err)
	e := &PointGetExecutor{
		BaseExecutor:     exec.NewBaseExecutor(sctx, nil, 1),
		tblInfo:          &model.TableInfo{ID: 42, UpdateTS: 100, Revision: 1},
		txn:              txn,
		speculativeMaxTS: true,
		snapshot:         errOnlySnapshot{err: wantErr},
	}
	sv.LastPointGetSpec.Valid = false

	// M-6: Non-ErrNotExist error must propagate immediately even when ctx.Err() == nil.
	_, err = e.get(context.Background(), kv.Key("k_throttle"))
	require.ErrorIs(t, err, wantErr)
	require.True(t, e.speculativeMaxTS, "must not fall back to real txn snapshot on non-ErrNotExist error")

	// M-7: BasicRuntimeStats.SubtractDiscarded removes discarded pass without underflow.
	var rs execdetails.BasicRuntimeStats
	rs.Record(time.Millisecond, 1)
	rs.Record(time.Millisecond, 1)
	require.EqualValues(t, 2, rs.GetActRows())
	rs.SubtractDiscarded(1, 1)
	require.EqualValues(t, 1, rs.GetActRows())
	rs.SubtractDiscarded(10, 10)
	require.EqualValues(t, 0, rs.GetActRows())
}
