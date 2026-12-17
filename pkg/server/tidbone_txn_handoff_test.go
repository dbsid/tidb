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

package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal/packetio"
	serverutil "github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/tidbone/sessiontrack"
	"github.com/pingcap/tidb/pkg/util/arena"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func handoffConn(tk *testkit.TestKit) *clientConn {
	cc := &clientConn{}
	cc.ctx.TiDBContext = &TiDBContext{Session: tk.Session()}
	return cc
}

func parseOne(t *testing.T, sql string) ast.StmtNode {
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	return stmt
}

// TestTiDBOneTxnHandoff moves an empty transaction to another session with
// the start TS that BEGIN reported, as the locality router does when the
// first statement of an explicit transaction belongs on another server.
func TestTiDBOneTxnHandoff(t *testing.T) {
	store := testkit.CreateMockStore(t)
	writer := testkit.NewTestKit(t, store)
	writer.MustExec("use test")
	writer.MustExec("create table t (id int primary key, v varchar(32))")
	writer.MustExec("insert into t values (1, 'before')")

	src := testkit.NewTestKit(t, store)
	src.MustExec("use test")
	srcConn := handoffConn(src)

	// Without the opt-in, BEGIN reports nothing.
	src.MustExec("set session tidb_one_session_track = ON")
	src.MustExec("begin")
	status, lii := srcConn.tidbOneOK(0, 7)
	require.Zero(t, status&TiDBOneStatusTxnStartTS)
	require.EqualValues(t, 7, lii)
	src.MustExec("rollback")

	src.MustExec("set session tidb_one_txn_handoff = ON")
	src.MustExec("begin pessimistic")
	startTS := src.Session().GetSessionVars().TxnCtx.StartTS
	require.NotZero(t, startTS)
	status, lii = srcConn.tidbOneOK(0, 0)
	require.NotZero(t, status&TiDBOneStatusTxnStartTS)
	require.Equal(t, startTS, lii)
	// Only the OK packets of BEGIN carry it.
	src.MustQuery("select 1").Check(testkit.Rows("1"))
	status, lii = srcConn.tidbOneOK(0, 0)
	require.Zero(t, status&TiDBOneStatusTxnStartTS)
	require.Zero(t, lii)

	// A commit after the snapshot of the transaction.
	writer.MustExec("update t set v = 'after' where id = 1")

	// The router moves the empty transaction: arm the start TS on the target,
	// then BEGIN. The session states carry the opt-in, never the armed TS.
	dst := testkit.NewTestKit(t, store)
	dst.MustExec("use test")
	dstConn := handoffConn(dst)
	dst.MustExec("set session tidb_one_session_track = ON, tidb_one_txn_handoff = ON")
	dst.MustExec(fmt.Sprintf("set session %s = %d", sessiontrack.TxnStartTSVar, startTS))
	require.Equal(t, startTS, sessiontrack.HandoffStartTS(dst.Session().GetSessionVars()))
	shown := dst.MustQuery("show session_states").Rows()[0][0].(string)
	require.False(t, strings.Contains(shown, sessiontrack.TxnStartTSVar), shown)
	require.True(t, strings.Contains(shown, sessiontrack.TxnHandoffVar), shown)

	require.NoError(t, dstConn.tidbOneBeginStmt(parseOne(t, "BEGIN PESSIMISTIC")))
	dst.MustExec("begin pessimistic")
	require.Equal(t, startTS, dst.Session().GetSessionVars().TxnCtx.StartTS)
	require.Zero(t, sessiontrack.HandoffStartTS(dst.Session().GetSessionVars()))
	status, lii = dstConn.tidbOneOK(0, 0)
	require.NotZero(t, status&TiDBOneStatusTxnStartTS)
	require.Equal(t, startTS, lii)
	// The moved transaction reads the snapshot of the original BEGIN.
	dst.MustQuery("select v from t where id = 1").Check(testkit.Rows("before"))
	dst.MustExec("rollback")
	src.MustExec("rollback")
	dst.MustQuery("select v from t where id = 1").Check(testkit.Rows("after"))
}

// TestTiDBOneTxnHandoffGuard checks that a statement sent after an armed
// start TS never runs outside the transaction: anything but a plain BEGIN fails
// and clears the setting.
func TestTiDBOneTxnHandoffGuard(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	cc := handoffConn(tk)
	vars := tk.Session().GetSessionVars()

	// Arming needs the router's opt-in.
	tk.MustGetErrMsg("set session tidb_one_txn_start_ts = 5",
		"tidb_one_txn_start_ts requires tidb_one_session_track = ON and tidb_one_txn_handoff = ON")
	tk.MustExec("set session tidb_one_session_track = ON, tidb_one_txn_handoff = ON")
	// Zero always clears.
	tk.MustExec("set session tidb_one_txn_start_ts = 0")

	for _, sql := range []string{
		"INSERT INTO t VALUES (1)",
		"SELECT 1",
		"START TRANSACTION READ ONLY",
		"START TRANSACTION READ ONLY AS OF TIMESTAMP NOW()",
		"COMMIT",
		"SET @a = 1",
	} {
		tk.MustExec("set session tidb_one_txn_start_ts = 5")
		err := cc.tidbOneBeginStmt(parseOne(t, sql))
		require.ErrorContains(t, err, "must be BEGIN", sql)
		require.Zero(t, sessiontrack.HandoffStartTS(vars), sql)
		// Cleared: the next statement runs normally.
		require.NoError(t, cc.tidbOneBeginStmt(parseOne(t, sql)), sql)
	}
	for _, sql := range []string{
		"BEGIN", "BEGIN PESSIMISTIC", "BEGIN OPTIMISTIC", "START TRANSACTION",
		"START TRANSACTION READ WRITE", "START TRANSACTION WITH CONSISTENT SNAPSHOT",
	} {
		tk.MustExec("set session tidb_one_txn_start_ts = 5")
		require.NoError(t, cc.tidbOneBeginStmt(parseOne(t, sql)), sql)
		require.EqualValues(t, 5, sessiontrack.HandoffStartTS(vars), sql)
	}
	tk.MustExec("set session tidb_one_txn_start_ts = 0")

	// Not inside a transaction: BEGIN would commit it.
	tk.MustExec("begin")
	tk.MustGetErrMsg("set session tidb_one_txn_start_ts = 5",
		"tidb_one_txn_start_ts cannot be set in a transaction")
	tk.MustExec("rollback")

	// A BEGIN that fails keeps the start TS armed, so the statement the router
	// sent after it fails instead of running in autocommit mode. Start TS 5 is
	// before the last commit of the session.
	tk.MustExec("create table t (id int primary key)")
	tk.MustExec("insert into t values (1)")
	tk.MustExec("set session tidb_one_txn_start_ts = 5")
	require.NoError(t, cc.tidbOneBeginStmt(parseOne(t, "BEGIN")))
	tk.MustContainErrMsg("begin", "txn start_ts:5 is before session last_commit_ts")
	require.False(t, vars.InTxn())
	require.EqualValues(t, 5, sessiontrack.HandoffStartTS(vars))
	require.ErrorContains(t, cc.tidbOneBeginStmt(parseOne(t, "INSERT INTO t VALUES (2)")), "must be BEGIN")
	tk.MustQuery("select count(*) from t").Check(testkit.Rows("1"))

	// A BEGIN that ignores the armed TS (a stale read) leaves it armed too.
	tk.MustExec("set session tidb_one_txn_start_ts = 5")
	tk.MustExec("start transaction read only as of timestamp now() - interval 1 second")
	tk.MustExec("rollback")
	require.EqualValues(t, 5, sessiontrack.HandoffStartTS(vars))
	require.Error(t, cc.tidbOneBeginStmt(parseOne(t, "SELECT 1")))

	require.ErrorContains(t, sessiontrack.FinishHandoff(vars, vars.TxnCtx.StartTS+1), "not at the armed start TS")
}

// TestTiDBOneTxnHandoffSnapshotSchema checks that a handed-off transaction
// binds its TxnInfoSchema to the snapshot at handoffTS rather than the target
// session's latest InfoSchema after a concurrent DDL (e.g. ADD INDEX).
func TestTiDBOneTxnHandoffSnapshotSchema(t *testing.T) {
	store := testkit.CreateMockStore(t)
	writer := testkit.NewTestKit(t, store)
	writer.MustExec("use test")
	writer.MustExec("create table t (id int primary key, v int)")
	writer.MustExec("insert into t values (1, 10), (2, 20), (3, 30)")

	src := testkit.NewTestKit(t, store)
	src.MustExec("use test")
	src.MustExec("set session tidb_one_session_track = ON, tidb_one_txn_handoff = ON")
	src.MustExec("begin pessimistic")
	startTS := src.Session().GetSessionVars().TxnCtx.StartTS
	srcSchemaVer := domain.GetDomain(src.Session()).InfoSchema().SchemaMetaVersion()
	require.NotZero(t, startTS)

	// Concurrent DDL commits an index at T_backfill > startTS, plus a post-BEGIN row.
	writer.MustExec("alter table t add index idx_v (v)")
	writer.MustExec("insert into t values (4, 40)")
	latestVer := domain.GetDomain(writer.Session()).InfoSchema().SchemaMetaVersion()
	require.Greater(t, latestVer, srcSchemaVer)

	// Hand off the empty transaction to dst at startTS.
	dst := testkit.NewTestKit(t, store)
	dst.MustExec("use test")
	dst.MustExec("set session tidb_one_session_track = ON, tidb_one_txn_handoff = ON")
	dst.MustExec(fmt.Sprintf("set session %s = %d", sessiontrack.TxnStartTSVar, startTS))
	dst.MustExec("begin pessimistic")

	require.Equal(t, startTS, dst.Session().GetSessionVars().TxnCtx.StartTS)
	require.Zero(t, sessiontrack.HandoffStartTS(dst.Session().GetSessionVars()))
	require.Equal(t, srcSchemaVer, sessiontxn.GetTxnManager(dst.Session()).GetTxnInfoSchema().SchemaMetaVersion())

	// Index-eligible predicate on v must scan the pre-DDL snapshot schema and
	// see all 3 rows, not 0 rows from idx_v (whose entries were written > startTS).
	dst.MustQuery("select count(*) from t where v >= 10").Check(testkit.Rows("3"))
	dst.MustExec("update t set v = v + 1 where v >= 10")
	// With online MDL enabled, t remains unchanged since idx_v was added while
	// src's snapshot predated the DDL; verify SchemaChecker raises schema
	// changed or commits consistently according to TiDB MDL rules, and rollback src.
	src.MustExec("rollback")
	dst.MustExec("commit")
	writer.MustExec("admin check table t")
}

// TestTiDBOneTxnHandoffOKFilter ensures tidbOneOK only advertises
// TiDBOneStatusTxnStartTS (0x0020) for BEGIN forms accepted by HandoffBegin.
func TestTiDBOneTxnHandoffOKFilter(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key)")
	tk.MustExec("set session tidb_one_session_track = ON, tidb_one_txn_handoff = ON")
	tk.MustExec("set session tidb_enable_noop_functions = ON")
	cc := handoffConn(tk)

	time.Sleep(50 * time.Millisecond)
	asOf := tk.MustQuery("select now(6)").Rows()[0][0].(string)
	time.Sleep(50 * time.Millisecond)

	for _, sql := range []string{
		"start transaction read only",
		"start transaction with causal consistency only",
		fmt.Sprintf("start transaction read only as of timestamp '%s'", asOf),
	} {
		tk.MustExec(sql)
		status, lii := cc.tidbOneOK(0, 42)
		require.Zero(t, status&TiDBOneStatusTxnStartTS, sql)
		require.EqualValues(t, 42, lii, sql)
		tk.MustExec("rollback")
	}

	// Nested non-handoff START TRANSACTION inside an open transaction also must not set 0x0020.
	tk.MustExec("begin")
	status, _ := cc.tidbOneOK(0, 0)
	require.NotZero(t, status&TiDBOneStatusTxnStartTS)
	tk.MustExec("start transaction read only")
	status, lii := cc.tidbOneOK(0, 9)
	require.Zero(t, status&TiDBOneStatusTxnStartTS)
	require.EqualValues(t, 9, lii)
	tk.MustExec("rollback")
}

// TestTiDBOneTxnHandoffWireGuard verifies that early returns in dispatch,
// handleQuery, and handleStmtExecute always disarm tidb_one_txn_start_ts so the
// connection is never poisoned for subsequent queries.
func TestTiDBOneTxnHandoffWireGuard(t *testing.T) {
	store := testkit.CreateMockStore(t)
	var outBuf bytes.Buffer
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key)")
	tk.MustExec("insert into t values (1)")
	tk.MustExec("set session tidb_one_session_track = ON, tidb_one_txn_handoff = ON")

	cc := &clientConn{
		connectionID: 1,
		server:       srv,
		pkt:          packetio.NewForTest(bufio.NewWriter(&outBuf)),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		alloc:        arena.NewAllocator(512),
		chunkAlloc:   chunk.NewAllocator(),
		capability:   mysql.ClientProtocol41,
	}
	cc.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})
	ctx := context.Background()
	vars := tk.Session().GetSessionVars()

	// Prepare two binary statements up front: id=1 (SELECT ?), id=2 (BEGIN).
	require.NoError(t, cc.HandleStmtPrepare(ctx, "select ?"))
	require.NoError(t, cc.HandleStmtPrepare(ctx, "begin"))
	outBuf.Reset()

	arm := func(ts uint64) {
		tk.MustExec(fmt.Sprintf("set session tidb_one_txn_start_ts = %d", ts))
		require.Equal(t, ts, sessiontrack.HandoffStartTS(vars))
		outBuf.Reset()
	}
	assertClearedAndHealthy := func(label string) {
		require.Zero(t, sessiontrack.HandoffStartTS(vars), label)
		require.NoError(t, cc.handleQuery(ctx, "select 1"), label)
		outBuf.Reset()
	}

	// 1. COM_QUERY early returns: syntax error, empty comment, multi-stmt disabled, multi-stmt enabled.
	for _, q := range []string{
		"SELEC_SYNTAX_ERR 1",
		"/* comment only */",
		"SELECT 1; SELECT 2",
	} {
		arm(5)
		err := cc.dispatch(ctx, append([]byte{mysql.ComQuery}, q...))
		require.ErrorContains(t, err, "must be BEGIN", q)
		assertClearedAndHealthy(q)
	}
	vars.ClientCapability |= mysql.ClientMultiStatements
	arm(5)
	err = cc.dispatch(ctx, append([]byte{mysql.ComQuery}, "BEGIN; INSERT INTO t VALUES (2)"...))
	require.ErrorContains(t, err, "must be BEGIN")
	assertClearedAndHealthy("multi-stmt with BEGIN")
	tk.MustQuery("select count(*) from t").Check(testkit.Rows("1"))

	// 2. Non-query reply-bearing wire commands.
	for _, pkt := range [][]byte{
		{mysql.ComPing},
		append([]byte{mysql.ComInitDB}, "test"...),
		append([]byte{mysql.ComStmtPrepare}, "select 1"...),
	} {
		arm(5)
		err := cc.dispatch(ctx, pkt)
		require.ErrorContains(t, err, "must be BEGIN")
		assertClearedAndHealthy(fmt.Sprintf("cmd=%d", pkt[0]))
	}

	// 3. COM_STMT_EXECUTE early returns: short packet, unknown stmt, non-BEGIN stmt with malformed params.
	for name, payload := range map[string][]byte{
		"short":            {0x01, 0x00},
		"unknown_stmt":     {0x63, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00},
		"non_begin_malpkt": {0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00},
	} {
		arm(5)
		err := cc.dispatch(ctx, append([]byte{mysql.ComStmtExecute}, payload...))
		require.ErrorContains(t, err, "must be BEGIN", name)
		assertClearedAndHealthy(name)
	}

	// Prepared BEGIN (stmtID=2) still executes at the armed start TS.
	src := testkit.NewTestKit(t, store)
	src.MustExec("begin")
	validTS := src.Session().GetSessionVars().TxnCtx.StartTS
	arm(validTS)
	require.NoError(t, cc.dispatch(ctx, []byte{mysql.ComStmtExecute, 0x02, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00}))
	require.Zero(t, sessiontrack.HandoffStartTS(vars))
	require.True(t, vars.InTxn())
	require.Equal(t, validTS, vars.TxnCtx.StartTS)
	tk.MustExec("rollback")
	src.MustExec("rollback")

	// 4. No-reply wire commands (ComStmtSendLongData, ComStmtClose) must disarm without writing packets.
	arm(5)
	outBuf.Reset()
	require.NoError(t, cc.dispatch(ctx, []byte{mysql.ComStmtSendLongData, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 'x'}))
	require.Zero(t, outBuf.Len())
	assertClearedAndHealthy("ComStmtSendLongData")

	arm(5)
	outBuf.Reset()
	require.NoError(t, cc.dispatch(ctx, []byte{mysql.ComStmtClose, 0x01, 0x00, 0x00, 0x00}))
	require.Zero(t, outBuf.Len())
	assertClearedAndHealthy("ComStmtClose")
}
