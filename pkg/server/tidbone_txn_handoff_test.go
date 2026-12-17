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
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/tidbone/sessiontrack"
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
