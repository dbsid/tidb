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

package session_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/stretchr/testify/require"
)

func migrationBlocked(t *testing.T, tk *testkit.TestKit) bool {
	t.Helper()
	b, ok := tk.Session().(interface{ TiDBOneMigrationBlocked() bool })
	require.True(t, ok)
	return b.TiDBOneMigrationBlocked()
}

func TestTiDBOneMigrationBlockedByTxnReadTS(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, v varchar(32))")
	tk.MustExec("insert into t values (1, 'v1')")

	time.Sleep(50 * time.Millisecond)
	ts := tk.MustQuery("select now(6)").Rows()[0][0].(string)
	time.Sleep(50 * time.Millisecond)
	tk.MustExec("update t set v = 'v2' where id = 1")

	require.False(t, migrationBlocked(t, tk))

	// 1. SET TRANSACTION READ ONLY AS OF TIMESTAMP blocks migration until the
	// one-shot stale read is consumed by an autocommit query.
	tk.MustExec(fmt.Sprintf("set transaction read only as of timestamp '%s'", ts))
	require.True(t, migrationBlocked(t, tk))
	tk.MustQuery("select v from t where id = 1").Check(testkit.Rows("v1"))
	require.False(t, migrationBlocked(t, tk))
	tk.MustQuery("select v from t where id = 1").Check(testkit.Rows("v2"))

	// 2. SET @@tx_read_ts blocks migration across an explicit transaction and
	// unblocks after COMMIT or ROLLBACK, including an empty BEGIN; COMMIT;.
	tk.MustExec(fmt.Sprintf("set @@tx_read_ts = '%s'", ts))
	require.True(t, migrationBlocked(t, tk))
	tk.MustExec("begin")
	tk.MustQuery("select v from t where id = 1").Check(testkit.Rows("v1"))
	tk.MustExec("commit")
	require.False(t, migrationBlocked(t, tk))

	tk.MustExec(fmt.Sprintf("set transaction read only as of timestamp '%s'", ts))
	require.True(t, migrationBlocked(t, tk))
	tk.MustExec("begin")
	tk.MustExec("rollback")
	require.False(t, migrationBlocked(t, tk))

	tk.MustExec(fmt.Sprintf("set transaction read only as of timestamp '%s'", ts))
	require.True(t, migrationBlocked(t, tk))
	tk.MustExec("begin")
	tk.MustExec("commit")
	require.False(t, migrationBlocked(t, tk))

	// 3. Clearing tx_read_ts explicitly or failing validation leaves migration unblocked.
	tk.MustExec(fmt.Sprintf("set @@tx_read_ts = '%s'", ts))
	require.True(t, migrationBlocked(t, tk))
	tk.MustExec("set @@tx_read_ts = ''")
	require.False(t, migrationBlocked(t, tk))

	err := tk.ExecToErr("set transaction read only as of timestamp '2099-01-01 00:00:00'")
	require.Error(t, err)
	require.False(t, migrationBlocked(t, tk))
}

func TestTiDBOneTxnReadTSWarmSwitchNoZombieState(t *testing.T) {
	store := testkit.CreateMockStore(t)

	setup := testkit.NewTestKit(t, store)
	setup.MustExec("use test")
	setup.MustExec("create table t_a (id int primary key, v varchar(32))")
	setup.MustExec("create table t_b (id int primary key, v varchar(32))")
	setup.MustExec("insert into t_a values (1, 'v_old_a')")
	setup.MustExec("insert into t_b values (2, 'v_old_b')")

	time.Sleep(50 * time.Millisecond)
	ts := setup.MustQuery("select now(6)").Rows()[0][0].(string)
	time.Sleep(50 * time.Millisecond)

	setup.MustExec("update t_a set v = 'v_new_a' where id = 1")
	setup.MustExec("update t_b set v = 'v_new_b' where id = 2")

	// Simulate two warm backend connections managed by tiproxy-rs.
	backendA := testkit.NewTestKit(t, store)
	backendB := testkit.NewTestKit(t, store)
	backendA.MustExec("use test")
	backendB.MustExec("use test")

	// Arm one-shot stale read on Backend A (durable_version: 0 -> 1, A.synced=1, B.synced=0).
	backendA.MustExec(fmt.Sprintf("set transaction read only as of timestamp '%s'", ts))
	require.True(t, migrationBlocked(t, backendA), "pending tx_read_ts must pin session to Backend A")

	// Because migration is blocked, the router keeps the next SELECT on t_b pinned
	// to Backend A, which consumes and clears Backend A's tx_read_ts.
	backendA.MustQuery("select v from t_b where id = 2").Check(testkit.Rows("v_old_b"))
	require.False(t, migrationBlocked(t, backendA), "tx_read_ts must be cleared after stale query finishes")

	// A subsequent live query on t_b can now migrate to Backend B (B.synced=0 < 1);
	// SHOW SESSION_STATES from Backend A no longer carries tx_read_ts.
	states := backendA.MustQuery("show session_states").Rows()[0][0].(string)
	backendB.MustExec(sqlescape.MustEscapeSQL("set session_states %?", states))
	require.False(t, migrationBlocked(t, backendB))
	backendB.MustQuery("select v from t_b where id = 2").Check(testkit.Rows("v_new_b"))

	// Warm switch back to Backend A (A.synced == durable_version == 1, no SET SESSION_STATES):
	// live SELECT must read the latest value and live UPDATE must succeed.
	backendA.MustQuery("select v from t_a where id = 1").Check(testkit.Rows("v_new_a"))
	backendA.MustExec("update t_a set v = 'v_after_update' where id = 1")
	backendA.MustQuery("select v from t_a where id = 1").Check(testkit.Rows("v_after_update"))
}
