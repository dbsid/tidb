// Copyright 2019 PingCAP, Inc.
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

package executor_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestPessimisticUpdatePKLazyCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	testUpdatePKLazyCheck(t, tk, vardef.ClusteredIndexDefModeOn)
	testUpdatePKLazyCheck(t, tk, vardef.ClusteredIndexDefModeOff)
	testUpdatePKLazyCheck(t, tk, vardef.ClusteredIndexDefModeIntOnly)
}

func testUpdatePKLazyCheck(t *testing.T, tk *testkit.TestKit, clusteredIndex vardef.ClusteredIndexDefMode) {
	tk.Session().GetSessionVars().EnableClusteredIndex = clusteredIndex
	tk.MustExec(`drop table if exists upk`)
	tk.MustExec(`create table upk (a int, b int, c int, primary key (a, b))`)
	tk.MustExec(`insert upk values (1, 1, 1), (2, 2, 2), (3, 3, 3)`)
	tk.MustExec("begin pessimistic")
	tk.MustExec("update upk set b = b + 1 where a between 1 and 2")
	require.Equal(t, 2, getPresumeExistsCount(t, tk.Session()))
	err := tk.ExecToErr("update upk set a = 3, b = 3 where a between 1 and 2")
	require.True(t, kv.ErrKeyExists.Equal(err))
	tk.MustExec("commit")
}

func getPresumeExistsCount(t *testing.T, se sessionapi.Session) int {
	txn, err := se.Txn(false)
	require.NoError(t, err)
	buf := txn.GetMemBuffer()
	it, err := buf.Iter(nil, nil)
	require.NoError(t, err)
	presumeNotExistsCnt := 0
	for it.Valid() {
		flags, err1 := buf.GetFlags(it.Key())
		require.Nil(t, err1)
		err = it.Next()
		require.NoError(t, err)
		if flags.HasPresumeKeyNotExists() {
			presumeNotExistsCnt++
		}
	}
	return presumeNotExistsCnt
}

func TestLockUnchangedUniqueKeys(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")

	for _, shouldLock := range []bool{true, false} {
		for _, tt := range []struct {
			name          string
			create        string
			insert        string
			update        string
			isClusteredPK bool
		}{
			{
				// ref https://github.com/pingcap/tidb/issues/36438
				"Issue36438",
				"create table t (i varchar(10), unique key(i))",
				"insert into t values ('a')",
				"update t set i = 'a'",
				false,
			},
			{
				"ClusteredAndRowUnchanged",
				"create table t (k int, v int, primary key(k) clustered, key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				true,
			},
			{
				"ClusteredAndRowUnchangedAndParted",
				"create table t (k int, v int, primary key(k) clustered, key sk(k)) partition by hash(k) partitions 4",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				true,
			},
			{
				"ClusteredAndRowChanged",
				"create table t (k int, v int, primary key(k) clustered, key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 11 where k = 1",
				true,
			},
			{
				"NonClusteredAndRowUnchanged",
				"create table t (k int, v int, primary key(k) nonclustered, key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				false,
			},
			{
				"NonClusteredAndRowUnchangedAndParted",
				"create table t (k int, v int, primary key(k) nonclustered, key sk(k)) partition by hash(k) partitions 4",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				false,
			},
			{
				"NonClusteredAndRowChanged",
				"create table t (k int, v int, primary key(k) nonclustered, key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 11 where k = 1",
				false,
			},
			{
				"UniqueAndRowUnchanged",
				"create table t (k int, v int, unique key uk(k), key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				false,
			},
			{
				"UniqueAndRowUnchangedAndParted",
				"create table t (k int, v int, unique key uk(k), key sk(k)) partition by hash(k) partitions 4",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				false,
			},
			{
				"UniqueAndRowChanged",
				"create table t (k int, v int, unique key uk(k), key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 11 where k = 1",
				false,
			},
		} {
			t.Run(
				tt.name+"-"+strconv.FormatBool(shouldLock), func(t *testing.T) {
					tk1.MustExec(fmt.Sprintf("set @@tidb_lock_unchanged_keys = %v", shouldLock))
					tk1.MustExec("drop table if exists t")
					tk1.MustExec(tt.create)
					tk1.MustExec(tt.insert)
					tk1.MustExec("begin pessimistic")

					tk1.MustExec(tt.update)

					errCh := make(chan error, 1)
					go func() {
						_, err := tk2.Exec(tt.insert)
						errCh <- err
					}()

					select {
					case <-time.After(100 * time.Millisecond):
						if !shouldLock && !tt.isClusteredPK {
							require.Fail(t, "insert is blocked by update")
						}
						tk1.MustExec("rollback")
						require.Error(t, <-errCh)
					case err := <-errCh:
						require.Error(t, err)
						if shouldLock {
							require.Fail(t, "insert is not blocked by update")
						}
					}
				},
			)
		}
	}
}

func TestLockUnchangedKeysGlobalIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Regression test: UNIQUE GLOBAL index on nullable column with NULL values.
	// Under pessimistic txn with tidb_lock_unchanged_keys=ON (default),
	// UPDATE SET col=col was failing because addUnchangedKeysForLockByRow called
	// tablecodec.GenIndexKey directly without wrapping the handle as PartitionHandle
	// for V1+ global indexes, causing "handle is not a PartitionHandle" error.
	tk.MustExec("set @@tidb_lock_unchanged_keys = true")
	tk.MustExec(`CREATE TABLE t_gi (
		a INT,
		b INT,
		UNIQUE KEY uk_b(b) GLOBAL
	) PARTITION BY HASH(a) PARTITIONS 4`)
	tk.MustExec("INSERT INTO t_gi VALUES (1, NULL)")
	tk.MustExec("INSERT INTO t_gi VALUES (2, NULL)")
	tk.MustExec("INSERT INTO t_gi VALUES (3, 30)")

	// Unchanged UPDATE with NULL in unique global index column (distinct=false path).
	tk.MustExec("begin pessimistic")
	tk.MustExec("UPDATE t_gi SET b = b WHERE a = 1")
	tk.MustExec("UPDATE t_gi SET a = a WHERE a = 2")
	tk.MustExec("UPDATE t_gi SET b = b WHERE a = 3")
	tk.MustExec("commit")

	// INSERT ON DUPLICATE KEY UPDATE with unchanged row.
	tk.MustExec("begin pessimistic")
	tk.MustExec("INSERT INTO t_gi VALUES (3, 30) ON DUPLICATE KEY UPDATE b = VALUES(b)")
	tk.MustExec("commit")

	tk.MustExec("ADMIN CHECK TABLE t_gi")
}

func TestUpdateRowRetryAndThenDupKey(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.PessimisticTxn.PessimisticAutoCommit.Store(false)
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewSteppedTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, u int unique)")
	tk.MustExec("insert into t values(1, 1)")

	// session 1 update u=2 for id=1 and halt before executor first runs.
	tk.SetBreakPoints(sessiontxn.BreakPointBeforeExecutorFirstRun)
	tk.SteppedMustExec("update ignore t set u = 2 where id = 1").
		ExpectStopOnBreakPoint(sessiontxn.BreakPointBeforeExecutorFirstRun)

	// session 2  insert a new row (2, 2) to make the unique key conflict.
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("insert into t values(2, 2)")

	// Continue the execution of session1, it should meet an optimistic conflict and retry.
	// The second execution is still failed because of the unique key conflict.
	// But the `update ignore` statement should not give any error.
	tk.Continue().ExpectStopOnBreakPoint(sessiontxn.BreakPointBeforeExecutorFirstRun)
	tk.Continue().ExpectIdle()
	// Should only a dup-key warning and the row 1 is not updated.
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1062 Duplicate entry '2' for key 't.u'"))
	tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 1", "2 2"))
}

func TestUpdateWithOnUpdateAndAutoGenerated(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewSteppedTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec(`
		CREATE TABLE cache (
			cache_key varchar(512) NOT NULL,
			updated_at datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			expired_at datetime GENERATED ALWAYS AS (if(expires > 0, date_add(updated_at, interval expires second), date_add(updated_at, interval 99 year))) VIRTUAL,
			expires int(11),
			PRIMARY KEY (cache_key) /*T![clustered_index] CLUSTERED */,
			KEY idx_c_on_expired_at (expired_at)
		)`)
	tk.MustExec("INSERT INTO cache(cache_key, expires) VALUES ('2001-01-01 11:11:11', 60) ON DUPLICATE KEY UPDATE expires = expires + 1")
	tk.MustExec("select sleep(1)")
	tk.MustExec("UPDATE cache SET expires = expires + 1 WHERE cache_key = '2001-01-01 11:11:11'")
	for _, enabled := range []bool{false, true} {
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_fast_table_check = %v", enabled))
		tk.MustExec("admin check table cache")
	}

	rs1 := tk.MustQuery("select cache_key, expired_at from cache use index(idx_c_on_expired_at) order by cache_key")
	rs2 := tk.MustQuery("select cache_key, expired_at from cache use index() order by cache_key")
	require.True(t, rs1.Equal(rs2.Rows()))

	tk.MustExec(`
		CREATE TABLE ttime (
			id int,
			time1 datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			time2 datetime GENERATED ALWAYS AS (date_add(time1, interval 1 day)) VIRTUAL,
			time3 datetime GENERATED ALWAYS AS (date_add(time2, interval 1 day)) VIRTUAL,
			KEY idx (id, time2),
			KEY idx2 (time3)
		)`)

	tk.MustExec("INSERT INTO ttime SET id = 1")
	tk.MustExec("SELECT sleep(1)")
	tk.MustExec("UPDATE ttime SET id = 2")
	for _, enabled := range []bool{false, true} {
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_fast_table_check = %v", enabled))
		tk.MustExec("admin check table ttime")
	}

	rs1 = tk.MustQuery("select time3 from ttime use index(idx2)")
	rs2 = tk.MustQuery("select time3 from ttime use index()")
	require.True(t, rs1.Equal(rs2.Rows()))

	rs1 = tk.MustQuery("select time2 from ttime use index(idx)")
	rs2 = tk.MustQuery("select time2 from ttime use index()")
	require.True(t, rs1.Equal(rs2.Rows()))
}

func TestSpeculativeUpdateEdgeCasesAndPipelinedBulkHint(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")

	// 1. VARBINARY no-op update after concurrent update must see the concurrent change (no lost update).
	tk1.MustExec("create table t_bin (id int primary key, b varbinary(32))")
	tk1.MustExec("insert into t_bin values (1, 'hello')")
	tk1.MustQuery("select id, b from t_bin where id = 1").Check(testkit.Rows("1 hello"))
	tk2.MustExec("update t_bin set b = 'world' where id = 1")
	tk1.MustExec("update t_bin set b = 'hello' where id = 1")
	tk1.MustQuery("select id, b from t_bin where id = 1").Check(testkit.Rows("1 hello"))

	// 2. NOT NULL column set to NULL after concurrent DELETE must succeed with 0 rows matched (no spurious 1048).
	tk1.MustExec("create table t_nn (id int primary key, c int not null)")
	tk1.MustExec("insert into t_nn values (1, 10)")
	tk1.MustQuery("select id, c from t_nn where id = 1").Check(testkit.Rows("1 10"))
	tk2.MustExec("delete from t_nn where id = 1")
	tk1.MustExec("update t_nn set c = null where id = 1")
	require.Equal(t, uint64(0), tk1.Session().GetSessionVars().StmtCtx.AffectedRows())

	// 3. CHECK constraint + UPDATE IGNORE after concurrent DELETE must report 0 matched rows and no warnings.
	tk1.MustExec("set global tidb_enable_check_constraint = ON")
	defer tk1.MustExec("set global tidb_enable_check_constraint = OFF")
	tk1.MustExec("create table t_chk (id int primary key, c int check (c > 0))")
	tk1.MustExec("insert into t_chk values (1, 10)")
	tk1.MustQuery("select id, c from t_chk where id = 1").Check(testkit.Rows("1 10"))
	tk2.MustExec("delete from t_chk where id = 1")
	tk1.MustExec("update ignore t_chk set c = -5 where id = 1")
	tk1.MustQuery("show warnings").Check(testkit.Rows())

	// 4. Early AdviseWarmup must preserve SET_VAR(tidb_dml_type='bulk') hint for pipelined DML
	// on Classic TiKV, while CSE disables pipelined bulk DML cleanly.
	tk1.MustExec("create table t_bulk (id int primary key, v int)")
	tk1.MustExec("set tidb_dml_type = standard")
	tk1.MustExec("set tidb_constraint_check_in_place = OFF")
	expectedPipelined := `"pipelined":true`
	if kerneltype.IsCSE() {
		expectedPipelined = `"pipelined":false`
	}
	tk1.MustExec("insert /*+ set_var(tidb_dml_type=bulk) */ into t_bulk values (1, 10)")
	tk1.MustQuery("select @@tidb_last_txn_info").CheckContain(expectedPipelined)
	tk1.MustExec("update /*+ set_var(tidb_dml_type=bulk) */ t_bulk set v = 20 where id = 1")
	tk1.MustQuery("select @@tidb_last_txn_info").CheckContain(expectedPipelined)

	// 5. Parallel UNION ALL of PointGets must not race on LastPointGetSpec.
	tk1.MustExec("insert into t_bulk values (2, 30)")
	for range 20 {
		tk1.MustQuery("select id, v from t_bulk where id = 1 union all select id, v from t_bulk where id = 2").
			Sort().Check(testkit.Rows("1 20", "2 30"))
	}
}

type noopLocalStoreForSpecTest struct{}

func (noopLocalStoreForSpecTest) IsLocal(string, uint64) bool { return false }
func (noopLocalStoreForSpecTest) Call(context.Context, []byte, *tikvpb.BatchCommandsResponse_Response, time.Duration) error {
	return tikv.ErrLocalStoreUnavailable
}

func TestSpeculativeUpdateNextDecodeErrorFallback(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tikv.SetDefaultLocalStore(noopLocalStoreForSpecTest{})
	t.Cleanup(func() { tikv.SetDefaultLocalStore(nil) })

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_set_v1 (id int primary key, s set('a'))")
	tk.MustExec("insert into t_set_v1 values (1, 'a')")
	// Table with extended SET definition simulates a newer row written after an
	// instant `MODIFY COLUMN s SET('a','b')` DDL.
	tk.MustExec("create table t_set_v2 (id int primary key, s set('a','b'))")
	tk.MustExec("insert into t_set_v2 values (1, 'b')")

	is := domain.GetDomain(tk.Session()).InfoSchema()
	tblV1, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_set_v1"))
	require.NoError(t, err)
	tblV2, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_set_v2"))
	require.NoError(t, err)

	// Read the encoded V2 row bytes (SET value 'b' = bitmask 2) directly from KV.
	v2Key := tablecodec.EncodeRowKeyWithHandle(tblV2.Meta().ID, kv.IntHandle(1))
	v2Entry, err := store.GetSnapshot(kv.MaxVersion).Get(context.Background(), v2Key)
	require.NoError(t, err)
	require.NotEmpty(t, v2Entry.Value)

	// Inject the V2 row bytes into LastPointGetSpec for t_set_v1 so the
	// speculative MaxVersion read hits `1265 Data truncated` inside
	// PointGetExecutor.Next -> DecodeRowValToChunk, exercising F-10 fallback.
	v1Key := tablecodec.EncodeRowKeyWithHandle(tblV1.Meta().ID, kv.IntHandle(1))
	sv := tk.Session().GetSessionVars()
	sv.LastPointGetSpec.Valid = true
	sv.LastPointGetSpec.TblID = tblV1.Meta().ID
	sv.LastPointGetSpec.TblUpdateTS = tblV1.Meta().UpdateTS
	sv.LastPointGetSpec.TblRevision = tblV1.Meta().Revision
	sv.LastPointGetSpec.CommitTS = 1 << 60
	sv.LastPointGetSpec.KeyBuf = append(sv.LastPointGetSpec.KeyBuf[:0], v1Key...)
	sv.LastPointGetSpec.ValBuf = append(sv.LastPointGetSpec.ValBuf[:0], v2Entry.Value...)

	// Must fall back cleanly to txn.StartTS() snapshot (where id=1 has s='a')
	// instead of surfacing spurious `1265 Data truncated`.
	tk.MustExec("update t_set_v1 set s = '' where id = 1")
	tk.MustQuery("show warnings").Check(testkit.Rows())
	tk.MustQuery("select id, s from t_set_v1 where id = 1").Check(testkit.Rows("1 "))
}
