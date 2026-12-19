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
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// TestTiDBOneFoundRows sets FOUND_ROWS() the way the locality router does on
// a server a session moves to.
func TestTiDBOneFoundRows(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, v int)")
	tk.MustExec("insert into t values (1, 0), (2, 0), (3, 0)")

	tk.MustQuery("select id from t order by id").Check(testkit.Rows("1", "2", "3"))
	// The router's probe for the variable leaves the value alone.
	tk.MustExec("set session tidb_one_found_rows = @@tidb_one_found_rows")
	tk.MustQuery("select @@tidb_one_found_rows").Check(testkit.Rows("3"))

	// The SET has no result set, so the value it writes survives it.
	tk.MustExec("set session tidb_one_found_rows = 7")
	tk.MustQuery("select found_rows()").Check(testkit.Rows("7"))

	// A statement without a result set keeps it, as for a real result set.
	tk.MustExec("set session tidb_one_found_rows = 5")
	tk.MustExec("update t set v = v + 1 where id = 1")
	tk.MustQuery("select found_rows()").Check(testkit.Rows("5"))

	// The next result set replaces it.
	tk.MustExec("set session tidb_one_found_rows = 9")
	tk.MustQuery("select id from t where id < 3 order by id").Check(testkit.Rows("1", "2"))
	tk.MustQuery("select found_rows()").Check(testkit.Rows("2"))

	// The session states carry found-rows, not the variable.
	tk.MustExec("set session tidb_one_found_rows = 4")
	states := tk.MustQuery("show session_states").Rows()[0][0].(string)
	require.Contains(t, states, `"found-rows": 4`)
	require.NotContains(t, states, "tidb_one_found_rows")

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set session tidb_one_found_rows = 0")
	quoted := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(states)
	tk2.MustExec("set session_states '" + quoted + "'")
	tk2.MustQuery("select found_rows()").Check(testkit.Rows("4"))

	require.Error(t, tk.ExecToErr("set global tidb_one_found_rows = 1"))
	// Like other unsigned variables, a negative value is truncated to 0.
	tk.MustExec("set session tidb_one_found_rows = -1")
	tk.MustQuery("select found_rows()").Check(testkit.Rows("0"))
}

// TestTiDBOneFoundRowsKeepsResultState checks that the router's SET, sent
// between a client statement and the next one, changes only FOUND_ROWS().
func TestTiDBOneFoundRowsKeepsResultState(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, v int)")
	tk.MustExec("insert into t values (1, 0), (2, 0), (3, 0)")

	// ROW_COUNT() of a write, read together with FOUND_ROWS().
	tk.MustExec("update t set v = v + 1 where id < 3")
	tk.MustExec("set session tidb_one_found_rows = 7")
	tk.MustQuery("select row_count(), found_rows()").Check(testkit.Rows("2 7"))
	// ROW_COUNT() of a query is -1.
	tk.MustQuery("select id from t order by id").Check(testkit.Rows("1", "2", "3"))
	tk.MustExec("set @@session.tidb_one_found_rows = 8")
	tk.MustQuery("select row_count(), found_rows()").Check(testkit.Rows("-1 8"))

	// The warnings, their count and SHOW WARNINGS.
	tk.MustExec("insert ignore into t values (1, 0)")
	tk.MustExec("set session tidb_one_found_rows = 5")
	tk.MustQuery("select @@warning_count, @@error_count, row_count(), found_rows()").
		Check(testkit.Rows("1 0 0 5"))
	tk.MustExec("insert ignore into t values (1, 0)")
	tk.MustExec("set tidb_one_found_rows = 5")
	warnings := tk.MustQuery("show warnings").Rows()
	require.Len(t, warnings, 1)
	require.Equal(t, "1062", warnings[0][1])

	// Whether the previous plan came from the plan cache.
	tk.MustExec("prepare st from 'select v from t where id < ?'")
	tk.MustExec("set @p = 3")
	tk.MustQuery("execute st using @p").Sort().Check(testkit.Rows("1", "1"))
	tk.MustQuery("execute st using @p").Sort().Check(testkit.Rows("1", "1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustQuery("execute st using @p").Sort().Check(testkit.Rows("1", "1"))
	tk.MustExec("set session tidb_one_found_rows = 2")
	tk.MustQuery("select @@last_plan_from_cache, found_rows()").Check(testkit.Rows("1 2"))

	// Every other SET replaces the result state as before, including one
	// that also sets another variable.
	tk.MustExec("update t set v = v + 1 where id < 3")
	tk.MustExec("set session tidb_one_found_rows = 6, @a = 1")
	tk.MustQuery("select row_count(), found_rows()").Check(testkit.Rows("0 6"))
	tk.MustExec("insert ignore into t values (1, 0)")
	tk.MustExec("set @a = 2")
	tk.MustQuery("select @@warning_count, row_count()").Check(testkit.Rows("0 0"))
}
