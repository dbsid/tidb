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

package sessiontrack

import (
	"strconv"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
)

// Transaction handoff for the TiProxy locality-router.
//
// TiDB takes the snapshot of an explicit transaction when BEGIN runs. The
// router runs BEGIN on the server that holds the session, then routes the
// transaction by its first statement. When that statement belongs on another
// server, the router moves the empty transaction there with the same start TS,
// so the transaction keeps the snapshot it got at BEGIN:
//
//  1. With `tidb_one_txn_handoff = ON` (and session tracking on), the OK packet
//     of BEGIN / START TRANSACTION carries the start TS of the new
//     transaction in its last-insert-id field. The router removes it before
//     the client sees the packet.
//  2. On the target server the router sends, in one write,
//     `SET SESSION tidb_one_txn_start_ts = <start TS>`, the BEGIN statement
//     and the first statement. The BEGIN uses the armed start TS instead of
//     a new one from PD, then clears it.
//  3. While a start TS is armed, any statement other than a plain BEGIN fails
//     without running and clears it. If the BEGIN fails, the first statement
//     therefore fails too: it never runs outside the transaction.
const (
	// TxnHandoffVar enables start TS reporting on BEGIN and arming with
	// TxnStartTSVar. The session states carry it.
	TxnHandoffVar = "tidb_one_txn_handoff"
	// TxnStartTSVar arms the start TS of the next BEGIN. The session states
	// do not carry it.
	TxnStartTSVar = "tidb_one_txn_start_ts"
)

// HandoffStartTS returns the start TS armed for the next BEGIN, or 0.
func HandoffStartTS(vars *variable.SessionVars) uint64 {
	v, ok := vars.GetSystemVar(TxnStartTSVar)
	if !ok || v == "" || v == "0" {
		return 0
	}
	ts, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0
	}
	return ts
}

// ClearHandoff clears an armed start TS.
func ClearHandoff(vars *variable.SessionVars) {
	if HandoffStartTS(vars) != 0 {
		// Without the tidbone build tag the variable does not exist, and
		// HandoffStartTS is always 0.
		_ = vars.SetSystemVarWithoutValidation(TxnStartTSVar, "0")
	}
}

// FinishHandoff checks that the transaction BEGIN started uses the armed
// start TS ts and clears it. On a mismatch the BEGIN must fail; the start TS
// stays armed so that the statement after it fails as well.
func FinishHandoff(vars *variable.SessionVars, ts uint64) error {
	if got := vars.TxnCtx.StartTS; got != ts {
		return errors.Errorf("tidb-one transaction handoff: transaction started at %d, not at the armed start TS %d", got, ts)
	}
	ClearHandoff(vars)
	return nil
}

// HandoffBegin reports whether stmt may start a transaction with an armed
// start TS: BEGIN / START TRANSACTION with an optional PESSIMISTIC or
// OPTIMISTIC mode, without READ ONLY, AS OF or causal consistency.
func HandoffBegin(stmt ast.StmtNode) bool {
	s, ok := stmt.(*ast.BeginStmt)
	return ok && !s.ReadOnly && s.AsOf == nil && !s.CausalConsistencyOnly
}

// CheckHandoff runs before each statement. While a start TS is armed, a
// statement other than a handoff BEGIN fails without running and clears it.
func CheckHandoff(vars *variable.SessionVars, stmt ast.StmtNode) error {
	ts := HandoffStartTS(vars)
	if ts == 0 || HandoffBegin(stmt) {
		return nil
	}
	ClearHandoff(vars)
	return errors.Errorf("tidb-one transaction handoff: the statement after `SET %s = %d` must be BEGIN; the statement did not run", TxnStartTSVar, ts)
}
