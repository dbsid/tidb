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
	"strings"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
)

// FoundRowsVar reads and sets the value FOUND_ROWS() returns. When a session
// moves to a server that holds another value, the TiProxy locality-router
// sends `SET SESSION tidb_one_found_rows = n` in the same write as the next
// command that may read it.
const FoundRowsVar = "tidb_one_found_rows"

// KeepsResultState reports whether stmt only sets FoundRowsVar for the
// session. Such a statement passes the result state of the statement before
// it to the next statement: ROW_COUNT(), the warnings and errors, and whether
// its plan came from the plan cache or a binding. The router's SET then cannot
// change what the client's next statement reads.
func KeepsResultState(stmt ast.StmtNode) bool {
	set, ok := stmt.(*ast.SetStmt)
	if !ok || len(set.Variables) != 1 {
		return false
	}
	v := set.Variables[0]
	return v.IsSystem && !v.IsGlobal && !v.IsInstance &&
		strings.EqualFold(v.Name, FoundRowsVar) && variable.GetSysVar(FoundRowsVar) != nil
}
