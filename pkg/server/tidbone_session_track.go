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
	"encoding/binary"
	"math"
	"strconv"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/tidbone/sessiontrack"
)

// tidb-one session tracking for the TiProxy locality-router.
//
// A router that moves a session between servers at transaction boundaries
// enables it with `SET SESSION tidb_one_session_track = ON`. The setting is
// part of the session states, so it follows the session when it migrates.
// While it is on, the server status of every OK and EOF packet carries:
//
//   - TiDBOneStatusStateChanged (0x4000, SERVER_SESSION_STATE_CHANGED): the
//     statement may have changed state that `SHOW SESSION_STATES` carries;
//   - TiDBOneStatusLastInsertID (0x8000): the statement set LAST_INSERT_ID();
//     an OK packet then holds the new value in its last-insert-id field;
//   - TiDBOneStatusUnmigratable (0x0004): the session holds state that cannot
//     migrate safely (local temporary tables, advisory locks, LOCK TABLES,
//     sandbox mode, a pending SET TRANSACTION).
//
// The router removes these bits before it forwards a packet to its client.
//
// With `tidb_one_txn_handoff = ON` as well, `tidb_one_txn_start_ts` arms the
// start TS of the next BEGIN (see sessiontrack.TxnHandoffVar), and an OK
// packet written while BEGIN / START TRANSACTION is the last statement and its
// transaction is open carries:
//
//   - TiDBOneStatusTxnStartTS (0x0020, SERVER_QUERY_NO_INDEX_USED, which TiDB
//     never sets): the last-insert-id field holds the start TS of the
//     transaction instead of LAST_INSERT_ID().
//
// `tidb_one_found_rows` reads and sets the value FOUND_ROWS() returns. On a
// server the session moved to, the router sets it in the same write as the
// next command that may read it, so that FOUND_ROWS() still describes the last
// result set the client read on another server. A SET of only this variable
// passes ROW_COUNT() and the warnings of the statement before it to the next
// statement (sessiontrack.KeepsResultState).
const (
	TiDBOneSessionTrack       = "tidb_one_session_track"
	TiDBOneFoundRows          = sessiontrack.FoundRowsVar
	TiDBOneStatusUnmigratable = uint16(0x0004)
	TiDBOneStatusTxnStartTS   = uint16(0x0020)
	TiDBOneStatusStateChanged = uint16(0x4000)
	TiDBOneStatusLastInsertID = uint16(0x8000)
	tidbOneStatusMask         = TiDBOneStatusUnmigratable | TiDBOneStatusTxnStartTS |
		TiDBOneStatusStateChanged | TiDBOneStatusLastInsertID
)

func init() {
	variable.RegisterSysVar(&variable.SysVar{
		Scope: vardef.ScopeSession,
		Name:  TiDBOneSessionTrack,
		Value: vardef.Off,
		Type:  vardef.TypeBool,
	})
	// The router sets the session group on each backend connection of a
	// client session; see sessiontrack.SessionGroupVar.
	variable.RegisterSysVar(&variable.SysVar{
		Scope:    vardef.ScopeSession,
		Name:     sessiontrack.SessionGroupVar,
		Value:    "0",
		Type:     vardef.TypeUnsigned,
		MinValue: 0,
		MaxValue: math.MaxUint64,
		SetSession: func(s *variable.SessionVars, val string) error {
			g, err := strconv.ParseUint(val, 10, 64)
			if err != nil {
				return err
			}
			sessiontrack.SetConnGroup(s.ConnectionID, g)
			return nil
		},
	})
	variable.RegisterSysVar(&variable.SysVar{
		Scope: vardef.ScopeSession,
		Name:  sessiontrack.TxnHandoffVar,
		Value: vardef.Off,
		Type:  vardef.TypeBool,
	})
	variable.RegisterSysVar(&variable.SysVar{
		Scope:    vardef.ScopeSession,
		Name:     sessiontrack.TxnStartTSVar,
		Value:    "0",
		Type:     vardef.TypeUnsigned,
		MinValue: 0,
		MaxValue: math.MaxUint64,
		SetSession: func(s *variable.SessionVars, val string) error {
			if val == "0" {
				return nil
			}
			if !tidbOneTracking(s) || !tidbOneHandoff(s) {
				return errors.Errorf("%s requires %s = ON and %s = ON", sessiontrack.TxnStartTSVar, TiDBOneSessionTrack, sessiontrack.TxnHandoffVar)
			}
			if s.InTxn() {
				return errors.Errorf("%s cannot be set in a transaction", sessiontrack.TxnStartTSVar)
			}
			return nil
		},
		// A one-shot setting of the router: it never moves with the session.
		GetStateValue: func(*variable.SessionVars) (string, bool, error) {
			return "", false, nil
		},
	})
	variable.RegisterSysVar(&variable.SysVar{
		Scope:    vardef.ScopeSession,
		Name:     TiDBOneFoundRows,
		Value:    "0",
		Type:     vardef.TypeUnsigned,
		MinValue: 0,
		MaxValue: math.MaxUint64,
		SetSession: func(s *variable.SessionVars, val string) error {
			n, err := strconv.ParseUint(val, 10, 64)
			if err != nil {
				return err
			}
			// A statement without a result set leaves LastFoundRows alone,
			// so the SET itself does not overwrite it.
			s.LastFoundRows = n
			return nil
		},
		GetSession: func(s *variable.SessionVars) (string, error) {
			return strconv.FormatUint(s.LastFoundRows, 10), nil
		},
		// The session states carry the value as found-rows.
		GetStateValue: func(*variable.SessionVars) (string, bool, error) {
			return "", false, nil
		},
	})
	sessiontrack.EnableGroups()
}

// tidbOneForgetConn drops a closed connection from its session group.
func (cc *clientConn) tidbOneForgetConn() {
	sessiontrack.ForgetConn(cc.connectionID)
}

func tidbOneTracking(vars *variable.SessionVars) bool {
	v, ok := vars.GetSystemVar(TiDBOneSessionTrack)
	return ok && v == vardef.On
}

func tidbOneHandoff(vars *variable.SessionVars) bool {
	v, ok := vars.GetSystemVar(sessiontrack.TxnHandoffVar)
	return ok && v == vardef.On
}

// tidbOneBeginStmt records, before stmt runs, whether it may change the
// migratable session state. The flag is kept in the session status so that
// every OK / EOF packet of the statement reports it. It fails, and stmt must
// not run, when a transaction handoff is armed and stmt is not its BEGIN.
func (cc *clientConn) tidbOneBeginStmt(stmt ast.StmtNode) error {
	vars := cc.ctx.GetSessionVars()
	if err := sessiontrack.CheckHandoff(vars, stmt); err != nil {
		return err
	}
	changed := tidbOneTracking(vars) && sessiontrack.MayChangeSessionState(stmt)
	if changed || vars.Status()&TiDBOneStatusStateChanged != 0 {
		vars.SetStatusFlag(TiDBOneStatusStateChanged, changed)
	}
	return nil
}

// tidbOneBeginExecute is tidbOneBeginStmt for a binary-protocol execution of
// prepStmt; it inspects the prepared statement, not the EXECUTE wrapper.
func (cc *clientConn) tidbOneBeginExecute(prepStmt any, execStmt *ast.ExecuteStmt) error {
	if p, ok := prepStmt.(*plannercore.PlanCacheStmt); ok && p.PreparedAst != nil {
		return cc.tidbOneBeginStmt(p.PreparedAst.Stmt)
	}
	return cc.tidbOneBeginStmt(execStmt)
}

// tidbOneCheckDispatch guards non-query wire commands when a transaction
// handoff start TS is armed, ensuring early returns or non-SQL commands cannot
// leave TxnStartTSVar armed for a subsequent query. No-reply MySQL commands
// (ComStmtClose, ComStmtSendLongData) must clear the armed TS without emitting
// an unsolicited ERR packet.
func (cc *clientConn) tidbOneCheckDispatch(cmd byte) (bool, error) {
	vars := cc.ctx.GetSessionVars()
	if sessiontrack.HandoffStartTS(vars) == 0 {
		return false, nil
	}
	switch cmd {
	case mysql.ComQuery, mysql.ComStmtExecute:
		return false, nil
	case mysql.ComQuit, mysql.ComResetConnection, mysql.ComChangeUser, mysql.ComStmtClose:
		sessiontrack.ClearHandoff(vars)
		return false, nil
	case mysql.ComStmtSendLongData:
		sessiontrack.ClearHandoff(vars)
		return true, nil
	default:
		return true, sessiontrack.CheckHandoff(vars, nil)
	}
}

// tidbOneCheckQuery rejects and disarms an armed handoff start TS before any
// handleQuery early return (parse failure, empty query, multi-statement batch,
// or point-plan prefetch) unless the packet is a single handoff BEGIN.
func (cc *clientConn) tidbOneCheckQuery(stmts []ast.StmtNode) error {
	vars := cc.ctx.GetSessionVars()
	if sessiontrack.HandoffStartTS(vars) == 0 {
		return nil
	}
	if len(stmts) == 1 && sessiontrack.HandoffBegin(stmts[0]) {
		return nil
	}
	return sessiontrack.CheckHandoff(vars, nil)
}

// tidbOneCheckStmtExecute rejects and disarms an armed handoff start TS on
// COM_STMT_EXECUTE before packet-length, cursor-flag, or parameter-decoding
// early returns unless the prepared statement is a handoff BEGIN.
func (cc *clientConn) tidbOneCheckStmtExecute(data []byte) error {
	vars := cc.ctx.GetSessionVars()
	if sessiontrack.HandoffStartTS(vars) == 0 {
		return nil
	}
	if len(data) >= 9 {
		stmtID := binary.LittleEndian.Uint32(data[0:4])
		if cc.ctx.GetStatement(int(stmtID)) != nil {
			if prep, err := vars.GetPreparedStmtByID(stmtID); err == nil {
				if p, ok := prep.(*plannercore.PlanCacheStmt); ok && p.PreparedAst != nil && sessiontrack.HandoffBegin(p.PreparedAst.Stmt) {
					if data[4]&(mysql.CursorTypeForUpdate|mysql.CursorTypeScrollable) == 0 {
						return nil
					}
				}
			}
		}
	}
	return sessiontrack.CheckHandoff(vars, nil)
}

func (cc *clientConn) tidbOneIsHandoffBegin(vars *variable.SessionVars) bool {
	var stmt ast.StmtNode
	if cc.ctx.Session != nil {
		stmt = sessiontxn.GetTxnManager(cc.ctx.Session).GetCurrentStmt()
	}
	if es, ok := stmt.(*ast.ExecuteStmt); ok {
		if prep, err := plannercore.GetPreparedStmt(es, vars); err == nil && prep != nil && prep.PreparedAst != nil {
			stmt = prep.PreparedAst.Stmt
		}
	}
	if stmt == nil && vars.StmtCtx != nil && vars.StmtCtx.OriginalSQL != "" {
		if parsed, err := parser.New().ParseOneStmt(vars.StmtCtx.OriginalSQL, "", ""); err == nil {
			stmt = parsed
		}
	}
	return sessiontrack.HandoffBegin(stmt)
}

// tidbOneOK reports the start TS of the transaction a BEGIN started in the
// status and last-insert-id fields of an OK packet, when the router asked for
// it (see TiDBOneStatusTxnStartTS). Only BEGIN forms accepted by HandoffBegin
// advertise a handoff start TS.
func (cc *clientConn) tidbOneOK(status uint16, lastInsertID uint64) (uint16, uint64) {
	vars := cc.ctx.GetSessionVars()
	if vars.StmtCtx == nil || vars.StmtCtx.StmtType != "Begin" || !vars.InTxn() ||
		!tidbOneTracking(vars) || !tidbOneHandoff(vars) {
		return status, lastInsertID
	}
	vars.TxnCtxMu.Lock()
	ts := vars.TxnCtx.StartTS
	stale := vars.TxnCtx.IsStaleness
	vars.TxnCtxMu.Unlock()
	if ts == 0 || stale || !cc.tidbOneIsHandoffBegin(vars) {
		return status, lastInsertID
	}
	return status | TiDBOneStatusTxnStartTS, ts
}

// tidbOneStatus adds the per-packet tracking bits to a server status.
func (cc *clientConn) tidbOneStatus(status uint16) uint16 {
	vars := cc.ctx.GetSessionVars()
	if !tidbOneTracking(vars) {
		return status &^ tidbOneStatusMask
	}
	if vars.StmtCtx != nil && vars.StmtCtx.LastInsertID > 0 {
		status |= TiDBOneStatusLastInsertID
	}
	if b, ok := cc.ctx.Session.(interface{ TiDBOneMigrationBlocked() bool }); ok && b.TiDBOneMigrationBlocked() {
		status |= TiDBOneStatusUnmigratable
	}
	return status
}
