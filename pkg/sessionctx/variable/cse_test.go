package variable

import (
	"testing"

	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/stretchr/testify/require"
)

func TestCSEFairLockingDefaultOffAndBlocked(t *testing.T) {
	got := GlobalSystemVariableInitialValue(
		vardef.TiDBPessimisticTransactionFairLocking,
		BoolToOnOff(vardef.DefTiDBPessimisticTransactionFairLocking),
	)
	require.Equal(t, vardef.Off, got)

	sv := GetSysVar(vardef.TiDBPessimisticTransactionFairLocking)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)
	_, err := sv.Validate(vars, "ON", vardef.ScopeSession)
	require.ErrorContains(t, err, "not supported on CSE")
	_, err = sv.Validate(vars, "OFF", vardef.ScopeSession)
	require.NoError(t, err)
	// Even if loaded from an existing global_variables row, SetSession keeps it disabled.
	require.NoError(t, sv.SetSessionFromHook(vars, "ON"))
	require.False(t, vars.PessimisticTransactionFairLocking)
}

func TestCSEBulkDMLBlocked(t *testing.T) {
	sv := GetSysVar(vardef.TiDBDMLType)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)
	_, err := sv.Validate(vars, "bulk", vardef.ScopeSession)
	require.ErrorContains(t, err, "not supported on CSE")
	_, err = sv.Validate(vars, "standard", vardef.ScopeSession)
	require.NoError(t, err)
}
