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

package variable

import (
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/stretchr/testify/require"
)

func TestFairLockingAndBulkDMLByFlavor(t *testing.T) {
	got := GlobalSystemVariableInitialValue(
		vardef.TiDBPessimisticTransactionFairLocking,
		BoolToOnOff(vardef.DefTiDBPessimisticTransactionFairLocking),
	)
	svFair := GetSysVar(vardef.TiDBPessimisticTransactionFairLocking)
	require.NotNil(t, svFair)
	svDML := GetSysVar(vardef.TiDBDMLType)
	require.NotNil(t, svDML)
	vars := NewSessionVars(nil)

	if kerneltype.IsCSE() {
		require.Equal(t, vardef.Off, got)
		_, err := svFair.Validate(vars, "ON", vardef.ScopeSession)
		require.ErrorContains(t, err, "not supported on CSE")
		_, err = svFair.Validate(vars, "OFF", vardef.ScopeSession)
		require.NoError(t, err)
		// Even if loaded from an existing global_variables row, SetSession keeps it disabled.
		require.NoError(t, svFair.SetSessionFromHook(vars, "ON"))
		require.False(t, vars.PessimisticTransactionFairLocking)

		_, err = svDML.Validate(vars, "bulk", vardef.ScopeSession)
		require.ErrorContains(t, err, "not supported on CSE")
		_, err = svDML.Validate(vars, "standard", vardef.ScopeSession)
		require.NoError(t, err)
	} else if !kerneltype.IsNextGen() {
		require.Equal(t, vardef.On, got)
		val, err := svFair.Validate(vars, "ON", vardef.ScopeSession)
		require.NoError(t, err)
		require.Equal(t, "ON", val)
		require.NoError(t, svFair.SetSessionFromHook(vars, "ON"))
		require.True(t, vars.PessimisticTransactionFairLocking)

		val, err = svDML.Validate(vars, "bulk", vardef.ScopeSession)
		require.NoError(t, err)
		require.Equal(t, "bulk", val)
	}
}
