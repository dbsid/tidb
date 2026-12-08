package variable

import (
	"testing"

	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/stretchr/testify/require"
)

func TestCSEFairLockingDefaultOff(t *testing.T) {
	got := GlobalSystemVariableInitialValue(
		vardef.TiDBPessimisticTransactionFairLocking,
		BoolToOnOff(vardef.DefTiDBPessimisticTransactionFairLocking),
	)
	require.Equal(t, vardef.Off, got)
}
