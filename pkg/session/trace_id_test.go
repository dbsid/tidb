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

package session

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/stretchr/testify/require"
)

func TestResetStmtTraceIDSkipsWhenTracingDisabled(t *testing.T) {
	prevCat := tracing.GetEnabledCategories()
	t.Cleanup(func() {
		tracing.SetCategories(prevCat)
	})

	tracing.SetCategories(0)
	require.False(t, traceevent.IsEnabled(traceevent.AllCategories))
	require.False(t, traceevent.IsFlightRecorderEnabled())

	se := &session{sessionVars: variable.NewSessionVars(nil)}
	se.sessionVars.PrevTraceID = []byte("stale-trace-id")

	baseCtx := context.Background()
	ctx, prev := resetStmtTraceID(baseCtx, se)
	require.Nil(t, prev)
	require.Empty(t, traceevent.TraceIDFromContext(ctx))
	require.Nil(t, se.sessionVars.PrevTraceID)
	require.Equal(t, baseCtx, se.currentCtx)

	// When any trace category is enabled, resetStmtTraceID must generate and chain trace IDs.
	tracing.SetCategories(traceevent.StmtLifecycle)
	se.sessionVars.TxnCtx.StartTS = 100
	se.sessionVars.TxnCtx.StatementCount = 1
	ctx1, prev1 := resetStmtTraceID(baseCtx, se)
	id1 := traceevent.TraceIDFromContext(ctx1)
	require.Nil(t, prev1)
	require.NotEmpty(t, id1)
	require.Equal(t, id1, se.sessionVars.PrevTraceID)

	se.sessionVars.TxnCtx.StatementCount = 2
	ctx2, prev2 := resetStmtTraceID(baseCtx, se)
	id2 := traceevent.TraceIDFromContext(ctx2)
	require.Equal(t, id1, prev2)
	require.NotEmpty(t, id2)
	require.NotEqual(t, id1, id2)

	// When categories are disabled again, HTTP flight recorder alone must still enable trace IDs.
	tracing.SetCategories(0)
	eventCh := make(chan []tracing.Event, 16)
	var cfg traceevent.FlightRecorderConfig
	cfg.Initialize()
	fr, err := traceevent.StartHTTPFlightRecorder(eventCh, &cfg)
	require.NoError(t, err)
	t.Cleanup(func() { fr.Close() })
	require.True(t, traceevent.IsFlightRecorderEnabled())

	se.sessionVars.TxnCtx.StatementCount = 3
	ctx3, prev3 := resetStmtTraceID(baseCtx, se)
	id3 := traceevent.TraceIDFromContext(ctx3)
	require.Equal(t, id2, prev3)
	require.NotEmpty(t, id3)

	fr.Close()
	require.False(t, traceevent.IsFlightRecorderEnabled())
}
