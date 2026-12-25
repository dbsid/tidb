// Copyright 2015 PingCAP, Inc.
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

package domain

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/owner"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	stmtsummaryv2 "github.com/pingcap/tidb/pkg/util/stmtsummary/v2"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"go.etcd.io/etcd/tests/v3/integration"
)

type fakeExternalWorkloadManager struct {
	role         config.ExternalWorkloadRole
	updatedValue *bool
}

func (m *fakeExternalWorkloadManager) Close() error { return nil }
func (m *fakeExternalWorkloadManager) Role() config.ExternalWorkloadRole {
	return m.role
}
func (*fakeExternalWorkloadManager) Meta() *keyspacepb.KeyspaceMeta { return nil }
func (*fakeExternalWorkloadManager) InitializeGCV2(context.Context, time.Duration) error {
	return nil
}
func (*fakeExternalWorkloadManager) AbortGCV2(context.Context) error { return nil }
func (*fakeExternalWorkloadManager) RegisterGCV2(context.Context, uint64, time.Duration) error {
	return nil
}
func (*fakeExternalWorkloadManager) RecycleGCV2(context.Context, uint64) error {
	return nil
}
func (*fakeExternalWorkloadManager) UpdateGCLifeTime(context.Context, time.Duration) error {
	return nil
}
func (*fakeExternalWorkloadManager) RegisterTTLTableInfo(context.Context, int64, bool) error {
	return nil
}
func (*fakeExternalWorkloadManager) DeleteTTLTableInfo(context.Context, int64) error {
	return nil
}
func (*fakeExternalWorkloadManager) RecycleTTLTask(context.Context, uint64) error {
	return nil
}
func (m *fakeExternalWorkloadManager) UpdateTTLJobEnable(_ context.Context, ttlJobEnable bool) error {
	m.updatedValue = &ttlJobEnable
	return nil
}
func (*fakeExternalWorkloadManager) RegisterAutoAnalyze(context.Context, uint64) error {
	return nil
}
func (*fakeExternalWorkloadManager) RecycleAutoAnalyze(context.Context, uint64) error {
	return nil
}

func TestInfo(t *testing.T) {
	t.Skip("TestInfo will hang currently, it should be fixed later")

	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 will create file contains a colon which is not allowed on Windows")
	}

	integration.BeforeTestExternal(t)

	if !unixSocketAvailable() {
		t.Skip("ETCD use ip:port as unix socket address, skip when it is unavailable.")
	}

	// NOTICE: this failpoint has been REMOVED, be aware of this if you want to reopen this test.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/infosync/FailPlacement", `return(true)`))

	s, err := mockstore.NewMockStore()
	require.NoError(t, err)

	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)

	mockStore := &mockEtcdBackend{
		Storage: s,
		pdAddrs: []string{cluster.Members[0].GRPCURL()}}
	ddlLease := 80 * time.Millisecond
	dom := NewDomain(mockStore, ddlLease, 0, 0, mockFactory)
	defer func() {
		dom.Close()
		err := s.Close()
		require.NoError(t, err)
	}()

	client := cluster.RandClient()
	dom.etcdClient = client
	// Mock new DDL and init the schema syncer with etcd client.
	goCtx := context.Background()
	dom.ddl, dom.ddlExecutor = ddl.NewDDL(
		goCtx,
		ddl.WithEtcdClient(dom.GetEtcdClient()),
		ddl.WithStore(s),
		ddl.WithInfoCache(dom.infoCache),
		ddl.WithLease(ddlLease),
		ddl.WithSchemaLoader(dom.isSyncer),
	)
	ddl.DisableTiFlashPoll(dom.ddl)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/MockReplaceDDL", `return(true)`))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/NoDDLDispatchLoop", `return(true)`))
	require.NoError(t, dom.Init(sysMockFactory, nil))
	require.NoError(t, dom.Start(ddl.Bootstrap))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/NoDDLDispatchLoop"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/domain/MockReplaceDDL"))

	// Test for GetServerInfo and GetServerInfoByID.
	ddlID := dom.ddl.GetID()
	serverInfo, err := infosync.GetServerInfo()
	require.NoError(t, err)

	info, err := infosync.GetServerInfoByID(goCtx, ddlID)
	require.NoError(t, err)

	if serverInfo.ID != info.ID {
		t.Fatalf("server self info %v, info %v", serverInfo, info)
	}

	_, err = infosync.GetServerInfoByID(goCtx, "not_exist_id")
	require.Error(t, err)
	require.Equal(t, "[info-syncer] get /tidb/server/info/not_exist_id failed", err.Error())

	// Test for GetAllServerInfo.
	infos, err := infosync.GetAllServerInfo(goCtx)
	require.NoError(t, err)
	require.Lenf(t, infos, 1, "server one info %v, info %v", infos[ddlID], info)
	require.Equalf(t, info.ID, infos[ddlID].ID, "server one info %v, info %v", infos[ddlID], info)

	// Test the scene where syncer.Done() gets the information.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/schemaver/ErrorMockSessionDone", `return(true)`))
	<-dom.ddl.SchemaSyncer().Done()
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/schemaver/ErrorMockSessionDone"))
	time.Sleep(15 * time.Millisecond)
	syncerStarted := false
	for range 1000 {
		if dom.GetSchemaValidator().IsStarted() {
			syncerStarted = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.True(t, syncerStarted)

	stmt := &ast.CreateDatabaseStmt{
		Name: ast.NewCIStr("aaa"),
		// Make sure loading schema is normal.
		Options: []*ast.DatabaseOption{
			{
				Tp:    ast.DatabaseOptionCharset,
				Value: "utf8",
			},
			{
				Tp:    ast.DatabaseOptionCollate,
				Value: "utf8_bin",
			},
		},
	}
	ctx := mock.NewContext()
	require.NoError(t, dom.ddlExecutor.CreateSchema(ctx, stmt))
	require.NoError(t, dom.isSyncer.Reload())
	require.Equal(t, int64(1), dom.InfoSchema().SchemaMetaVersion())

	// Test for RemoveServerInfo.
	dom.info.ServerInfoSyncer().RemoveServerInfo()
	infos, err = infosync.GetAllServerInfo(goCtx)
	require.NoError(t, err)
	require.Len(t, infos, 0)

	// Test for acquireServerID & refreshServerIDTTL
	err = dom.acquireServerID(goCtx)
	require.NoError(t, err)
	require.NotEqual(t, 0, dom.ServerID())

	err = dom.refreshServerIDTTL(goCtx)
	require.NoError(t, err)

	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/domain/infosync/FailPlacement"))
}

func TestStatWorkRecoverFromPanic(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)

	ddlLease := 80 * time.Millisecond
	dom := NewDomain(store, ddlLease, 0, 0, mockFactory)

	metrics.PanicCounter.Reset()
	// Since the stats lease is 0 now, so create a new ticker will panic.
	// Test that they can recover from panic correctly.
	dom.gcStatsWorker()
	dom.autoAnalyzeWorker()
	counter := metrics.PanicCounter.WithLabelValues(metrics.LabelDomain)
	pb := &dto.Metric{}
	err = counter.Write(pb)
	require.NoError(t, err)
	require.Equal(t, float64(2), pb.GetCounter().GetValue())

	// The domain has no stats handle, so each tick of gcStatsWorker panics on a nil pointer.
	// The worker recovers each panic and keeps running, so stats stay marked as updating.
	dom.statsLease = 10 * time.Millisecond
	dom.statsOwner = owner.NewMockManager(context.Background(), "test", store, "stats-owner-test")
	dom.SetStatsUpdating(true)
	dom.wg.Run(dom.gcStatsWorker, "gcStatsWorker")
	require.Eventually(t, func() bool {
		return counter.Write(pb) == nil && pb.GetCounter().GetValue() >= 4
	}, 5*time.Second, 10*time.Millisecond)
	require.True(t, dom.StatsUpdating())

	scope := dom.GetScope("status")
	require.Equal(t, variable.DefaultStatusVarScopeFlag, scope)

	// default expiredTimeStamp4PC = "0000-00-00 00:00:00"
	ts := types.NewTime(types.ZeroCoreTime, mysql.TypeTimestamp, types.DefaultFsp)
	expiredTimeStamp := dom.ExpiredTimeStamp4PC()
	require.Equal(t, expiredTimeStamp, ts)

	// set expiredTimeStamp4PC to "2023-08-02 12:15:00"
	ts, _ = types.ParseTimestamp(types.DefaultStmtNoWarningContext, "2023-08-02 12:15:00")
	dom.SetExpiredTimeStamp4PC(ts)
	expiredTimeStamp = dom.ExpiredTimeStamp4PC()
	require.Equal(t, expiredTimeStamp, ts)

	err = store.Close()
	require.NoError(t, err)

	isClose := dom.isClose()
	require.False(t, isClose)

	dom.Close()
	isClose = dom.isClose()
	require.True(t, isClose)
}

func TestUpdateExternalWorkloadTTLJobEnableOnlyFromMaster(t *testing.T) {
	dom := NewMockDomain()
	master := &fakeExternalWorkloadManager{role: config.RoleMaster}
	dom.SetExternalWorkloadManager(master)
	require.NoError(t, dom.updateExternalWorkloadTTLJobEnable(context.Background(), false))
	require.NotNil(t, master.updatedValue)
	require.False(t, *master.updatedValue)

	ttlWorker := &fakeExternalWorkloadManager{role: config.RoleTTLTaskWorker}
	dom.SetExternalWorkloadManager(ttlWorker)
	require.NoError(t, dom.updateExternalWorkloadTTLJobEnable(context.Background(), true))
	require.Nil(t, ttlWorker.updatedValue)
}

func TestShouldStartTTLJobManagerWithExternalWorkloadRole(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	dom := NewMockDomain()
	require.True(t, dom.shouldStartTTLJobManager())

	dom.SetExternalWorkloadManager(&fakeExternalWorkloadManager{role: config.RoleMaster})
	require.False(t, dom.shouldStartTTLJobManager())

	dom.SetExternalWorkloadManager(&fakeExternalWorkloadManager{role: config.RoleTTLTaskWorker})
	require.True(t, dom.shouldStartTTLJobManager())

	dom.SetExternalWorkloadManager(nil)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.ExternalWorkload.Enable = true
		conf.ExternalWorkload.Role = config.RoleMaster
	})
	require.False(t, dom.shouldStartTTLJobManager())

	config.UpdateGlobal(func(conf *config.Config) {
		conf.ExternalWorkload.Role = config.RoleTTLTaskWorker
	})
	require.False(t, dom.shouldStartTTLJobManager())
}

// ETCD use ip:port as unix socket address, however this address is invalid on windows.
// We have to skip some of the test in such case.
// https://github.com/etcd-io/etcd/blob/f0faa5501d936cd8c9f561bb9d1baca70eb67ab1/pkg/types/urls.go#L42
func unixSocketAvailable() bool {
	c, err := net.Listen("unix", "127.0.0.1:0")
	if err == nil {
		_ = c.Close()
		return true
	}
	return false
}

func mockFactory() (pools.Resource, error) {
	return nil, errors.New("mock factory should not be called")
}

type stmtSummarySysVarContext struct {
	*mock.Context
	rows []chunk.Row
}

func (c *stmtSummarySysVarContext) GetRestrictedSQLExecutor() sqlexec.RestrictedSQLExecutor {
	return c
}

func (c *stmtSummarySysVarContext) ExecRestrictedSQL(context.Context, []sqlexec.OptionFuncAlias, string, ...any) ([]chunk.Row, []*resolve.ResultField, error) {
	return c.rows, nil, nil
}

// Regression coverage for issue #69913's repeated sysvar-cache rebuild path.
func TestLoadSysVarCacheLoopReappliesStmtSummaryInternalQuery(t *testing.T) {
	require.False(t, config.GetGlobalConfig().Instance.StmtSummaryEnablePersistent)

	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	dom := NewDomain(store, 80*time.Millisecond, 0, 0, mockFactory)
	t.Cleanup(func() {
		dom.Close()
		require.NoError(t, store.Close())
	})

	ctx := &stmtSummarySysVarContext{
		Context: mock.NewContext(),
		rows: []chunk.Row{
			chunk.MutRowFromValues(vardef.TiDBStmtSummaryInternalQuery, vardef.Off).ToRow(),
			// This lightweight Domain does not start DDL, so keep the MDL callback
			// from calling its DDL-owned hook while rebuilding unrelated sysvars.
			chunk.MutRowFromValues(vardef.TiDBEnableMDL, variable.BoolToOnOff(vardef.IsMDLEnabled())).ToRow(),
		},
	}

	originalInternalEnabled := stmtsummaryv2.EnabledInternal()
	t.Cleanup(func() {
		require.NoError(t, stmtsummaryv2.SetEnableInternalQuery(originalInternalEnabled))
	})
	require.NoError(t, stmtsummaryv2.SetEnableInternalQuery(false))
	require.False(t, stmtsummaryv2.EnabledInternal())

	stmtSummarySysVar := variable.GetSysVar(vardef.TiDBStmtSummaryInternalQuery)
	require.NotNil(t, stmtSummarySysVar)
	wrappedStmtSummarySysVar := *stmtSummarySysVar
	originalSetGlobal := wrappedStmtSummarySysVar.SetGlobal
	appliedCount := 0
	wrappedStmtSummarySysVar.SetGlobal = func(ctx context.Context, vars *variable.SessionVars, val string) error {
		require.Equal(t, vardef.Off, val)
		appliedCount++
		return originalSetGlobal(ctx, vars, val)
	}
	variable.RegisterSysVar(&wrappedStmtSummarySysVar)
	t.Cleanup(func() {
		variable.RegisterSysVar(stmtSummarySysVar)
	})

	require.NoError(t, dom.LoadSysVarCacheLoop(ctx))
	require.False(t, stmtsummaryv2.EnabledInternal())
	require.Equal(t, 1, appliedCount)

	// The persisted and local values both remain OFF. A second rebuild must still
	// invoke the callback, which runs the internal-summary cleanup path again.
	require.NoError(t, dom.rebuildSysVarCache(ctx))
	require.False(t, stmtsummaryv2.EnabledInternal())
	require.Equal(t, 2, appliedCount)
}

func sysMockFactory(*Domain) (pools.Resource, error) {
	return nil, nil
}

type mockEtcdBackend struct {
	kv.Storage
	pdAddrs []string
}

func (mebd *mockEtcdBackend) EtcdAddrs() ([]string, error) {
	return mebd.pdAddrs, nil
}

func (mebd *mockEtcdBackend) GetPDAddrs() ([]string, error) {
	return mebd.pdAddrs, nil
}

func (mebd *mockEtcdBackend) TLSConfig() *tls.Config { return nil }

func (mebd *mockEtcdBackend) StartGCWorker() error {
	panic("not implemented")
}

func TestClosestReplicaReadChecker(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)

	ddlLease := 80 * time.Millisecond
	dom := NewDomain(store, ddlLease, 0, 0, mockFactory)
	defer func() {
		dom.Close()
		require.Nil(t, store.Close())
	}()
	dom.sysVarCache.Lock()
	dom.sysVarCache.global = map[string]string{
		vardef.TiDBReplicaRead: "closest-adaptive",
	}
	dom.sysVarCache.Unlock()
	_, err = infosync.GlobalInfoSyncerInit(context.Background(), "", nil, nil, nil, nil, nil, nil, false, nil)
	require.NoError(t, err)

	makeFailpointRes := func(v any) string {
		bytes, err := json.Marshal(v)
		require.NoError(t, err)
		return fmt.Sprintf("return(`%s`)", string(bytes))
	}

	mockedAllServerInfos := map[string]*serverinfo.ServerInfo{
		"s1": {
			StaticInfo: serverinfo.StaticInfo{
				ID: "s1",
			},
			DynamicInfo: serverinfo.DynamicInfo{
				Labels: map[string]string{
					"zone": "zone1",
				},
			},
		},
		"s2": {
			StaticInfo: serverinfo.StaticInfo{
				ID: "s2",
			},
			DynamicInfo: serverinfo.DynamicInfo{
				Labels: map[string]string{
					"zone": "zone2",
				},
			},
		},
	}

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", makeFailpointRes(mockedAllServerInfos)))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/infosync/mockGetServerInfo", makeFailpointRes(mockedAllServerInfos["s2"])))

	stores := []*metapb.Store{
		{
			Labels: []*metapb.StoreLabel{
				{
					Key:   "zone",
					Value: "zone1",
				},
			},
		},
		{
			Labels: []*metapb.StoreLabel{
				{
					Key:   "zone",
					Value: "zone2",
				},
			},
		},
		{
			Labels: []*metapb.StoreLabel{
				{
					Key:   "zone",
					Value: "zone3",
				},
			},
		},
	}

	enabled := variable.IsAdaptiveReplicaReadEnabled()

	ctx := context.Background()
	pdClient := &mockInfoPdClient{}

	// check error
	pdClient.err = errors.New("mock error")
	err = dom.checkReplicaRead(ctx, pdClient)
	require.Error(t, err)
	require.Equal(t, enabled, variable.IsAdaptiveReplicaReadEnabled())

	// labels matches, should be enabled
	pdClient.err = nil
	pdClient.stores = stores[:2]
	variable.SetEnableAdaptiveReplicaRead(false)
	err = dom.checkReplicaRead(ctx, pdClient)
	require.Nil(t, err)
	require.True(t, variable.IsAdaptiveReplicaReadEnabled())

	// labels don't match, should disable the flag
	for _, i := range []int{0, 1, 3} {
		pdClient.stores = stores[:i]
		variable.SetEnableAdaptiveReplicaRead(true)
		err = dom.checkReplicaRead(ctx, pdClient)
		require.Nil(t, err)
		require.False(t, variable.IsAdaptiveReplicaReadEnabled())
	}

	// partial matches
	mockedAllServerInfos = map[string]*serverinfo.ServerInfo{
		"s1": {
			StaticInfo: serverinfo.StaticInfo{
				ID: "s1",
			},
			DynamicInfo: serverinfo.DynamicInfo{
				Labels: map[string]string{
					"zone": "zone1",
				},
			},
		},
		"s2": {
			StaticInfo: serverinfo.StaticInfo{
				ID: "s2",
			},
			DynamicInfo: serverinfo.DynamicInfo{
				Labels: map[string]string{
					"zone": "zone2",
				},
			},
		},
		"s22": {
			StaticInfo: serverinfo.StaticInfo{
				ID: "s22",
			},
			DynamicInfo: serverinfo.DynamicInfo{
				Labels: map[string]string{
					"zone": "zone2",
				},
			},
		},
		"s3": {
			StaticInfo: serverinfo.StaticInfo{
				ID: "s3",
			},
			DynamicInfo: serverinfo.DynamicInfo{
				Labels: map[string]string{
					"zone": "zone3",
				},
			},
		},
		"s4": {
			StaticInfo: serverinfo.StaticInfo{
				ID: "s4",
			},
			DynamicInfo: serverinfo.DynamicInfo{
				Labels: map[string]string{
					"zone": "zone4",
				},
			},
		},
	}
	pdClient.stores = stores
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", makeFailpointRes(mockedAllServerInfos)))
	cases := []struct {
		id      string
		matches bool
	}{
		{
			id:      "s1",
			matches: true,
		},
		{
			id:      "s2",
			matches: true,
		},
		{
			id:      "s22",
			matches: false,
		},
		{
			id:      "s3",
			matches: true,
		},
		{
			id:      "s4",
			matches: false,
		},
	}
	for _, c := range cases {
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/infosync/mockGetServerInfo", makeFailpointRes(mockedAllServerInfos[c.id])))
		variable.SetEnableAdaptiveReplicaRead(!c.matches)
		err = dom.checkReplicaRead(ctx, pdClient)
		require.Nil(t, err)
		require.Equal(t, c.matches, variable.IsAdaptiveReplicaReadEnabled())
	}

	variable.SetEnableAdaptiveReplicaRead(true)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/domain/infosync/mockGetServerInfo"))
}

type mockInfoPdClient struct {
	pd.Client
	stores []*metapb.Store
	err    error
}

func (c *mockInfoPdClient) GetAllStores(context.Context, ...opt.GetStoreOption) ([]*metapb.Store, error) {
	return c.stores, c.err
}

func TestIsAnalyzeTableSQL(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "normal sql",
			sql:  "analyze table test.t",
		},
		{
			name: "normal sql with extra space",
			sql:  " analyze table test.t ",
		},
		{
			name: "normal capital sql with extra space",
			sql:  " ANALYZE TABLE test.t ",
		},
		{
			name: "single line comment",
			sql:  "/* axxxx */ analyze table test.t",
		},
		{
			name: "multi-line comment",
			sql: `/*
		/*> this is a
		/*> multiple-line comment
		/*> */ analyze table test.t`,
		},
		{
			name: "hint comment",
			sql:  "/*+ hint */ analyze table test.t",
		},
		{
			name: "no space",
			sql:  "/*+ hint */analyze table test.t",
		},
	}

	for _, tt := range tests {
		require.True(t, isAnalyzeTableSQL(tt.sql))
	}
}

type stubCommitTSSnapshot struct {
	kv.Snapshot
	commitTS    uint64
	keyCommitTS map[string]uint64
}

func (s *stubCommitTSSnapshot) Get(_ context.Context, k kv.Key, _ ...kv.GetOption) (kv.ValueEntry, error) {
	if s.keyCommitTS != nil {
		if ts, ok := s.keyCommitTS[string(k)]; ok {
			return kv.ValueEntry{Value: []byte("x"), CommitTS: ts}, nil
		}
		return kv.ValueEntry{}, kv.ErrNotExist
	}
	return kv.ValueEntry{Value: []byte("x"), CommitTS: s.commitTS}, nil
}

func TestSysVarCacheEmbeddedHelpers(t *testing.T) {
	// Verify SetEmbeddedSysVarReloadBetweenReadsHookForTest swaps and restores cleanly.
	called := 0
	func() {
		restore := SetEmbeddedSysVarReloadBetweenReadsHookForTest(func() { called++ })
		defer restore()
		if h := embeddedSysVarReloadBetweenReadsHook.Load(); h != nil {
			(*h)()
		}
		require.Equal(t, 1, called)
	}()
	require.Nil(t, embeddedSysVarReloadBetweenReadsHook.Load())

	healCalled := 0
	func() {
		restoreHeal := SetEmbeddedSysVarBeforeHealRejectedHookForTest(func() { healCalled++ })
		defer restoreHeal()
		if h := embeddedSysVarBeforeHealRejectedHook.Load(); h != nil {
			(*h)()
		}
		require.Equal(t, 1, healCalled)
	}()
	require.Nil(t, embeddedSysVarBeforeHealRejectedHook.Load())

	// Verify SyncLocalEmbeddedServerMemoryLimitCache updates global and session entries.
	dom := &Domain{}
	dom.sysVarCache.global = map[string]string{vardef.TiDBServerMemoryLimit: "3GiB"}
	dom.sysVarCache.session = map[string]string{vardef.TiDBServerMemoryLimit: "3GiB"}
	dom.SyncLocalEmbeddedServerMemoryLimitCache("2GiB")
	require.Equal(t, "2GiB", dom.sysVarCache.global[vardef.TiDBServerMemoryLimit])
	require.Equal(t, "2GiB", dom.sysVarCache.session[vardef.TiDBServerMemoryLimit])

	// Verify HydrateEmbeddedMemoryLimitTipFromStateKey fails closed when COMMENT
	// was externally modified while ActiveCommitTS is still unbound (H6).
	const gvTableID int64 = 101
	const swappedTableID int64 = 202
	gvKey := tablecodec.EncodeRowKeyWithHandle(gvTableID, kv.IntHandle(1))
	gvKeyHex := hex.EncodeToString(gvKey)
	swappedKey := tablecodec.EncodeRowKeyWithHandle(swappedTableID, kv.IntHandle(1))
	stateKey := kv.Key("state-key")

	snapSameTxn := &stubCommitTSSnapshot{
		keyCommitTS: map[string]uint64{
			string(stateKey): 777,
			string(gvKey):    777,
		},
	}
	state := memory.EmbeddedMemoryLimitPersistState{
		StateSeq: 5,
		Pending: []memory.PendingEmbeddedMemoryLimitEntry{
			{OrigKeyHex: gvKeyHex, OrigCommitTS: 100, ActiveKeyHex: gvKeyHex, ActiveCommitTS: 0, Restored: true, Val: "3GiB"},
		},
	}
	tamperErr := HydrateEmbeddedMemoryLimitTipFromStateKey(context.Background(), snapSameTxn, stateKey, "maintenance annotation", &state, true, gvTableID, gvKey)
	require.ErrorContains(t, tamperErr, "mysql.tidb state row metadata modified externally")
	require.Equal(t, uint64(0), state.Pending[0].ActiveCommitTS)

	// I8: Even with the canonical seq-bound COMMENT, if mysql.tidb's CommitTS exceeds
	// the unbound business write's CommitTS (comment edit+restore or mysql.tidb copy/swap),
	// hydration MUST fail closed without setting ActiveCommitTS.
	canonicalComment := memory.FormatEmbeddedMemoryLimitStateComment(state.StateSeq)
	snapTamperedState := &stubCommitTSSnapshot{
		keyCommitTS: map[string]uint64{
			string(stateKey): 888,
			string(gvKey):    777,
		},
	}
	i8Err := HydrateEmbeddedMemoryLimitTipFromStateKey(context.Background(), snapTamperedState, stateKey, canonicalComment, &state, true, gvTableID, gvKey)
	require.ErrorContains(t, i8Err, "embedded tidb_server_memory_limit state metadata modified externally: state row commitTS exceeds unbound pending business write")
	require.Equal(t, uint64(0), state.Pending[0].ActiveCommitTS)

	// I8 + H5: Legitimate mysql.global_variables table swap (different physical table ID)
	// does NOT trigger false tampering error and leaves tip non-owning.
	swappedState := state
	swappedState.Pending = append([]memory.PendingEmbeddedMemoryLimitEntry(nil), state.Pending...)
	require.NoError(t, HydrateEmbeddedMemoryLimitTipFromStateKey(context.Background(), snapTamperedState, stateKey, canonicalComment, &swappedState, true, swappedTableID, swappedKey))
	ownsSwapped, _, ownsErr := OwnsPendingEntryLiveRowAtSnapshot(context.Background(), snapTamperedState, swappedState.Pending[0], true, "3GiB", swappedTableID, swappedKey)
	require.NoError(t, ownsErr)
	require.False(t, ownsSwapped)

	// I8: Legitimate post-T1 external UPDATE on mysql.global_variables (gvCommitTS > stateCommitTS)
	// succeeds without error and leaves tip non-owning.
	snapExtUpdate := &stubCommitTSSnapshot{
		keyCommitTS: map[string]uint64{
			string(stateKey): 777,
			string(gvKey):    900,
		},
	}
	extState := state
	extState.Pending = append([]memory.PendingEmbeddedMemoryLimitEntry(nil), state.Pending...)
	require.NoError(t, HydrateEmbeddedMemoryLimitTipFromStateKey(context.Background(), snapExtUpdate, stateKey, canonicalComment, &extState, true, gvTableID, gvKey))
	ownsExt, _, ownsErr := OwnsPendingEntryLiveRowAtSnapshot(context.Background(), snapExtUpdate, extState.Pending[0], true, "3GiB", gvTableID, gvKey)
	require.NoError(t, ownsErr)
	require.False(t, ownsExt)

	// With the canonical seq-bound COMMENT and exact same-transaction commitTS proof,
	// HydrateEmbeddedMemoryLimitTipFromStateKey stamps exact restore commitTS only once.
	require.NoError(t, HydrateEmbeddedMemoryLimitTipFromStateKey(context.Background(), snapSameTxn, stateKey, canonicalComment, &state, true, gvTableID, gvKey))
	require.Equal(t, uint64(777), state.Pending[0].ActiveCommitTS)
	require.Equal(t, uint64(100), state.Pending[0].OrigCommitTS)

	// Once ActiveCommitTS is bound, subsequent loads at a higher mysql.tidb CommitTS
	// or edited COMMENT must NOT overwrite ActiveCommitTS or fail.
	snap2 := &stubCommitTSSnapshot{
		keyCommitTS: map[string]uint64{
			string(stateKey): 999,
			string(gvKey):    777,
		},
	}
	require.NoError(t, HydrateEmbeddedMemoryLimitTipFromStateKey(context.Background(), snap2, stateKey, "maintenance annotation", &state, true, gvTableID, gvKey))
	require.Equal(t, uint64(777), state.Pending[0].ActiveCommitTS)

	// I8 invariant guard: SaveEmbeddedMemoryLimitStateOnlyInTxn refuses any mysql.tidb-only
	// save whose pending tip still has ActiveCommitTS == 0.
	_, unboundSaveErr := SaveEmbeddedMemoryLimitStateOnlyInTxn(context.Background(), nil, 1, memory.EmbeddedMemoryLimitPersistState{
		Pending: []memory.PendingEmbeddedMemoryLimitEntry{
			{OrigKeyHex: gvKeyHex, ActiveKeyHex: gvKeyHex, Val: "3GiB"},
		},
	})
	require.ErrorContains(t, unboundSaveErr, "refusing mysql.tidb-only embedded memory limit state save with unbound pending tip")

	// Verify LookupSystemTableInfo propagates missing InfoSchema errors with context.
	_, lookupErr := LookupSystemTableInfo(context.Background(), nil, nil, mysql.GlobalVariablesTable, "unit-test")
	require.ErrorContains(t, lookupErr, "missing infoschema")
	require.ErrorContains(t, lookupErr, "unit-test")

	// Maintenance #2: UNION fallback propagates LookupSystemTableInfo errors fail-closed
	// instead of silently assuming tipOwnsLive=true when embedded budget is active.
	func() {
		defer memory.ClearEmbeddedMemoryBudget()
		memory.RegisterEmbeddedMemoryBudget(3<<30, false)
		_, _, _, _, unionErr := dom.fetchTableValuesAndEmbeddedLimitStateUnion(mock.NewContext())
		require.ErrorContains(t, unionErr, "lookup mysql.GLOBAL_VARIABLES metadata (before union sysvar read)")
	}()

	// Verify RevertLocalEmbeddedServerMemoryLimitIfUnchanged refuses to overwrite
	// a newer peer publication and atomically reverts only when seq + text match.
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	defer func() {
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
	}()

	const gib = uint64(1 << 30)
	variable.PublishServerMemoryLimit("3GiB", 3*gib)
	candSeq := memory.CurrentEmbeddedServerMemoryLimitPublishSeq()
	dom.sysVarCache.global[vardef.TiDBServerMemoryLimit] = "3GiB"
	dom.sysVarCache.session[vardef.TiDBServerMemoryLimit] = "3GiB"

	// Zero seq is a no-op.
	require.False(t, dom.RevertLocalEmbeddedServerMemoryLimitIfUnchanged(0, "3GiB", "2GiB", 2*gib))
	// Mismatched candidate text is a no-op.
	require.False(t, dom.RevertLocalEmbeddedServerMemoryLimitIfUnchanged(candSeq, "4GiB", "2GiB", 2*gib))
	// Simulate newer peer publication bumping publishSeq to 4GiB: revert MUST be a no-op.
	variable.PublishServerMemoryLimit("4GiB", 4*gib)
	dom.SyncLocalEmbeddedServerMemoryLimitCacheFromRuntime()
	require.Equal(t, "4GiB", dom.sysVarCache.global[vardef.TiDBServerMemoryLimit])
	require.False(t, dom.RevertLocalEmbeddedServerMemoryLimitIfUnchanged(candSeq, "3GiB", "2GiB", 2*gib))
	require.Equal(t, "4GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 4*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "4GiB", dom.sysVarCache.global[vardef.TiDBServerMemoryLimit])

	// When no newer publisher intervened, revert restores prevOrigin and cache atomically and bumps seq.
	variable.PublishServerMemoryLimit("3GiB", 3*gib)
	candSeq2 := memory.CurrentEmbeddedServerMemoryLimitPublishSeq()
	dom.SyncLocalEmbeddedServerMemoryLimitCacheFromRuntime()
	require.True(t, dom.RevertLocalEmbeddedServerMemoryLimitIfUnchanged(candSeq2, "3GiB", "2GiB", 2*gib))
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "2GiB", dom.sysVarCache.global[vardef.TiDBServerMemoryLimit])
	require.Equal(t, "2GiB", dom.sysVarCache.session[vardef.TiDBServerMemoryLimit])
	require.Greater(t, memory.CurrentEmbeddedServerMemoryLimitPublishSeq(), candSeq2)
}
