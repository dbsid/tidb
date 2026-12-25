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

package server

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	autoid "github.com/pingcap/tidb/pkg/autoid_service"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/extstore"
	"github.com/pingcap/tidb/pkg/server/internal/packetio"
	"github.com/pingcap/tidb/pkg/server/internal/testutil"
	"github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/util/arena"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/replayer"
	"github.com/stretchr/testify/require"
	uatomic "go.uber.org/atomic"
)

type testStandbyController struct{}

func (*testStandbyController) WaitForActivate() {}

func (*testStandbyController) EndStandby(error) {}

func (*testStandbyController) Handler(*Server) (string, *http.ServeMux) {
	return "/test-standby/", http.NewServeMux()
}

func (*testStandbyController) OnConnActive() {}

func (*testStandbyController) PrepareForActivation(StandbyReadyServer) error { return nil }

func (*testStandbyController) OnServerCreated(*Server) {}

func (*testStandbyController) OnServerShutdown(StandbyShutdownServer) {}

func TestIssue46197(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tidbdrv := NewTiDBDriver(store)
	cfg := util.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	defer server.Close()

	// Mock the content of the SQL file in PacketIO buffer.
	// First 4 bytes are the header, followed by the actual content.
	// This acts like we are sending "select * from t1;" from the client when tidb requests the "a.txt" file.
	var inBuffer bytes.Buffer
	_, err = inBuffer.Write([]byte{0x11, 0x00, 0x00, 0x01})
	require.NoError(t, err)
	_, err = inBuffer.Write([]byte("select * from t1;"))
	require.NoError(t, err)

	// clientConn setup
	brc := util.NewBufferedReadConn(&testutil.BytesConn{Buffer: inBuffer})
	pkt := packetio.New(brc)
	pkt.SetBufWriter(bufio.NewWriter(bytes.NewBuffer(nil)))
	cc := &clientConn{
		server:     server,
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        pkt,
		capability: mysql.ClientLocalFiles,
	}
	cc.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})

	tk.MustExec("use test")
	tk.MustExec("create table t1 (a int, b int)")

	// 3 is mysql.ComQuery, followed by the SQL text.
	require.NoError(t, cc.dispatch(ctx, []byte("\u0003plan replayer dump explain 'a.txt'")))

	// clean up
	path := testdata.ConvertRowsToStrings(tk.MustQuery("select @@tidb_last_plan_replayer_token").Rows())
	require.NoError(t, storage.DeleteFile(ctx, filepath.Join(replayer.GetPlanReplayerDirName(), path[0])))
}

func TestGetConAttrs(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tidbdrv := NewTiDBDriver(store)
	cfg := util.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)

	cc := &clientConn{
		server:     server,
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		attrs: map[string]string{
			"_client_name": "tidb_test",
		},
		user:     "userA",
		peerHost: "foo.example.com",
	}
	cc.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})
	server.registerConn(cc)

	// Connection IDs come from a process-wide counter, so this session is not
	// always ID 1 when another test in the same shard creates a testkit first.
	connID := tk.Session().GetSessionVars().ConnectionID

	// Get attributes for all clients
	attrs := server.GetConAttrs(nil)
	require.Equal(t, "tidb_test", attrs[connID]["_client_name"])

	// Get attributes for userA@foo.example.com, which should have results for this connection.
	userA := &auth.UserIdentity{Username: "userA", Hostname: "foo.example.com"}
	attrs = server.GetConAttrs(userA)
	require.Equal(t, "tidb_test", attrs[connID]["_client_name"])
	_, hasClientName := attrs[connID]
	require.True(t, hasClientName)

	// Get attributes for userB@foo.example.com, which should NOT have results for this connection.
	userB := &auth.UserIdentity{Username: "userB", Hostname: "foo.example.com"}
	attrs = server.GetConAttrs(userB)
	_, hasClientName = attrs[connID]
	require.False(t, hasClientName)

	newConn := func(connID uint64, gwConnID string) *clientConn {
		tk := testkit.NewTestKit(t, store)
		cc := &clientConn{
			connectionID: connID,
			server:       server,
			alloc:        arena.NewAllocator(1024),
			chunkAlloc:   chunk.NewAllocator(),
			pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
			attrs: map[string]string{
				tidbGatewayAttrsConnKey: gwConnID,
			},
		}
		cc.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})
		require.True(t, server.registerConn(cc))
		return cc
	}

	const normalCloseMsg = sessmgr.NormalCloseMsgKillStmt
	keyspaceName := keyspace.GetKeyspaceNameBySettings()
	noStandbyConn := newConn(100, "gw-no-standby")
	server.KillWithNormalCloseMsg(noStandbyConn.connectionID, false, false, false, normalCloseMsg)
	require.Empty(t, server.GetNormalClosedConn(keyspaceName, "gw-no-standby"))

	server.StandbyController = &testStandbyController{}
	killConn := newConn(101, "gw-kill-connection")
	require.Empty(t, server.GetNormalClosedConn(keyspaceName, "gw-kill-connection"))
	server.KillWithNormalCloseMsg(killConn.connectionID, false, false, false, normalCloseMsg)
	require.Equal(t, normalCloseMsg, server.GetNormalClosedConn(keyspaceName, "gw-kill-connection"))
	require.Equal(t, int32(connStatusWaitShutdown), killConn.getStatus())

	queryConn := newConn(102, "gw-kill-query")
	server.KillWithNormalCloseMsg(queryConn.connectionID, true, false, false, normalCloseMsg)
	require.Empty(t, server.GetNormalClosedConn(keyspaceName, "gw-kill-query"))
}

func TestSeverHealth(t *testing.T) {
	RunInGoTestChan = make(chan struct{})
	RunInGoTest = true
	store := testkit.CreateMockStore(t)
	tidbdrv := NewTiDBDriver(store)
	cfg := util.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	require.False(t, server.health.Load(), "server should not be healthy")
	go func() {
		err = server.Run(nil)
		require.NoError(t, err)
	}()
	defer server.Close()
	for range RunInGoTestChan {
		// wait for server to be healthy
	}
	require.True(t, server.health.Load(), "server should be healthy")
}

func TestInitTiDBListenerIsIdempotent(t *testing.T) {
	originalRunInGoTest := RunInGoTest
	RunInGoTest = true
	t.Cleanup(func() {
		RunInGoTest = originalRunInGoTest
	})

	socketDir := t.TempDir()

	cfg := util.NewTestConfig()
	cfg.Port = 0
	cfg.Status.ReportStatus = false
	cfg.Socket = filepath.Join(socketDir, "normal.sock")
	svr := NewTestServer(cfg)
	t.Cleanup(svr.Close)

	require.NoError(t, svr.initTiDBListener())
	require.NotNil(t, svr.Listener())
	require.NotNil(t, svr.Socket())
	listenAddr := svr.Listener().Addr().String()

	require.NoError(t, svr.initTiDBListener())
	require.Equal(t, listenAddr, svr.Listener().Addr().String())
	require.NotNil(t, svr.Socket())

	t.Run("diagnostic skip grant", func(t *testing.T) {
		if !intest.InTest {
			t.Skip("diagnosticmode.SetForTest requires the intest build tag")
		}
		t.Cleanup(diagnosticmode.SetForTest(true))

		t.Run("socket only", func(t *testing.T) {
			cfg := util.NewTestConfig()
			cfg.Security.SkipGrantTable = true
			cfg.Port = 0
			cfg.Socket = filepath.Join(socketDir, "diagnostic.sock")
			svr := NewTestServer(cfg)
			t.Cleanup(svr.Close)

			require.NoError(t, svr.initTiDBListener())
			require.Nil(t, svr.Listener())
			require.NotNil(t, svr.Socket())
			socket := svr.Socket()
			require.NoError(t, svr.initTiDBListener())
			require.Nil(t, svr.Listener())
			require.Same(t, socket, svr.Socket())
			require.Zero(t, cfg.Port)
		})

		for _, name := range []string{"configured TCP", "existing TCP listener", "missing socket"} {
			t.Run(name, func(t *testing.T) {
				cfg := util.NewTestConfig()
				cfg.Security.SkipGrantTable = true
				cfg.Port = 0
				cfg.Socket = filepath.Join(socketDir, "diagnostic.sock")
				svr := NewTestServer(cfg)
				t.Cleanup(svr.Close)
				switch name {
				case "configured TCP":
					cfg.Port = 4000
				case "existing TCP listener":
					var err error
					svr.listener, err = net.Listen("tcp", "127.0.0.1:0")
					require.NoError(t, err)
				case "missing socket":
					cfg.Socket = ""
				}
				require.ErrorContains(t, svr.initTiDBListener(), "requires a Unix socket and no MySQL TCP listener")
				require.Nil(t, svr.Socket())
			})
		}
	})
}

func TestServerShutdownFlags(t *testing.T) {
	svr := NewTestServer(util.NewTestConfig())
	require.False(t, svr.GetForceShutdown())
	require.False(t, svr.GetNeedRequestMgrFree())

	svr.SetForceShutdown()
	svr.SetNeedRequestMgrFree()
	require.True(t, svr.GetForceShutdown())
	require.True(t, svr.GetNeedRequestMgrFree())
}

type mockStandbyController struct {
	serverHealth         bool
	serverInShutdownMode bool
	called               chan struct{}
}

func (c *mockStandbyController) WaitForActivate() {}

func (c *mockStandbyController) EndStandby(error) {}

func (c *mockStandbyController) Handler(_ *Server) (string, *http.ServeMux) {
	return "", nil
}

func (c *mockStandbyController) OnConnActive() {}

func (c *mockStandbyController) PrepareForActivation(StandbyReadyServer) error { return nil }

func (c *mockStandbyController) OnServerCreated(_ *Server) {}

func (c *mockStandbyController) OnServerShutdown(svr StandbyShutdownServer) {
	server := svr.(*Server)
	c.serverHealth = server.Health()
	c.serverInShutdownMode = server.inShutdownMode.Load()
	close(c.called)
}

func TestStartShutdownMarksUnhealthyBeforeStarterCallback(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}

	originalMode := deploymode.Get()
	require.NoError(t, deploymode.Set(deploymode.Starter))
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(originalMode))
	})

	svr := NewTestServer(util.NewTestConfig())
	svr.health = uatomic.NewBool(true)
	svr.inShutdownMode = uatomic.NewBool(false)
	svr.StandbyController = &mockStandbyController{called: make(chan struct{})}

	svr.startShutdown()

	controller := svr.StandbyController.(*mockStandbyController)
	require.False(t, controller.serverHealth)
	require.True(t, controller.serverInShutdownMode)
	select {
	case <-controller.called:
	default:
		require.Fail(t, "starter shutdown callback was not called")
	}
}

func TestStartShutdownWithinCapsGracefulWait(t *testing.T) {
	cfg := util.NewTestConfig()
	cfg.GracefulWaitBeforeShutdown = 30
	svr := NewTestServer(cfg)
	svr.health = uatomic.NewBool(true)
	svr.inShutdownMode = uatomic.NewBool(false)

	start := time.Now()
	svr.startShutdownWithin(20 * time.Millisecond)
	require.Less(t, time.Since(start), 5*time.Second)
	require.False(t, svr.health.Load())
}

func TestCloseWithinRejectsNewConnectionsDuringGracefulWait(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tidbdrv := NewTiDBDriver(store)
	cfg := util.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	cfg.GracefulWaitBeforeShutdown = 5

	RunInGoTestChan = make(chan struct{})
	svr, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	svr.SetDomain(dom)

	runDone := make(chan error, 1)
	go func() {
		runDone <- svr.Run(nil)
	}()
	<-RunInGoTestChan

	addr := svr.ListenAddr().String()

	// Before CloseWithin starts, a client connecting to the SQL listener receives the MySQL greeting.
	preConn, err := net.DialTimeout("tcp", addr, time.Second)
	require.NoError(t, err)
	require.NoError(t, preConn.SetReadDeadline(time.Now().Add(time.Second)))
	greetingHeader := make([]byte, 4)
	_, err = io.ReadFull(preConn, greetingHeader)
	require.NoError(t, err)
	require.NoError(t, preConn.Close())

	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		svr.CloseWithin(400 * time.Millisecond)
	}()

	require.Eventually(t, func() bool {
		return svr.inShutdownMode.Load() && !svr.health.Load()
	}, 200*time.Millisecond, 5*time.Millisecond)

	// Confirm CloseWithin is still sleeping inside startShutdownWithin.
	select {
	case <-closeDone:
		t.Fatal("CloseWithin returned before graceful wait elapsed")
	default:
	}

	// Any newly dialed TCP connection during the graceful wait must be rejected immediately.
	conn, dialErr := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if dialErr == nil {
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
		n, readErr := conn.Read(make([]byte, 16))
		_ = conn.Close()
		require.Zero(t, n)
		require.Error(t, readErr)
	}

	<-closeDone
	require.NoError(t, <-runDone)
}

type blockingCloseListener struct {
	net.Listener
	closeOnce    sync.Once
	closeEntered chan struct{}
	releaseClose chan struct{}
}

func (l *blockingCloseListener) Close() error {
	l.closeOnce.Do(func() {
		close(l.closeEntered)
		<-l.releaseClose
	})
	return l.Listener.Close()
}

func TestCloseWithinStalledCloseListenerDoesNotDeadlockDrainAndKill(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tidbdrv := NewTiDBDriver(store)
	cfg := util.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	cfg.GracefulWaitBeforeShutdown = 1

	RunInGoTestChan = make(chan struct{})
	svr, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	svr.SetDomain(dom)

	baseLn := svr.listener
	if baseLn == nil {
		baseLn, err = net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
	}
	bl := &blockingCloseListener{
		Listener:     baseLn,
		closeEntered: make(chan struct{}),
		releaseClose: make(chan struct{}),
	}
	svr.listener = bl
	releaseClose := sync.OnceFunc(func() { close(bl.releaseClose) })

	runDone := make(chan error, 1)
	go func() {
		defer close(runDone)
		runDone <- svr.Run(nil)
	}()
	t.Cleanup(func() {
		releaseClose()
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			svr.CloseWithin(0)
		}()
		select {
		case <-stopped:
		case <-time.After(2 * time.Second):
			t.Error("server cleanup did not finish")
		}
		select {
		case <-runDone:
		case <-time.After(2 * time.Second):
			t.Error("server still running after listener cleanup")
		}
	})
	select {
	case <-RunInGoTestChan:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not start")
	}

	// Register two active client connections: cc1 will disconnect directly while
	// closeListener is stalled; cc2 will be terminated by DrainClientsWithin -> KillAllConnections.
	newRegisteredConn := func() (*clientConn, net.Conn) {
		se, seErr := session.CreateSession4Test(store)
		require.NoError(t, seErr)
		clientSide, serverSide := net.Pipe()
		cc := svr.newConn(serverSide)
		cc.SetCtx(&TiDBContext{Session: se})
		cc.CompareAndSwapStatus(cc.getStatus(), connStatusDispatching)
		require.True(t, svr.registerConn(cc))
		return cc, clientSide
	}

	cc1, client1 := newRegisteredConn()
	defer func() { _ = client1.Close() }()
	cc2, client2 := newRegisteredConn()
	defer func() { _ = client2.Close() }()
	require.Equal(t, 2, svr.ConnectionCount())

	// Simulate cc2's connection loop waking up when KillAllConnections closes its socket.
	cc2Exited := make(chan struct{})
	go func() {
		defer close(cc2Exited)
		defer close(cc2.quit)
		buf := make([]byte, 1)
		_, _ = cc2.bufReadConn.Read(buf)
		_ = cc2.Close()
	}()

	// Start CloseWithin; it flips health=false + inShutdownMode=true under rwlock,
	// releases rwlock, sleeps 20ms, and then stalls inside closeListener().
	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		svr.CloseWithin(20 * time.Millisecond)
	}()

	select {
	case <-bl.closeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("CloseWithin did not reach stalled closeListener in time")
	}
	require.False(t, svr.health.Load())
	require.True(t, svr.inShutdownMode.Load())

	// While CloseWithin is stalled inside closeListener (simulating Phase 1 timeout),
	// client disconnect (cc1.Close), DrainClientsWithin, and KillAllConnections must
	// all complete without deadlocking on s.rwlock.
	cc1Done := make(chan error, 1)
	go func() {
		defer close(cc1.quit)
		cc1Done <- cc1.Close()
	}()
	select {
	case closeErr := <-cc1Done:
		require.NoError(t, closeErr)
	case <-time.After(2 * time.Second):
		t.Fatal("client disconnect deadlocked on s.rwlock while closeListener was stalled")
	}
	require.Equal(t, 1, svr.ConnectionCount())

	drainDone := make(chan error, 1)
	go func() {
		drainDone <- svr.DrainClientsWithin(30*time.Millisecond, 500*time.Millisecond)
	}()
	select {
	case drainErr := <-drainDone:
		require.NoError(t, drainErr)
	case <-time.After(2 * time.Second):
		t.Fatal("DrainClientsWithin deadlocked on s.rwlock while closeListener was stalled")
	}
	select {
	case <-cc2Exited:
	case <-time.After(2 * time.Second):
		t.Fatal("second connection did not exit after drain")
	}
	require.Zero(t, svr.ConnectionCount())

	// Direct KillAllConnections also must not deadlock while closeListener is stalled.
	killDone := make(chan struct{})
	go func() {
		defer close(killDone)
		svr.KillAllConnections()
	}()
	select {
	case <-killDone:
	case <-time.After(2 * time.Second):
		t.Fatal("KillAllConnections deadlocked while closeListener was stalled")
	}

	// A concurrent CloseWithin serializes on closeMu without holding s.rwlock.
	secondCloseDone := make(chan struct{})
	go func() {
		defer close(secondCloseDone)
		svr.CloseWithin(0)
	}()

	// Unblock closeListener and verify clean exit.
	releaseClose()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("CloseWithin did not finish after releasing closeListener")
	}
	select {
	case <-secondCloseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("second CloseWithin did not finish after releasing closeListener")
	}
	select {
	case runErr := <-runDone:
		require.NoError(t, runErr)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit after releasing closeListener")
	}
}

func TestStartNetworkListenerNilInShutdownModeAndLazyInit(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, ln.Close())

	// Bare Server with nil inShutdownMode must not panic when Accept observes closed listener.
	s := &Server{cfg: util.NewTestConfig(), clients: make(map[uint64]*clientConn)}
	errCh := make(chan error, 1)
	s.startNetworkListener(ln, false, errCh)
	require.Error(t, <-errCh)

	// CloseWithin lazily initializes inShutdownMode under s.rwlock safely even when nil.
	s.CloseWithin(0)
	require.NotNil(t, s.inShutdownMode)
	require.True(t, s.inShutdownMode.Load())
}

func TestCloseWithinConcurrentWithStartStatusHTTP(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tidbdrv := NewTiDBDriver(store)

	for i := range 12 {
		cfg := util.NewTestConfig()
		cfg.Host = "127.0.0.1"
		cfg.Port = 0
		cfg.Status.StatusHost = "127.0.0.1"
		cfg.Status.StatusPort = 0
		cfg.Status.ReportStatus = true
		cfg.GracefulWaitBeforeShutdown = 0

		svr, err := NewServer(cfg, tidbdrv)
		require.NoError(t, err)
		svr.SetDomain(dom)
		// Pre-seed a mock AutoIDService on odd rounds to exercise closeMu
		// serialization across IsAutoIDOwner / AutoIDServiceClose / closeListener.
		if i%2 == 1 {
			svr.closeMu.Lock()
			svr.autoIDService = &autoid.Service{}
			svr.closeMu.Unlock()
		}

		startGate := make(chan struct{})
		var (
			wg       sync.WaitGroup
			startErr error
		)
		wg.Add(3)
		go func(iter int) {
			defer wg.Done()
			<-startGate
			if iter%3 == 1 {
				time.Sleep(time.Duration(iter%4) * 250 * time.Microsecond)
			}
			startErr = svr.startStatusHTTP()
		}(i)
		go func(iter int) {
			defer wg.Done()
			<-startGate
			if iter%3 == 0 {
				time.Sleep(time.Duration(iter%5) * 250 * time.Microsecond)
			}
			svr.CloseWithin(0)
		}(i)
		go func() {
			defer wg.Done()
			<-startGate
			_ = svr.IsAutoIDOwner()
			_, _ = svr.GetStatusServerAddr()
			svr.AutoIDServiceClose()
		}()
		close(startGate)
		wg.Wait()
		require.NoError(t, startErr)

		// Ensure any spawned startHTTPServer goroutine has observed shutdown and
		// released its resources rather than leaking grpcServer/statusServer/statusListener.
		require.Eventually(t, func() bool {
			svr.closeMu.Lock()
			gSrv := svr.grpcServer
			aSvc := svr.autoIDService
			sLn := svr.statusListener
			svr.closeMu.Unlock()
			if gSrv != nil || aSvc != nil || svr.statusServer.Load() != nil {
				return false
			}
			if sLn != nil {
				if c, dialErr := net.DialTimeout("tcp", sLn.Addr().String(), 50*time.Millisecond); dialErr == nil {
					_ = c.Close()
					return false
				}
			}
			return true
		}, 2*time.Second, 10*time.Millisecond)
		require.False(t, svr.Health())
		require.True(t, svr.inShutdownMode.Load())
	}
}

func TestCloseWithinBeforeRunPreventsHealthFlipAndHang(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tidbdrv := NewTiDBDriver(store)

	t.Run("closed before Run enters", func(t *testing.T) {
		cfg := util.NewTestConfig()
		cfg.Host = "127.0.0.1"
		cfg.Port = 0
		cfg.Status.StatusHost = "127.0.0.1"
		cfg.Status.StatusPort = 0
		cfg.Status.ReportStatus = true

		RunInGoTestChan = make(chan struct{})
		svr, err := NewServer(cfg, tidbdrv)
		require.NoError(t, err)
		svr.SetDomain(dom)

		svr.CloseWithin(0)
		require.False(t, svr.Health())

		runDone := make(chan error, 1)
		go func() {
			runDone <- svr.Run(dom)
		}()
		select {
		case runErr := <-runDone:
			require.NoError(t, runErr)
		case <-time.After(2 * time.Second):
			t.Fatal("svr.Run hung after CloseWithin(0) ran before initTiDBListener")
		}
		require.False(t, svr.Health())
		require.Nil(t, svr.Listener())
		require.Nil(t, svr.Socket())
	})

	t.Run("closed while Run waits on ForceInitStats before initTiDBListener", func(t *testing.T) {
		origForce := config.GetGlobalConfig().Performance.ForceInitStats
		config.UpdateGlobal(func(conf *config.Config) {
			conf.Performance.ForceInitStats = true
		})
		t.Cleanup(func() {
			config.UpdateGlobal(func(conf *config.Config) {
				conf.Performance.ForceInitStats = origForce
			})
		})

		origInitStatsDone := dom.StatsHandle().InitStatsDone
		blockedStatsDone := make(chan struct{})
		dom.StatsHandle().InitStatsDone = blockedStatsDone
		t.Cleanup(func() {
			dom.StatsHandle().InitStatsDone = origInitStatsDone
		})

		cfg := util.NewTestConfig()
		cfg.Host = "127.0.0.1"
		cfg.Port = 0
		cfg.Status.ReportStatus = false

		RunInGoTestChan = make(chan struct{})
		svr, err := NewServer(cfg, tidbdrv)
		require.NoError(t, err)
		svr.SetDomain(dom)

		runDone := make(chan error, 1)
		go func() {
			defer close(runDone)
			runDone <- svr.Run(dom)
		}()
		releaseStats := sync.OnceFunc(func() { close(blockedStatsDone) })
		t.Cleanup(func() {
			releaseStats()
			select {
			case <-runDone:
			case <-time.After(2 * time.Second):
				t.Error("server still running after releasing InitStatsDone")
			}
		})
		time.Sleep(20 * time.Millisecond)

		// Trigger CloseWithin(0) while Run is parked before initTiDBListener.
		svr.CloseWithin(0)
		select {
		case runErr := <-runDone:
			require.NoError(t, runErr)
		case <-time.After(2 * time.Second):
			t.Fatal("svr.Run hung when CloseWithin(0) arrived during ForceInitStats wait")
		}
		releaseStats()
		require.False(t, svr.Health())
		require.Nil(t, svr.Listener())
		require.Nil(t, svr.Socket())
	})

	t.Run("Run enters during CloseWithin graceful wait", func(t *testing.T) {
		cfg := util.NewTestConfig()
		cfg.Host = "127.0.0.1"
		cfg.Port = 0
		cfg.Status.ReportStatus = false
		cfg.GracefulWaitBeforeShutdown = 5

		RunInGoTestChan = make(chan struct{})
		svr, err := NewServer(cfg, tidbdrv)
		require.NoError(t, err)
		svr.SetDomain(dom)

		closeDone := make(chan struct{})
		go func() {
			defer close(closeDone)
			svr.CloseWithin(120 * time.Millisecond)
		}()
		require.Eventually(t, func() bool {
			return svr.inShutdownMode.Load() && !svr.Health()
		}, 200*time.Millisecond, 2*time.Millisecond)

		runDone := make(chan error, 1)
		go func() {
			runDone <- svr.Run(nil)
		}()
		select {
		case runErr := <-runDone:
			require.NoError(t, runErr)
		case <-time.After(2 * time.Second):
			t.Fatal("svr.Run hung when invoked during CloseWithin graceful wait")
		}
		require.False(t, svr.Health())
		require.Nil(t, svr.Listener())
		<-closeDone
		require.False(t, svr.Health())
	})
}
