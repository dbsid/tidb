// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Connection-owned synchronous HTTP/2 (`h2c`) and fallback read transport for
//! synchronous SQL connections.

use std::any::Any;
use std::cell::{OnceCell, RefCell};
use std::future::{poll_fn, Future};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use tokio::runtime::{Builder, Handle, Runtime};

use super::direct_h2::{DirectBatchClient, DirectCallError, DirectTsoClient};
use super::{ConnectionInfo, KvClient, KvRpcClient, TikvConnect, TIKV_DIAL_TIMEOUT};
use crate::proto::{kvrpcpb, pdpb, tikvpb};
use crate::store::Request;
use crate::{Error, Result};

const MAX_DIRECT_BATCH_CLIENTS_PER_CONN: usize = 64;
const DIRECT_TSO_DIAL_TIMEOUT: Duration = Duration::from_secs(3);

/// Cleartext PD leader target eligible for direct synchronous/pipelined `/pdpb.PD/Tso`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectTsoTarget {
    pub address: String,
    pub cluster_id: u64,
    pub timeout: Duration,
}

/// Handle to an in-flight pipelined TSO request already written to the current
/// connection thread's dedicated PD socket.
///
/// Safe to send across threads (falls back cleanly if awaited from another thread),
/// and abandons its sequence number cleanly on drop without blocking.
pub struct DirectTsoPending {
    seq: u64,
    thread_id: ThreadId,
    address: String,
    cluster_id: u64,
    timeout: Duration,
    cross_thread_abandoned: Arc<super::direct_h2::CrossThreadAbandonedTso>,
    consumed: bool,
}

impl Drop for DirectTsoPending {
    fn drop(&mut self) {
        if self.consumed {
            return;
        }
        if std::thread::current().id() != self.thread_id {
            self.cross_thread_abandoned.push(self.seq);
            return;
        }
        let _ = CONNECTION.try_with(|state| {
            if let Ok(mut slot) = state.direct_tso.try_borrow_mut() {
                if let Some(client) = slot.as_mut() {
                    if client.address() == self.address && client.cluster_id() == self.cluster_id {
                        client.abandon_seq(self.seq);
                    }
                }
            }
        });
    }
}

#[derive(Default)]
struct Connection {
    // Drop the last private pool before shutting down its reactor.
    pool: RefCell<Option<(Arc<ConnectionInfo>, Arc<KvRpcClient>)>>,
    // Per-store persistent cleartext HTTP/2 BatchCommands connections.
    direct_batch: RefCell<Vec<(Arc<ConnectionInfo>, DirectBatchClient)>>,
    // Persistent cleartext HTTP/2 PD Tso connection for this SQL connection thread.
    direct_tso: RefCell<Option<DirectTsoClient>>,
    runtime: OnceCell<Option<Rc<Runtime>>>,
}

impl Connection {
    #[cfg(test)]
    fn has_transport(&self) -> bool {
        self.pool.borrow().is_some() || !self.direct_batch.borrow().is_empty()
    }
}

tokio::task_local! {
    static CONNECTION: Connection;
    static READ_REACTOR: Handle;
}

/// Own one socket's transport for its entire synchronous service loop. A pool
/// worker may service another socket after this scope has released its state.
pub fn serve<T>(connection: impl FnOnce() -> T) -> T {
    CONNECTION.sync_scope(Connection::default(), connection)
}

/// Drive a read from a synchronous connection worker. Background work
/// spawned by region discovery, PD and retries stays on the shared runtime.
/// Return the unpolled future when the caller needs its usual blocking bridge.
pub fn try_block_on<F: Future>(shared: &Handle, operation: F) -> std::result::Result<F::Output, F> {
    if Handle::try_current().is_ok()
        || shared.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread
    {
        return Err(operation);
    }
    let runtime = CONNECTION.try_with(|connection| {
        connection
            .runtime
            .get_or_init(|| {
                Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .ok()
                    .map(Rc::new)
            })
            .clone()
    });
    let Ok(Some(runtime)) = runtime else {
        return Err(operation);
    };
    Ok(runtime
        .block_on(READ_REACTOR.scope(runtime.handle().clone(), on_runtime(shared, operation))))
}

pub fn in_serve() -> bool {
    CONNECTION.try_with(|_| ()).is_ok()
}

pub fn is_active() -> bool {
    READ_REACTOR.try_with(|_| ()).is_ok()
}

fn read_reactor() -> Option<Handle> {
    READ_REACTOR.try_with(Clone::clone).ok()
}

fn with_direct_batch_client_ctx<C, T, E>(
    identity: &Arc<ConnectionInfo>,
    max_decode: usize,
    ctx: C,
    on_before_send: impl FnOnce(DirectCallError, C) -> E,
    op: impl FnOnce(&mut DirectBatchClient, C) -> std::result::Result<T, E>,
) -> std::result::Result<T, E> {
    if identity.closed.load(Ordering::Acquire) {
        return Err(on_before_send(
            DirectCallError::BeforeSend(Error::StringError(
                "direct_h2: shared connection pool closed".to_owned(),
            )),
            ctx,
        ));
    }
    let mut ctx_slot = Some(ctx);
    let inner = CONNECTION.try_with(|state| {
        let ctx = ctx_slot.take().expect("ctx present");
        let mut clients = match state.direct_batch.try_borrow_mut() {
            Ok(guard) => guard,
            Err(_) => {
                return Err((
                    DirectCallError::BeforeSend(Error::StringError(
                        "direct_h2: reentrant direct_batch borrow".to_owned(),
                    )),
                    ctx,
                ));
            }
        };
        let mut found_idx = None;
        let mut stale_addr_idx = None;
        for (idx, (owner, client)) in clients.iter().enumerate() {
            if Arc::ptr_eq(owner, identity) {
                if !client.is_closed() {
                    found_idx = Some(idx);
                } else {
                    stale_addr_idx = Some(idx);
                }
                break;
            }
            if owner.address == identity.address {
                stale_addr_idx = Some(idx);
            }
        }
        let idx = if let Some(idx) = found_idx {
            idx
        } else {
            if let Some(stale) = stale_addr_idx {
                clients.swap_remove(stale);
            } else if clients.len() >= MAX_DIRECT_BATCH_CLIENTS_PER_CONN {
                clients.remove(0);
            }
            let client = match DirectBatchClient::connect(
                &identity.address,
                TIKV_DIAL_TIMEOUT,
                max_decode,
            ) {
                Ok(c) => c,
                Err(e) => return Err((DirectCallError::BeforeSend(e), ctx)),
            };
            clients.push((Arc::clone(identity), client));
            clients.len() - 1
        };

        let res = op(&mut clients[idx].1, ctx);
        if res.is_err() || clients[idx].1.is_closed() {
            clients.swap_remove(idx);
        }
        Ok(res)
    });
    match inner {
        Ok(Ok(res)) => res,
        Ok(Err((err, ctx))) => Err(on_before_send(err, ctx)),
        Err(_) => Err(on_before_send(
            DirectCallError::BeforeSend(Error::StringError(
                "direct_h2: not inside connection_thread::serve".to_owned(),
            )),
            ctx_slot.take().expect("ctx untouched when try_with fails"),
        )),
    }
}

fn with_direct_batch_client<T>(
    identity: &Arc<ConnectionInfo>,
    max_decode: usize,
    op: impl FnOnce(&mut DirectBatchClient) -> std::result::Result<T, DirectCallError>,
) -> std::result::Result<T, DirectCallError> {
    with_direct_batch_client_ctx(identity, max_decode, (), |e, ()| e, |client, ()| op(client))
}

/// Ensures the thread-local direct h2c `BatchCommands` connection to `identity`
/// is connected and live before charging resource-control request tokens.
pub(crate) fn ensure_direct_batch_ready(identity: &Arc<ConnectionInfo>, max_decode: usize) -> bool {
    with_direct_batch_client(identity, max_decode, |_| Ok(())).is_ok()
}

#[allow(dead_code)]
pub(crate) fn call_direct_one(
    identity: &Arc<ConnectionInfo>,
    max_decode: usize,
    cmd: tikvpb::batch_commands_request::request::Cmd,
    timeout: Duration,
) -> Result<(
    tikvpb::batch_commands_response::response::Cmd,
    Option<kvrpcpb::HealthFeedback>,
)> {
    call_direct_one_cancellable(identity, max_decode, cmd, timeout, None)
}

pub(crate) fn call_direct_one_tracked(
    identity: &Arc<ConnectionInfo>,
    max_decode: usize,
    cmd: tikvpb::batch_commands_request::request::Cmd,
    timeout: Duration,
) -> std::result::Result<
    (
        tikvpb::batch_commands_response::response::Cmd,
        Option<kvrpcpb::HealthFeedback>,
    ),
    DirectCallError,
> {
    with_direct_batch_client(identity, max_decode, |client| {
        client.call_one_tracked_cancellable(cmd, timeout, None)
    })
}

pub(crate) fn call_direct_one_cancellable(
    identity: &Arc<ConnectionInfo>,
    max_decode: usize,
    cmd: tikvpb::batch_commands_request::request::Cmd,
    timeout: Duration,
    cancel: Option<&dyn Fn() -> bool>,
) -> Result<(
    tikvpb::batch_commands_response::response::Cmd,
    Option<kvrpcpb::HealthFeedback>,
)> {
    if cancel.is_some_and(|c| c()) {
        return Err(Error::ContextCanceled);
    }
    with_direct_batch_client(identity, max_decode, |client| {
        client.call_one_tracked_cancellable(cmd, timeout, cancel)
    })
    .map_err(DirectCallError::into_error)
}

/// Executes one `BatchCommands` command on the connection thread's direct h2c
/// socket and returns the original command back alongside either the response
/// or the error without cloning the request payload.
pub(crate) fn call_direct_one_recoverable_cancellable(
    identity: &Arc<ConnectionInfo>,
    max_decode: usize,
    cmd: tikvpb::batch_commands_request::request::Cmd,
    timeout: Duration,
    cancel: Option<&dyn Fn() -> bool>,
) -> std::result::Result<
    (
        tikvpb::batch_commands_request::request::Cmd,
        tikvpb::batch_commands_response::response::Cmd,
        Option<kvrpcpb::HealthFeedback>,
    ),
    (
        DirectCallError,
        tikvpb::batch_commands_request::request::Cmd,
    ),
> {
    if cancel.is_some_and(|c| c()) {
        return Err((DirectCallError::BeforeSend(Error::ContextCanceled), cmd));
    }
    with_direct_batch_client_ctx(
        identity,
        max_decode,
        cmd,
        |err, cmd| (err, cmd),
        |client, cmd| client.call_one_recoverable_cancellable(cmd, timeout, cancel),
    )
}

/// Synchronously executes a pipelined batch of TiKV commands in ONE
/// `BatchCommandsRequest` TCP write, distinguishing pre-send connect failures
/// from post-send I/O errors.
#[allow(dead_code)]
pub(crate) fn call_direct_batch_tracked(
    identity: &Arc<ConnectionInfo>,
    max_decode: usize,
    cmds: Vec<tikvpb::batch_commands_request::request::Cmd>,
    timeout: Duration,
) -> std::result::Result<
    (
        Vec<tikvpb::batch_commands_response::response::Cmd>,
        Option<kvrpcpb::HealthFeedback>,
    ),
    DirectCallError,
> {
    with_direct_batch_client(identity, max_decode, |client| {
        client.call_batch_tracked(cmds, timeout)
    })
}

/// Sends a 1-timestamp PD `TsoRequest` onto the connection thread's dedicated
/// cleartext HTTP/2 PD socket without blocking for PD's reply.
pub(crate) fn try_direct_tso_send(target: &DirectTsoTarget) -> Option<DirectTsoPending> {
    if !in_serve() {
        return None;
    }
    let (seq, cross_thread_abandoned) = CONNECTION
        .try_with(|state| {
            let mut slot = state.direct_tso.try_borrow_mut().ok()?;
            let need_connect = match slot.as_ref() {
                Some(c) => {
                    c.is_closed()
                        || c.address() != target.address
                        || c.cluster_id() != target.cluster_id
                }
                None => true,
            };
            if need_connect {
                *slot = None;
                let client = DirectTsoClient::connect(
                    &target.address,
                    target.cluster_id,
                    DIRECT_TSO_DIAL_TIMEOUT,
                )
                .ok()?;
                *slot = Some(client);
            }
            let client = slot.as_mut()?;
            match client.send_request(target.timeout) {
                Ok(seq) => Some((seq, client.cross_thread_abandoned())),
                Err(_) => {
                    *slot = None;
                    None
                }
            }
        })
        .ok()
        .flatten()?;
    Some(DirectTsoPending {
        seq,
        thread_id: std::thread::current().id(),
        address: target.address.clone(),
        cluster_id: target.cluster_id,
        timeout: target.timeout,
        cross_thread_abandoned,
        consumed: false,
    })
}

/// Receives the timestamp for a previously pipelined [`DirectTsoPending`].
pub(crate) fn try_direct_tso_recv(pending: &mut DirectTsoPending) -> Option<pdpb::Timestamp> {
    if pending.consumed || std::thread::current().id() != pending.thread_id {
        return None;
    }
    pending.consumed = true;
    CONNECTION
        .try_with(|state| {
            let mut slot = state.direct_tso.try_borrow_mut().ok()?;
            let client = slot.as_mut()?;
            if client.is_closed()
                || client.address() != pending.address
                || client.cluster_id() != pending.cluster_id
            {
                *slot = None;
                return None;
            }
            match client.recv_for_seq(pending.seq, pending.timeout) {
                Ok(ts) => Some(ts),
                Err(_) => {
                    *slot = None;
                    None
                }
            }
        })
        .ok()
        .flatten()
}

/// Synchronous single-call PD TSO fetch on the current connection thread.
pub(crate) fn try_direct_tso_sync(target: &DirectTsoTarget) -> Option<pdpb::Timestamp> {
    let mut pending = try_direct_tso_send(target)?;
    try_direct_tso_recv(&mut pending)
}

// Enter the owner only while polling. An enter guard across a suspension
// would also redirect unrelated tasks serviced by the same OS thread.
async fn on_runtime<F: Future>(handle: &Handle, future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    poll_fn(|cx| {
        let _entered = handle.enter();
        future.as_mut().poll(cx)
    })
    .await
}

fn is_connection_batch_request(request: &dyn Request) -> bool {
    let any = request.as_any();
    any.is::<kvrpcpb::GetRequest>()
        || any.is::<kvrpcpb::BatchGetRequest>()
        || any.is::<kvrpcpb::ScanRequest>()
        || any.is::<kvrpcpb::PessimisticLockRequest>()
        || any.is::<kvrpcpb::PessimisticRollbackRequest>()
        || any.is::<kvrpcpb::PrewriteRequest>()
        || any.is::<kvrpcpb::CommitRequest>()
        || any.is::<kvrpcpb::BatchRollbackRequest>()
        || any.is::<crate::proto::coprocessor::Request>()
}

/// Synchronous direct HTTP/2 dispatch for `KvRpcClient::dispatch` when running
/// inside `connection_thread::serve` against a cleartext TiKV store.
///
/// Honors failpoints, `STORE_LIMIT`, active trace spans, custom gRPC metadata
/// injectors, and forwarding headers (P1-5 fix).
// Keep the optional transport's dial and batch futures off the ordinary
// dispatch future. Other statements and clients pay no extra heap allocation.
pub(super) fn dispatch_connection_read<'a>(
    shared: &'a KvRpcClient,
    request: &'a dyn Request,
    timeout: Option<Duration>,
    forwarded_host: &'a str,
) -> Option<BoxFuture<'a, Result<Box<dyn Any>>>> {
    let reactor = read_reactor()?;
    if !is_connection_batch_request(request) {
        return None;
    }
    let connector = shared.read_connector.as_deref()?;
    let identity = shared.connection.load_full()?;
    let timeout = timeout.unwrap_or(shared.timeout);
    let cached = CONNECTION.with(|state| {
        let pool = state.pool.borrow();
        let (owner, client) = pool.as_ref()?;
        (Arc::ptr_eq(&identity, owner) && !client.is_idle()).then(|| Arc::clone(client))
    });
    // `transport()` already spawned the connection-local tonic/h2 driver and
    // batch worker onto `reactor`. Running `dispatch_uncollapsed()` outside
    // `on_runtime(&reactor, ...)` keeps its per-RPC `timeout_at` timer on the
    // shared runtime wheel instead of the idle-only local wheel, avoiding
    // spurious same-thread `unpark()` (`write(eventfd)` + immediate
    // `epoll_wait` wake) on every RPC.
    if let Some(client) = cached {
        return Some(Box::pin(async move {
            client
                .dispatch_uncollapsed(request, Some(timeout), forwarded_host)
                .await
        }));
    }
    Some(Box::pin(async move {
        let (client, remaining) = on_runtime(&reactor, async {
            transport(shared, connector, &identity, timeout).await
        })
        .await?;
        client
            .dispatch_uncollapsed(request, Some(remaining), forwarded_host)
            .await
    }))
}

async fn transport(
    shared: &KvRpcClient,
    connector: &TikvConnect,
    identity: &Arc<ConnectionInfo>,
    timeout: Duration,
) -> Result<(Arc<KvRpcClient>, Duration)> {
    let cached = CONNECTION.with(|state| {
        let pool = state.pool.borrow();
        let (owner, client) = pool.as_ref()?;
        (Arc::ptr_eq(identity, owner) && !client.is_idle()).then(|| Arc::clone(client))
    });
    if let Some(client) = cached {
        return Ok((client, timeout));
    }
    let started = Instant::now();
    let mut client = tokio::time::timeout(
        timeout,
        connector.connect_channels_with_count(&identity.address, 1),
    )
    .await
        .map_err(|_| {
            shared.wrap_connection_error(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                "connection-local read transport dial timed out",
            )))
        })?
        .map_err(|error| shared.wrap_connection_error(error))?;
    client.event_listener = Arc::clone(&shared.event_listener);
    client.store_metrics = Arc::clone(&shared.store_metrics);
    // A shared pool's invalidation applies to its private transport too. An
    // idle private batch worker must only retire this connection's own pool.
    client.connection.store(Some(Arc::new(ConnectionInfo {
        address: identity.address.clone(),
        version: identity.version,
        closed: Arc::clone(&identity.closed),
        idle: AtomicBool::new(false),
    })));
    let mut local_batch_config = connector.batch_config.clone();
    // A connection-local worker serves one SQL connection on its current-thread
    // reactor. Immediate `drain_ready()` already batches simultaneous multi-shard
    // RPCs; disabling timed extra-fetch avoids Tokio's 1ms timer-wheel stalls.
    local_batch_config.batch_policy = crate::config::BATCH_POLICY_BASIC.to_owned();
    local_batch_config.max_batch_wait_time = Duration::ZERO;
    let client = Arc::new(client.with_batch_worker(&local_batch_config));
    CONNECTION.with(|state| {
        state
            .pool
            .replace(Some((Arc::clone(identity), Arc::clone(&client))))
    });
    Ok((client, timeout.saturating_sub(started.elapsed())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn point_transport_tasks_run_on_the_connection_thread_and_metadata_tasks_on_the_store() {
        let shared = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let caller = thread::current().id();
        let pending = try_block_on(shared.handle(), async { 7 }).err().unwrap();
        assert_eq!(shared.block_on(pending), 7);
        serve(|| {
            for _ in 0..2 {
                let (metadata, transport) = try_block_on(shared.handle(), async {
                    let metadata = tokio::spawn(async { thread::current().id() })
                        .await
                        .unwrap();
                    let reactor = read_reactor().unwrap();
                    let transport = on_runtime(&reactor, async {
                        tokio::spawn(async { thread::current().id() })
                            .await
                            .unwrap()
                    })
                    .await;
                    (metadata, transport)
                })
                .ok()
                .unwrap();
                assert_ne!(metadata, caller);
                assert_eq!(transport, caller);
            }
        });
        assert!(read_reactor().is_none());
        assert!(try_block_on(shared.handle(), async {}).is_err());
    }
    #[test]
    fn point_get_and_coprocessor_receive_batch_responses_on_the_connection_thread() {
        use crate::proto::{kvrpcpb, tikvpb};
        use crate::store::{ClientEventListener, KvConnect};
        use std::sync::Mutex;

        #[derive(Default)]
        struct ReceiverThreads(Mutex<Vec<thread::ThreadId>>);
        impl ClientEventListener for ReceiverThreads {
            fn on_health_feedback(&self, _: &kvrpcpb::HealthFeedback) {
                self.0.lock().unwrap().push(thread::current().id());
            }
        }

        let shared = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut server, _) = shared
            .block_on(crate::store::mockserver::start_mock_tikv_service())
            .unwrap();
        server.set_batch_commands_handler(Some(Arc::new(|request| {
            Ok(tikvpb::BatchCommandsResponse {
                request_ids: request.request_ids,
                responses: request
                    .requests
                    .iter()
                    .map(|req| {
                        use tikvpb::batch_commands_request::request::Cmd as In;
                        use tikvpb::batch_commands_response::response::Cmd as Out;
                        let response = match req.cmd.as_ref().unwrap() {
                            In::Get(_) => Out::Get(kvrpcpb::GetResponse {
                                value: b"point-row".to_vec(),
                                ..Default::default()
                            }),
                            In::Coprocessor(_) => {
                                Out::Coprocessor(crate::proto::coprocessor::Response {
                                    data: b"cop-rows".to_vec().into(),
                                    ..Default::default()
                                })
                            }
                            _ => panic!("unexpected request"),
                        };
                        tikvpb::batch_commands_response::Response {
                            cmd: Some(response),
                        }
                    })
                    .collect(),
                health_feedback: Some(kvrpcpb::HealthFeedback::default()),
                ..Default::default()
            })
        })));
        let addr = server.addr().unwrap().to_string();
        let connector = TikvConnect::new(Arc::default(), Duration::from_secs(4), 1024 * 1024);
        let client = shared
            .block_on(connector.connect(&addr))
            .unwrap()
            .with_connection_info(addr, 1);
        let threads = Arc::new(ReceiverThreads::default());
        client.set_event_listener(threads.clone());
        let request = kvrpcpb::GetRequest::default();
        let get = || async {
            let response = client
                .dispatch(&request)
                .await
                .unwrap()
                .downcast::<kvrpcpb::GetResponse>()
                .unwrap();
            assert_eq!(response.value, b"point-row");
        };

        let cop = || async {
            let response = client
                .dispatch(&crate::proto::coprocessor::Request::default())
                .await
                .unwrap()
                .downcast::<crate::proto::coprocessor::Response>()
                .unwrap();
            assert_eq!(&response.data[..], b"cop-rows");
        };
        shared.block_on(get());
        shared.block_on(cop());
        let caller = thread::current().id();
        assert!(threads.0.lock().unwrap().iter().all(|id| *id != caller));
        serve(|| {
            for _ in 0..2 {
                try_block_on(shared.handle(), get()).ok().unwrap();
                try_block_on(shared.handle(), cop()).ok().unwrap();
            }
            assert!(CONNECTION.with(|state| state.has_transport()));
        });
        assert_eq!(threads.0.lock().unwrap()[2..], [caller; 4]);
        serve(|| assert!(CONNECTION.with(|state| !state.has_transport())));
        client.close();
        shared.block_on(server.stop()).unwrap();
    }

    #[test]
    fn try_block_on_rejects_current_thread_shared_runtime() {
        let current = Builder::new_current_thread().enable_all().build().unwrap();
        let multi = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        serve(|| {
            // Current-thread shared runtimes cannot drive timers/spawns entered
            // from `on_runtime`, so try_block_on must fall back cleanly.
            let returned = try_block_on(current.handle(), async {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                7u32
            });
            let fut = match returned {
                Ok(_) => panic!("try_block_on must not accept a CurrentThread handle"),
                Err(fut) => fut,
            };
            assert_eq!(current.block_on(fut), 7);

            // Multi-thread shared runtimes run in-place on the connection thread.
            let active = try_block_on(multi.handle(), async { is_active() })
                .ok()
                .unwrap();
            assert!(active);
        });
    }
}
