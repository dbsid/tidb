// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! pd-client `clients/tso/dispatcher.go`: one dispatcher per TSO client
//! collects requests into batches, picks a stream from the connection-context
//! manager, starts the batch's deadline and hands it to the stream; the
//! stream's receive loop finishes the batch.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use tokio::sync::{mpsc, Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};

use super::request::Request;
use super::stream::{TsoRequestResult, TsoStream};
use super::{dup_error, ServiceDiscovery, DEFAULT_MAX_TSO_BATCH_SIZE, RETRY_INTERVAL};
use crate::async_util::Cancellation;
use crate::pd::batch::Controller;
use crate::pd::connectionctx::Manager;
use crate::pd::deadline::{DeadlineDone, Watcher};
use crate::pd::errs;
use crate::pd::opt::Options;
use crate::pd::tso_batch::TsoBatch;
use crate::proto::pdpb;
use crate::Error;

/// Go `tsoServiceProvider`, implemented by the TSO client.
#[async_trait]
pub(crate) trait TsoServiceProvider: Send + Sync {
    fn get_option(&self) -> &Options;
    /// Go `getOption().Timeout`.
    fn get_timeout(&self) -> Duration;
    fn get_service_discovery(&self) -> &Arc<dyn ServiceDiscovery>;
    fn get_connection_ctx_mgr(&self) -> &Manager<Arc<TsoStream>>;
    async fn update_connection_ctxs(&self, ctx: &Cancellation) -> bool;
}

/// Go `tsoInfo`.
#[derive(Clone, Debug)]
pub(crate) struct TsoInfo {
    pub(crate) tso_server: Arc<str>,
    req_keyspace_group_id: u32,
    resp_keyspace_group_id: u32,
    resp_received_at: Option<SystemTime>,
    pub(crate) physical: i64,
    pub(crate) logical: i64,
    source_stream_id: Arc<str>,
}

#[cfg(test)]
impl TsoInfo {
    pub(crate) fn for_test(physical: i64, logical: i64, resp_keyspace_group_id: u32) -> Self {
        Self {
            tso_server: Arc::from("test"),
            req_keyspace_group_id: resp_keyspace_group_id,
            resp_keyspace_group_id,
            resp_received_at: Some(SystemTime::now()),
            physical,
            logical,
            source_stream_id: Arc::from("test-1"),
        }
    }
}

/// Go `dispatcherCheckRPCConcurrencyInterval`.
pub(crate) const DISPATCHER_CHECK_RPC_CONCURRENCY_INTERVAL: Duration = Duration::from_secs(5);
/// Go `tokenChCapacity`.
pub(super) const TOKEN_CH_CAPACITY: usize = 64;

type BatchController = Controller<Request>;

/// Go `tsoDispatcher`.
struct FastDeadlineSlot {
    epoch: Instant,
    /// Monotonic deadline in nanoseconds since `epoch`, or 0 when disarmed.
    deadline_ns: AtomicU64,
    /// Number of pipelined in-flight TSO batches sharing this slot.
    inflight: AtomicUsize,
    /// Active connection to cancel on expiry; only updated when the connection changes.
    target: Mutex<Option<Arc<crate::pd::connectionctx::ConnectionCtx<Arc<TsoStream>>>>>,
}

impl FastDeadlineSlot {
    fn new(ctx: &Cancellation) -> Arc<Self> {
        let slot = Arc::new(Self {
            epoch: Instant::now(),
            deadline_ns: AtomicU64::new(0),
            inflight: AtomicUsize::new(0),
            target: Mutex::new(None),
        });
        let w = Arc::clone(&slot);
        let cancel = ctx.clone();
        drop(crate::pd::home::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = crate::go::transport::sleep(Duration::from_millis(100)) => {
                        let dl = w.deadline_ns.load(Ordering::Acquire);
                        if dl != 0 {
                            let now_ns = w.epoch.elapsed().as_nanos() as u64;
                            if now_ns >= dl
                                && w.deadline_ns
                                    .compare_exchange(dl, 0, Ordering::AcqRel, Ordering::Relaxed)
                                    .is_ok()
                            {
                                let target = w.target.lock().unwrap().clone();
                                if let Some(conn) = target {
                                    log::error!(source = "tso"; "[pd] the deadline is reached");
                                    conn.cancel();
                                }
                            }
                        }
                    }
                }
            }
            *w.target.lock().unwrap() = None;
        }));
        slot
    }

    #[inline]
    fn arm(
        &self,
        conn: &Arc<crate::pd::connectionctx::ConnectionCtx<Arc<TsoStream>>>,
        timeout: Duration,
        last_conn_ptr: &mut usize,
    ) {
        let ptr = Arc::as_ptr(conn) as usize;
        if *last_conn_ptr != ptr {
            *self.target.lock().unwrap() = Some(Arc::clone(conn));
            *last_conn_ptr = ptr;
        }
        let prev = self.inflight.fetch_add(1, Ordering::AcqRel);
        if prev == 0 {
            let dl = (self.epoch.elapsed() + timeout).as_nanos().max(1) as u64;
            self.deadline_ns.store(dl, Ordering::Release);
        }
    }

    #[inline]
    fn disarm(&self, timeout: Duration) {
        let prev = self.inflight.fetch_sub(1, Ordering::AcqRel);
        if prev <= 1 {
            self.deadline_ns.store(0, Ordering::Release);
        } else {
            let dl = (self.epoch.elapsed() + timeout).as_nanos().max(1) as u64;
            self.deadline_ns.store(dl, Ordering::Release);
        }
    }
}

enum BatchDeadline {
    Watcher(Option<DeadlineDone>),
    Fast(Option<Arc<FastDeadlineSlot>>, Duration),
}

impl BatchDeadline {
    #[inline]
    fn complete(mut self) {
        match &mut self {
            Self::Watcher(done) => {
                if let Some(d) = done.take() {
                    d.complete();
                }
            }
            Self::Fast(slot, timeout) => {
                if let Some(s) = slot.take() {
                    s.disarm(*timeout);
                }
            }
        }
    }
}

impl Drop for BatchDeadline {
    fn drop(&mut self) {
        match self {
            Self::Watcher(done) => {
                if let Some(d) = done.take() {
                    d.complete();
                }
            }
            Self::Fast(slot, timeout) => {
                if let Some(s) = slot.take() {
                    s.disarm(*timeout);
                }
            }
        }
    }
}

pub(crate) struct TsoDispatcher {
    ctx: Cancellation,
    provider: Arc<dyn TsoServiceProvider>,
    request_tx: mpsc::Sender<Request>,
    request_rx: AsyncMutex<mpsc::Receiver<Request>>,
    deadline_watcher: Watcher,
    fast_deadline: Arc<FastDeadlineSlot>,
    latest_tso_info: Mutex<Option<TsoInfo>>,
    /// Go `batchBufferPool`.
    batch_buffer_pool: Mutex<Vec<BatchController>>,
    /// Go `tokenCh`: a token must be held while an RPC is in flight.
    tokens: Arc<Semaphore>,
    concurrency: AsyncMutex<RpcConcurrency>,
}

/// Go `tsoDispatcher`'s `lastCheckConcurrencyTime`, `tokenCount` and
/// `rpcConcurrency`, which only the dispatcher loop touches.
pub(crate) struct RpcConcurrency {
    pub(crate) last_check_concurrency_time: Option<Instant>,
    pub(crate) token_count: usize,
    pub(crate) rpc_concurrency: isize,
}

fn new_batch_controller() -> BatchController {
    Controller::new(
        DEFAULT_MAX_TSO_BATCH_SIZE * 2,
        Some(Box::new(|index, request, error| {
            tso_request_finisher(0, 0, None)(index, request, error)
        })),
        Some(crate::stats::pd_tso_best_batch_size_observer()),
    )
}

/// Go `tsoRequestFinisher(physical, firstLogical, streamID)`.
fn tso_request_finisher(
    physical: i64,
    first_logical: i64,
    suffix_bits: Option<u32>,
) -> impl FnMut(usize, Request, Option<&Error>) + Send {
    move |index, mut request, error| {
        let result = match error {
            Some(error) => Err(dup_error(error)),
            None => Ok(pdpb::Timestamp {
                physical,
                logical: first_logical + index as i64,
                suffix_bits: suffix_bits.unwrap_or_default(),
            }),
        };
        request.try_done(result);
    }
}

impl TsoDispatcher {
    /// Go `newTSODispatcher`.
    pub(crate) fn new(ctx: &Cancellation, provider: Arc<dyn TsoServiceProvider>) -> Arc<Self> {
        let ctx = ctx.child();
        let (request_tx, request_rx) = mpsc::channel(DEFAULT_MAX_TSO_BATCH_SIZE * 2);
        let fast_deadline = FastDeadlineSlot::new(&ctx);
        Arc::new(Self {
            deadline_watcher: Watcher::new(&ctx, TOKEN_CH_CAPACITY, "tso"),
            fast_deadline,
            ctx,
            provider,
            request_tx,
            request_rx: AsyncMutex::new(request_rx),
            latest_tso_info: Mutex::new(None),
            batch_buffer_pool: Mutex::new(Vec::new()),
            tokens: Arc::new(Semaphore::new(0)),
            concurrency: AsyncMutex::new(RpcConcurrency {
                last_check_concurrency_time: None,
                token_count: 0,
                rpc_concurrency: 0,
            }),
        })
    }

    /// Go `revokePendingRequests`.
    fn revoke_pending_requests(request_rx: &mut mpsc::Receiver<Request>, error: &Error) {
        while let Ok(mut request) = request_rx.try_recv() {
            request.try_done(Err(dup_error(error)));
        }
    }

    /// Go `close`.
    pub(crate) async fn close(&self) {
        self.ctx.cancel();
        let error: Error = errs::ERR_CLOSING.error().with_stack().into();
        // The loop revokes on exit when it still holds the queue.
        if let Ok(mut request_rx) = self.request_rx.try_lock() {
            Self::revoke_pending_requests(&mut request_rx, &error);
        }
        self.deadline_watcher.close().await;
    }

    /// Go `push`.
    pub(crate) async fn push(&self, request: Request) -> std::result::Result<(), Request> {
        self.request_tx.send(request).await.map_err(|error| error.0)
    }

    fn get_batch_controller(&self) -> BatchController {
        self.batch_buffer_pool
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(new_batch_controller)
    }

    fn put_batch_controller(&self, controller: BatchController) {
        self.batch_buffer_pool.lock().unwrap().push(controller);
    }

    /// Go `handleDispatcher`.
    pub(crate) async fn handle_dispatcher(self: Arc<Self>) {
        let ctx = self.ctx.clone();
        let provider = Arc::clone(&self.provider);
        let option = provider.get_option();
        let svc_discovery = provider.get_service_discovery();
        let con_ctx_mgr = provider.get_connection_ctx_mgr();
        log::info!("[tso] tso dispatcher created");
        let mut request_rx = self.request_rx.lock().await;
        let mut tso_batch_controller: Option<BatchController> = None;
        let mut bo = crate::pd::backoff::Backoffer::new(
            super::UPDATE_MEMBER_BACKOFF_BASE_TIME.as_nanos() as i64,
            super::UPDATE_MEMBER_MAX_BACKOFF_TIME.as_nanos() as i64,
            super::UPDATE_MEMBER_TIMEOUT.as_nanos() as i64,
        );
        let mut stream: Option<Arc<crate::pd::connectionctx::ConnectionCtx<Arc<TsoStream>>>> = None;
        let mut local_last_concurrency_check: Option<Instant> = None;
        let mut local_rpc_concurrency: isize = 0;
        let mut last_deadline_conn_ptr: usize = 0;

        'tso_batch_loop: loop {
            if ctx.is_cancelled() {
                break;
            }
            let controller =
                tso_batch_controller.get_or_insert_with(|| self.get_batch_controller());
            let max_batch_wait_interval = option.get_max_tso_batch_wait_interval();
            let current_batch_start_time = Instant::now();
            let need_concurrency_check = (local_rpc_concurrency > 1
                && !max_batch_wait_interval.is_zero())
                || local_last_concurrency_check.is_none_or(|last| {
                    current_batch_start_time.duration_since(last)
                        >= DISPATCHER_CHECK_RPC_CONCURRENCY_INTERVAL
                });
            if need_concurrency_check {
                if self
                    .check_tso_rpc_concurrency(
                        &ctx,
                        max_batch_wait_interval,
                        current_batch_start_time,
                    )
                    .await
                    .is_err()
                {
                    log::info!(
                        error = "context canceled";
                        "[tso] stop checking tso rpc concurrency configurations due to context canceled"
                    );
                    break;
                }
                local_last_concurrency_check = Some(current_batch_start_time);
                local_rpc_concurrency = self.concurrency.lock().await.rpc_concurrency;
            }
            if crate::pd::home::raw_h2_tso_enabled()
                && local_rpc_concurrency <= 1
                && max_batch_wait_interval.is_zero()
                && !option.get_enable_tso_follower_proxy()
                && provider.get_timeout() >= Duration::from_millis(500)
                && controller.get_collected_request_count() == 0
            {
                if let Some(conn) = con_ctx_mgr.randomly_pick() {
                    if !conn.ctx.is_cancelled() && conn.stream.get_recv_error().is_none() {
                        if let Some((host, port, authority)) = conn.stream.raw_h2_target() {
                            let host = host.to_owned();
                            let authority = authority.to_owned();
                            match self
                                .run_raw_h2_fast_loop(
                                    &ctx,
                                    &mut *request_rx,
                                    &conn,
                                    &host,
                                    port,
                                    &authority,
                                )
                                .await
                            {
                                Ok(FastLoopExit::Shutdown) => break 'tso_batch_loop,
                                Ok(FastLoopExit::ConfigChanged) => {
                                    local_last_concurrency_check = None;
                                    continue 'tso_batch_loop;
                                }
                                Err(error) => {
                                    let exit = !self
                                        .handle_process_request_error(
                                            &ctx,
                                            &mut bo,
                                            &conn.stream_url,
                                            &error,
                                        )
                                        .await;
                                    stream = None;
                                    if exit {
                                        break 'tso_batch_loop;
                                    }
                                    continue 'tso_batch_loop;
                                }
                            }
                        }
                    }
                }
            }
            let permit = match controller
                .fetch_pending_requests(
                    &ctx,
                    &mut *request_rx,
                    Some(&self.tokens),
                    max_batch_wait_interval,
                )
                .await
            {
                Ok(permit) => permit,
                Err(Error::ContextCanceled) => {
                    log::info!(
                        "[tso] stop fetching the pending tso requests due to context canceled"
                    );
                    break;
                }
                Err(error) => {
                    log::error!(
                        error:% = errs::client_get_tso(&error);
                        "[tso] fetch pending tso requests error"
                    );
                    break;
                }
            };
            controller.adjust_best_batch_size();
            let stream_loop_deadline = tokio::time::Instant::now() + provider.get_timeout();

            // Choose a stream to send the TSO gRPC request.
            let connection = 'stream_choosing_loop: loop {
                if let Some(connection) = con_ctx_mgr.randomly_pick() {
                    stream = Some(connection);
                }
                let Some(connection) = stream.clone() else {
                    log::info!("[tso] tso stream is not ready");
                    if provider.update_connection_ctxs(&ctx).await {
                        continue 'stream_choosing_loop;
                    }
                    tokio::select! {
                        _ = ctx.cancelled() => {
                            self.cancel_collected_requests(controller, permit, Error::ContextCanceled);
                            break 'tso_batch_loop;
                        }
                        _ = crate::go::transport::sleep_until(stream_loop_deadline) => {
                            let error = errs::client_create_tso_stream(errs::RETRY_TIMEOUT_ERR);
                            log::warn!(error:% = error; "[tso] create tso stream error");
                            svc_discovery.schedule_check_member_changed();
                            self.cancel_collected_requests(controller, permit, error.with_stack().into());
                            continue 'tso_batch_loop;
                        }
                        _ = crate::go::transport::sleep(RETRY_INTERVAL) => continue 'stream_choosing_loop,
                    }
                };
                if connection.ctx.is_cancelled() {
                    log::info!(
                        "stream-url" = connection.stream_url.as_str();
                        "[tso] tso stream is canceled"
                    );
                    con_ctx_mgr.release(&connection.stream_url);
                    stream = None;
                    continue;
                }
                // An error the stream met receiving asynchronously.
                if let Some(error) = connection.stream.get_recv_error() {
                    let exit = !self
                        .handle_process_request_error(&ctx, &mut bo, &connection.stream_url, &error)
                        .await;
                    stream = None;
                    if exit {
                        self.cancel_collected_requests(controller, permit, error);
                        break 'tso_batch_loop;
                    }
                    continue;
                }
                break connection;
            };

            // With concurrent RPCs, each batch collects for estimated RPC
            // latency / concurrency, counted from the start of collection.
            let rpc_concurrency = local_rpc_concurrency;
            if rpc_concurrency > 1 {
                let estimated_latency = connection.stream.estimated_rpc_latency();
                let goal_batch_time = estimated_latency / rpc_concurrency as u32;
                let remaining_batch_time =
                    goal_batch_time.saturating_sub(current_batch_start_time.elapsed());
                if !remaining_batch_time.is_zero() {
                    let timer = crate::go::transport::sleep(remaining_batch_time);
                    tokio::pin!(timer);
                    if let Err(error) = controller
                        .fetch_requests_with_timer(&ctx, &mut *request_rx, timer)
                        .await
                    {
                        log::info!(
                            error:% = error;
                            "[tso] stop fetching the pending tso requests due to context canceled"
                        );
                        self.cancel_collected_requests(controller, permit, error);
                        break 'tso_batch_loop;
                    }
                }
            }

            let timeout = provider.get_timeout();
            let done = if local_rpc_concurrency <= 1 && timeout >= Duration::from_millis(500) {
                self.fast_deadline
                    .arm(&connection, timeout, &mut last_deadline_conn_ptr);
                BatchDeadline::Fast(Some(Arc::clone(&self.fast_deadline)), timeout)
            } else {
                let deadline_target = Arc::clone(&connection);
                let Some(done) = self
                    .deadline_watcher
                    .start(&ctx, timeout, move || {
                        deadline_target.cancel()
                    })
                    .await
                else {
                    self.cancel_collected_requests(controller, permit, Error::ContextCanceled);
                    break;
                };
                BatchDeadline::Watcher(Some(done))
            };
            let controller = tso_batch_controller
                .take()
                .expect("a batch controller collected this batch");
            // processRequests guarantees the collected requests finish.
            if let Err(error) = self.process_requests(&connection.stream, controller, permit, done)
            {
                let exit = !self
                    .handle_process_request_error(&ctx, &mut bo, &connection.stream_url, &error)
                    .await;
                stream = None;
                if exit {
                    break;
                }
            }
        }

        // Go's deferred clean-up.
        log::info!("[tso] exit tso dispatcher");
        con_ctx_mgr.release_all();
        if let Some(mut controller) = tso_batch_controller.take() {
            if controller.get_collected_request_count() != 0 {
                controller.finish_collected_requests(None, Some(&Error::ContextCanceled));
            }
        }
        let error: Error = errs::ERR_CLOSING.error().with_stack().into();
        Self::revoke_pending_requests(&mut request_rx, &error);
    }

    /// Go `handleProcessRequestError`: true when the loop may continue.
    async fn handle_process_request_error(
        &self,
        ctx: &Cancellation,
        bo: &mut crate::pd::backoff::Backoffer,
        stream_url: &str,
        error: &Error,
    ) -> bool {
        log::error!(
            "stream-url" = stream_url,
            error:% = errs::client_get_tso(error);
            "[tso] getTS error after processing requests"
        );
        if ctx.is_cancelled() {
            return false;
        }
        let con_ctx_mgr = self.provider.get_connection_ctx_mgr();
        con_ctx_mgr.release(stream_url);
        let svc_discovery = Arc::clone(self.provider.get_service_discovery());
        let error_ref: &(dyn std::error::Error + 'static) = error;
        if errs::is_callee_mismatch(Some(error_ref)) {
            svc_discovery.remove_client_conn(stream_url);
        } else if errs::is_leader_change(Some(error_ref)) {
            let ctx_done = {
                let ctx = ctx.clone();
                async move {
                    ctx.cancelled().await;
                    Error::ContextCanceled
                }
            };
            if let Err(error) = bo
                .exec(ctx_done, || {
                    let svc_discovery = Arc::clone(&svc_discovery);
                    let ctx = ctx.clone();
                    // Closing the client must not wait on a membership check.
                    async move {
                        tokio::select! {
                            result = svc_discovery.check_member_changed() => result,
                            _ = ctx.cancelled() => Err(Error::ContextCanceled),
                        }
                    }
                })
                .await
            {
                log::error!(
                    error:% = error;
                    "[tso] check member changed error after the leader changed"
                );
            }
        } else {
            svc_discovery.schedule_check_member_changed();
        }
        !ctx.is_cancelled()
    }

    /// Go `processRequests`: after this call the batch's requests are
    /// finished, synchronously on error or by the stream's callback.
    fn process_requests(
        self: &Arc<Self>,
        stream: &Arc<TsoStream>,
        controller: BatchController,
        permit: Option<OwnedSemaphorePermit>,
        done: BatchDeadline,
    ) -> crate::Result<()> {
        // `pdclient.processRequests` spans under every traced request's ctx
        // span, finished when the batch has been handed over.
        let mut spans = Vec::new();
        controller.iter_collected_requests(|request| {
            if let Some(context) = &request.client_spans {
                spans.push(crate::trace::ClientSpan::start(
                    context,
                    std::borrow::Cow::Borrowed("pdclient.processRequests"),
                ));
            }
            true
        });
        let count = controller.get_collected_request_count() as i64;
        let svc_discovery = self.provider.get_service_discovery();
        let cluster_id = svc_discovery.get_cluster_id();
        let keyspace_id = svc_discovery.get_keyspace_id();
        let req_keyspace_group_id = svc_discovery.get_keyspace_group_id();
        let tso_info_before_req = self.latest_tso_info.lock().unwrap().clone();
        let batch_start_time = controller.get_extra_batching_start_time().map(Into::into);

        let dispatcher = Arc::clone(self);
        let callback_stream = Arc::clone(stream);
        let callback: super::stream::OnFinishedCallback = Box::new(
            move |result: TsoRequestResult, req_keyspace_group_id, error| {
                done.complete();
                let mut controller = controller;
                if let Some(error) = error {
                    dispatcher.cancel_collected_requests(&mut controller, permit, error);
                    dispatcher.put_batch_controller(controller);
                    return None;
                }
                let cur_tso_info = TsoInfo {
                    tso_server: callback_stream.server_url_arc(),
                    req_keyspace_group_id,
                    resp_keyspace_group_id: result.resp_keyspace_group_id,
                    resp_received_at: None,
                    physical: result.physical,
                    logical: result.logical,
                    source_stream_id: Arc::clone(&callback_stream.stream_id),
                };
                // `logical` is the batch's largest; the first is count - 1 below.
                let first_logical = result.logical - i64::from(result.count) + 1;
                let checked = check_batch(&result).and_then(|()| {
                    dispatcher.check_monotonicity(tso_info_before_req, cur_tso_info, first_logical)
                });
                match checked {
                    Ok(()) => {
                        // Release the concurrency token BEFORE yielding so the
                        // dispatcher submits the next batch onto the wire while
                        // callers of this batch are being woken up.
                        drop(permit);
                        let physical = result.physical;
                        let suffix_bits = result.suffix_bits;
                        Some(Box::new(move || {
                            controller.finish_collected_requests(
                                Some(&mut tso_request_finisher(
                                    physical,
                                    first_logical,
                                    Some(suffix_bits),
                                )),
                                None,
                            );
                            dispatcher.put_batch_controller(controller);
                        }) as super::stream::FinishClientsCallback)
                    }
                    Err(error) => {
                        dispatcher.cancel_collected_requests(&mut controller, permit, error);
                        dispatcher.put_batch_controller(controller);
                        None
                    }
                }
            },
        );
        let result = stream.process_requests(
            cluster_id,
            keyspace_id,
            req_keyspace_group_id,
            count,
            batch_start_time,
            callback,
        );
        drop(spans);
        match result {
            Ok(()) => Ok(()),
            Err((error, callback)) => {
                // Go closes `done` and cancels the batch synchronously.
                if let Some(finish) = callback(
                    TsoRequestResult::default(),
                    req_keyspace_group_id,
                    Some(dup_error(&error)),
                ) {
                    finish();
                }
                Err(error)
            }
        }
    }

    /// Go `cancelCollectedRequests`: return the token, then fail the batch.
    fn cancel_collected_requests(
        &self,
        controller: &mut BatchController,
        permit: Option<OwnedSemaphorePermit>,
        error: Error,
    ) {
        drop(permit);
        controller
            .finish_collected_requests(Some(&mut tso_request_finisher(0, 0, None)), Some(&error));
    }

    /// Go `doneCollectedRequests`: return the token, then finish the batch.
    #[allow(dead_code)]
    fn done_collected_requests(
        &self,
        controller: &mut BatchController,
        permit: Option<OwnedSemaphorePermit>,
        physical: i64,
        first_logical: i64,
        suffix_bits: u32,
    ) {
        drop(permit);
        controller.finish_collected_requests(
            Some(&mut tso_request_finisher(
                physical,
                first_logical,
                Some(suffix_bits),
            )),
            None,
        );
    }

    /// Go `checkMonotonicity`: the batch must start after the latest ts
    /// allocated before its request began; `latestTSOInfo` keeps the max.
    pub(crate) fn check_monotonicity(
        &self,
        last_tso_info: Option<TsoInfo>,
        cur_tso_info: TsoInfo,
        first_logical: i64,
    ) -> crate::Result<()> {
        let keyspace_id = self.provider.get_service_discovery().get_keyspace_id();
        if let Some(last) = &last_tso_info {
            if last.resp_keyspace_group_id != cur_tso_info.resp_keyspace_group_id {
                log::info!(
                    "old-group-id" = last.resp_keyspace_group_id,
                    "new-group-id" = cur_tso_info.resp_keyspace_group_id;
                    "[tso] keyspace group changed"
                );
            }
            if ts_less_equal(
                cur_tso_info.physical,
                first_logical,
                last.physical,
                last.logical,
            ) {
                // Go `log.Panic`s the process here. The batch fails instead:
                // its callers see the error and no fallen-back ts is handed out.
                log::error!(
                    keyspace = keyspace_id,
                    "last-ts":% = format!("({}, {})", last.physical, last.logical),
                    "cur-ts":% = format!("({}, {})", cur_tso_info.physical, first_logical),
                    "last-tso-server" = last.tso_server.as_ref(),
                    "cur-tso-server" = cur_tso_info.tso_server.as_ref(),
                    "last-keyspace-group-in-request" = last.req_keyspace_group_id,
                    "cur-keyspace-group-in-request" = cur_tso_info.req_keyspace_group_id,
                    "last-keyspace-group-in-response" = last.resp_keyspace_group_id,
                    "cur-keyspace-group-in-response" = cur_tso_info.resp_keyspace_group_id,
                    "last-response-received-at":% = crate::logutil::zap_time(last.resp_received_at.unwrap_or(SystemTime::UNIX_EPOCH)),
                    "cur-response-received-at":% = crate::logutil::zap_time(cur_tso_info.resp_received_at.unwrap_or_else(SystemTime::now)),
                    "last-stream-id" = last.source_stream_id.as_ref(),
                    "cur-stream-id" = cur_tso_info.source_stream_id.as_ref();
                    "[tso] timestamp fallback"
                );
                return Err(Error::StringError(format!(
                    "[tso] timestamp fallback: last-ts ({}, {}), cur-ts ({}, {})",
                    last.physical, last.logical, cur_tso_info.physical, first_logical
                )));
            }
        }
        let mut latest = self.latest_tso_info.lock().unwrap();
        let replace = latest.as_ref().is_none_or(|old| {
            !ts_less_equal(
                cur_tso_info.physical,
                cur_tso_info.logical,
                old.physical,
                old.logical,
            )
        });
        if replace {
            *latest = Some(cur_tso_info);
        }
        Ok(())
    }

    /// Go `checkTSORPCConcurrency`. Concurrent RPCs and either follower proxy
    /// or an extra batch wait aim at opposite goals, so either forces one.
    /// Rate-limited to one check per [`DISPATCHER_CHECK_RPC_CONCURRENCY_INTERVAL`],
    /// except that enabling a batch wait while concurrent takes effect at once.
    /// One token at concurrency 1, twice the concurrency above it.
    pub(crate) async fn check_tso_rpc_concurrency(
        &self,
        ctx: &Cancellation,
        max_batch_wait_interval: Duration,
        now: Instant,
    ) -> std::result::Result<(), Error> {
        let mut state = self.concurrency.lock().await;
        let immediately_update = state.rpc_concurrency > 1 && !max_batch_wait_interval.is_zero();
        if !immediately_update
            && state.last_check_concurrency_time.is_some_and(|last| {
                now.duration_since(last) < DISPATCHER_CHECK_RPC_CONCURRENCY_INTERVAL
            })
        {
            return Ok(());
        }
        state.last_check_concurrency_time = Some(now);
        let option = self.provider.get_option();
        let mut new_concurrency = option.get_tso_client_rpc_concurrency();
        if !max_batch_wait_interval.is_zero() || option.get_enable_tso_follower_proxy() {
            new_concurrency = 1;
        }
        // Go's int arithmetic carries a nonpositive option into the token
        // count and the dispatcher starves; a permit count is unsigned, so it
        // answers with Go's default of one ongoing request instead. Every
        // value TiDB publishes (1, 2 or 4) is unaffected.
        let new_token_count = if new_concurrency > 1 {
            new_concurrency as usize * 2
        } else {
            1
        };
        if new_concurrency == state.rpc_concurrency && new_token_count == state.token_count {
            return Ok(());
        }
        if new_concurrency != state.rpc_concurrency {
            log::info!(
                old = state.rpc_concurrency,
                new = new_concurrency;
                "[tso] switching tso rpc concurrency"
            );
        }
        state.rpc_concurrency = new_concurrency;
        if new_token_count > state.token_count {
            self.tokens.add_permits(new_token_count - state.token_count);
            state.token_count = new_token_count;
        } else {
            while state.token_count > new_token_count {
                tokio::select! {
                    acquired = Arc::clone(&self.tokens).acquire_owned() => match acquired {
                        Ok(permit) => permit.forget(),
                        Err(_) => return Err(Error::ContextCanceled),
                    },
                    _ = ctx.cancelled() => return Err(Error::ContextCanceled),
                }
                state.token_count -= 1;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn concurrency_for_test(&self) -> (isize, usize) {
        let state = self.concurrency.lock().await;
        (state.rpc_concurrency, state.token_count)
    }

    #[cfg(test)]
    pub(crate) fn latest_tso_info_for_test(&self) -> Option<TsoInfo> {
        self.latest_tso_info.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn pooled_controllers_for_test(&self) -> usize {
        self.batch_buffer_pool.lock().unwrap().len()
    }

    #[cfg(test)]
    pub(crate) fn pooled_requests_for_test(&self) -> usize {
        self.batch_buffer_pool
            .lock()
            .unwrap()
            .iter()
            .map(|controller| controller.get_collected_request_count())
            .sum()
    }

    #[cfg(test)]
    pub(crate) async fn hold_tokens_for_test(&self, count: u32) -> OwnedSemaphorePermit {
        Arc::clone(&self.tokens)
            .acquire_many_owned(count)
            .await
            .unwrap()
    }

    #[cfg(test)]
    pub(crate) fn available_tokens_for_test(&self) -> usize {
        self.tokens.available_permits()
    }
}


enum FastLoopExit {
    Shutdown,
    ConfigChanged,
}

struct FastInFlightBatch {
    reqs: Vec<Request>,
    start_time: Instant,
    req_kg_id: u32,
}

impl TsoDispatcher {
    /// Unified single-loop raw HTTP/2 `pdpb.PD/Tso` dispatcher for `DEFAULT` mode
    /// (`rpc_concurrency <= 1`, `max_batch_wait == 0`, no follower proxy).
    /// Eliminates `yield_now()` `epoll_wait(0)` overhead, `TsoDispatcher` <->
    /// `recv_loop` task switches, `Semaphore`, `BatchController` pool lock, and
    /// per-batch `Box` allocations while keeping 0% CPU when idle and strict
    /// real PD TSO monotonicity + timeout + eviction semantics.
    async fn run_raw_h2_fast_loop(
        self: &Arc<Self>,
        ctx: &Cancellation,
        request_rx: &mut mpsc::Receiver<Request>,
        connection: &Arc<crate::pd::connectionctx::ConnectionCtx<Arc<TsoStream>>>,
        host: &str,
        port: u16,
        authority: &str,
    ) -> std::result::Result<FastLoopExit, Error> {
        const FAST_PIPELINE_DEPTH: usize = 2;
        const FAST_POLL_SPIN_DUR: Duration = Duration::from_micros(100);
        const INLINE_WAKE_MAX_BATCH: usize = 16;

        let mut raw =
            super::raw_h2::RawH2Direct::connect(host, port, authority, ctx, &connection.ctx)
                .await?;
        let option = self.provider.get_option();
        let svc_discovery = self.provider.get_service_discovery();
        let cluster_id = svc_discovery.get_cluster_id();
        let metrics = crate::pd::metrics::global_metrics();
        let local_request_duration_tso = metrics.request_duration_tso.local();
        let local_tso_batch_size = metrics.tso_batch_size.local();
        let mut local_metric_ticks: u32 = 0;

        let mut last_ts: Option<(i64, i64, u32)> = self
            .latest_tso_info
            .lock()
            .unwrap()
            .as_ref()
            .map(|i| (i.physical, i.logical, i.resp_keyspace_group_id));

        let mut in_flight: std::collections::VecDeque<FastInFlightBatch> =
            std::collections::VecDeque::with_capacity(FAST_PIPELINE_DEPTH + 1);
        let mut free_vecs: Vec<Vec<Request>> = (0..4).map(|_| Vec::with_capacity(64)).collect();
        let mut timeout = self.provider.get_timeout();
        let mut last_config_check = Instant::now();
        let mut config_changed = false;
        let has_wake_workers = crate::pd::home::has_wake_workers();

        let send_one_batch = |raw: &mut super::raw_h2::RawH2Direct,
                              request_rx: &mut mpsc::Receiver<Request>,
                              in_flight: &mut std::collections::VecDeque<FastInFlightBatch>,
                              free_vecs: &mut Vec<Vec<Request>>,
                              first_req: Option<Request>|
         -> std::result::Result<bool, Error> {
            let mut reqs = free_vecs.pop().unwrap_or_else(|| Vec::with_capacity(64));
            reqs.clear();
            if let Some(req) = first_req {
                if !req.request_ctx.is_cancelled() {
                    reqs.push(req);
                }
            }
            while reqs.len() < DEFAULT_MAX_TSO_BATCH_SIZE {
                match request_rx.try_recv() {
                    Ok(req) => {
                        if !req.request_ctx.is_cancelled() {
                            reqs.push(req);
                        }
                    }
                    Err(_) => break,
                }
            }
            if reqs.is_empty() {
                if free_vecs.len() < 4 {
                    free_vecs.push(reqs);
                }
                return Ok(false);
            }
            let count = reqs.len() as u32;
            let req_kg_id = svc_discovery.get_keyspace_group_id();
            let start_time = Instant::now();
            if let Err(_e) = raw.send_tso_request(cluster_id, count) {
                let err: Error = errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into();
                for mut req in reqs.drain(..) {
                    req.try_done(Err(dup_error(&err)));
                }
                if free_vecs.len() < 4 {
                    free_vecs.push(reqs);
                }
                return Err(err);
            }
            in_flight.push_back(FastInFlightBatch {
                reqs,
                start_time,
                req_kg_id,
            });
            Ok(true)
        };

        let loop_res: std::result::Result<FastLoopExit, Error> = 'fast: loop {
            if ctx.is_cancelled() {
                break 'fast Ok(FastLoopExit::Shutdown);
            }
            if connection.ctx.is_cancelled() {
                break 'fast Err(connection.stream.canceled_err());
            }
            if raw.has_pending_writes() {
                if raw.flush_writes().is_err() {
                    break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                }
            }

            // 1. Direct non-blocking OS read of any buffered socket data.
            match raw.try_read_os() {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(_) => {
                    break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                }
            }

            // 2. Decode & complete every buffered TsoResponse.
            loop {
                let result = match raw.pop_next_response() {
                    Ok(Some(r)) => r,
                    Ok(None) => break,
                    Err(e) => break 'fast Err(e),
                };
                let Some(mut batch) = in_flight.pop_front() else {
                    break 'fast Err(Error::StringError(
                        "tsoStream timing order broken".to_owned(),
                    ));
                };
                let latency = batch.start_time.elapsed();
                local_request_duration_tso.observe(latency.as_secs_f64());
                local_tso_batch_size.observe(f64::from(result.count));
                local_metric_ticks = local_metric_ticks.wrapping_add(1);
                if (local_metric_ticks & 63) == 0 {
                    local_request_duration_tso.flush();
                    local_tso_batch_size.flush();
                }

                if result.count as usize != batch.reqs.len() {
                    let err: Error = errs::ERR_TSO_LENGTH.error().with_stack().into();
                    for mut req in batch.reqs.drain(..) {
                        req.try_done(Err(dup_error(&err)));
                    }
                    break 'fast Err(err);
                }
                if let Err(err) = check_batch(&result) {
                    for mut req in batch.reqs.drain(..) {
                        req.try_done(Err(dup_error(&err)));
                    }
                    break 'fast Err(err);
                }
                let first_logical = result.logical - i64::from(result.count) + 1;
                if let Some((prev_p, prev_l, prev_kg)) = last_ts {
                    if prev_kg != result.resp_keyspace_group_id {
                        log::info!(
                            "old-group-id" = prev_kg,
                            "new-group-id" = result.resp_keyspace_group_id;
                            "[tso] keyspace group changed"
                        );
                    }
                    if ts_less_equal(result.physical, first_logical, prev_p, prev_l) {
                        log::error!(
                            "last-ts":% = format!("({prev_p}, {prev_l})"),
                            "cur-ts":% = format!("({}, {first_logical})", result.physical),
                            "cur-tso-server" = connection.stream.server_url_arc().as_ref(),
                            "cur-stream-id" = connection.stream.stream_id.as_ref();
                            "[tso] timestamp fallback"
                        );
                        let err = Error::StringError(format!(
                            "[tso] timestamp fallback: last-ts ({prev_p}, {prev_l}), cur-ts ({}, {first_logical})",
                            result.physical
                        ));
                        for mut req in batch.reqs.drain(..) {
                            req.try_done(Err(dup_error(&err)));
                        }
                        break 'fast Err(err);
                    }
                }
                last_ts = Some((
                    result.physical,
                    result.logical,
                    result.resp_keyspace_group_id,
                ));

                // Live runtime option check (3 relaxed atomic loads) plus periodic
                // timeout refresh every 500ms.
                if option.get_tso_client_rpc_concurrency() > 1
                    || !option.get_max_tso_batch_wait_interval().is_zero()
                    || option.get_enable_tso_follower_proxy()
                {
                    config_changed = true;
                } else if (local_metric_ticks & 255) == 0
                    && last_config_check.elapsed() >= Duration::from_millis(500)
                {
                    last_config_check = Instant::now();
                    timeout = self.provider.get_timeout();
                    if timeout < Duration::from_millis(500) {
                        config_changed = true;
                    }
                }

                // 2a. Pipeline NEXT batch onto the wire BEFORE waking callers of
                //     this batch so PD runs in parallel with client wakeups!
                if !config_changed && in_flight.len() < FAST_PIPELINE_DEPTH {
                    if let Err(err) = send_one_batch(
                        &mut raw,
                        request_rx,
                        &mut in_flight,
                        &mut free_vecs,
                        None,
                    ) {
                        // Still deliver this already-verified batch to its callers!
                        for (idx, mut req) in batch.reqs.drain(..).enumerate() {
                            req.try_done(Ok(pdpb::Timestamp {
                                physical: result.physical,
                                logical: first_logical + idx as i64,
                                suffix_bits: result.suffix_bits,
                            }));
                        }
                        break 'fast Err(err);
                    }
                }

                // 2b. Wake callers: inline for small batches (<=16, zero cross-core
                //     hop, zero alloc), zero-Box offload to tso-wake-0 for large
                //     batches (>16, e.g. 560k QPS point_select).
                if batch.reqs.len() <= INLINE_WAKE_MAX_BATCH || !has_wake_workers {
                    let physical = result.physical;
                    let suffix_bits = result.suffix_bits;
                    for (idx, mut req) in batch.reqs.drain(..).enumerate() {
                        req.try_done(Ok(pdpb::Timestamp {
                            physical,
                            logical: first_logical + idx as i64,
                            suffix_bits,
                        }));
                    }
                    if free_vecs.len() < 4 {
                        free_vecs.push(batch.reqs);
                    }
                } else {
                    crate::pd::home::dispatch_tso_wake_batch(
                        batch.reqs,
                        result.physical,
                        first_logical,
                        result.suffix_bits,
                    );
                }
                let _ = batch.req_kg_id;
            }

            if config_changed && in_flight.is_empty() {
                break 'fast Ok(FastLoopExit::ConfigChanged);
            }

            // 3. Fill pipeline if requests are queued.
            if !config_changed && in_flight.len() < FAST_PIPELINE_DEPTH {
                match send_one_batch(
                    &mut raw,
                    request_rx,
                    &mut in_flight,
                    &mut free_vecs,
                    None,
                ) {
                    Ok(true) => {}
                    Ok(false) => {}
                    Err(e) => break 'fast Err(e),
                }
            }

            // 4. IDLE: zero spinning, arm EPOLLET cleanly and park in epoll (0.0000 cores!).
            if in_flight.is_empty() {
                match raw.prepare_park_read() {
                    Ok(_) => continue 'fast,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(_) => {
                        break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                    }
                }
                if raw.has_pending_writes() {
                    match raw.prepare_park_write() {
                        Ok(_) => {}
                        Err(_) => {
                            break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                        }
                    }
                }
                if raw.has_pending_writes() {
                    tokio::select! {
                        biased;
                        _ = ctx.cancelled() => break 'fast Ok(FastLoopExit::Shutdown),
                        _ = connection.ctx.cancelled() => break 'fast Err(connection.stream.canceled_err()),
                        res = raw.sock().writable() => {
                            if res.is_err() || raw.flush_writes().is_err() {
                                break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                            }
                        }
                        req = request_rx.recv() => match req {
                            Some(req) => {
                                if !req.request_ctx.is_cancelled() {
                                    if let Err(e) = send_one_batch(&mut raw, request_rx, &mut in_flight, &mut free_vecs, Some(req)) {
                                        break 'fast Err(e);
                                    }
                                }
                            }
                            None => break 'fast Ok(FastLoopExit::Shutdown),
                        },
                        res = raw.sock().readable() => {
                            if res.is_err() {
                                break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                            }
                        }
                    }
                } else {
                    tokio::select! {
                        biased;
                        _ = ctx.cancelled() => break 'fast Ok(FastLoopExit::Shutdown),
                        _ = connection.ctx.cancelled() => break 'fast Err(connection.stream.canceled_err()),
                        req = request_rx.recv() => match req {
                            Some(req) => {
                                if !req.request_ctx.is_cancelled() {
                                    if let Err(e) = send_one_batch(&mut raw, request_rx, &mut in_flight, &mut free_vecs, Some(req)) {
                                        break 'fast Err(e);
                                    }
                                }
                            }
                            None => break 'fast Ok(FastLoopExit::Shutdown),
                        },
                        res = raw.sock().readable() => {
                            if res.is_err() {
                                break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                            }
                        }
                    }
                }
                continue 'fast;
            }

            // 5. ACTIVE IN-FLIGHT RPC ON WIRE: enforce deadline, then brief 85us
            //    zero-syscall dual-poll (checking both socket reply AND new TSO
            //    requests when pipeline has a free slot) before parking in epoll.
            let oldest_start = in_flight.front().unwrap().start_time;
            if oldest_start.elapsed() >= timeout {
                log::error!(source = "tso"; "[pd] the deadline is reached");
                connection.cancel();
                break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
            }

            if !raw.has_pending_writes() {
                let spin_deadline = Instant::now() + FAST_POLL_SPIN_DUR;
                let mut got_socket = false;
                let mut got_req: Option<Request> = None;
                let mut read_err = false;
                let mut rx_closed = false;
                let can_send_more = !config_changed && in_flight.len() < FAST_PIPELINE_DEPTH;
                let mut poll_iter: u32 = 0;
                loop {
                    if can_send_more {
                        match request_rx.try_recv() {
                            Ok(req) => {
                                if !req.request_ctx.is_cancelled() {
                                    got_req = Some(req);
                                    break;
                                }
                            }
                            Err(mpsc::error::TryRecvError::Empty) => {}
                            Err(mpsc::error::TryRecvError::Disconnected) => {
                                rx_closed = true;
                                break;
                            }
                        }
                    }
                    // Probe direct OS read() every ~0.9us (8 x 2 pause on Cascade Lake)
                    // to catch PD loopback replies within <1us without kernel sk_lock contention.
                    if (poll_iter & 7) == 0 {
                        match raw.try_read_os() {
                            Ok(_) => {
                                got_socket = true;
                                break;
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                            Err(_) => {
                                read_err = true;
                                break;
                            }
                        }
                        if ctx.is_cancelled()
                            || connection.ctx.is_cancelled()
                            || Instant::now() >= spin_deadline
                        {
                            break;
                        }
                    }
                    poll_iter = poll_iter.wrapping_add(1);
                    for _ in 0..2 {
                        std::hint::spin_loop();
                    }
                }
                if read_err {
                    break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                }
                if rx_closed {
                    break 'fast Ok(FastLoopExit::Shutdown);
                }
                if let Some(req) = got_req {
                    if let Err(e) = send_one_batch(
                        &mut raw,
                        request_rx,
                        &mut in_flight,
                        &mut free_vecs,
                        Some(req),
                    ) {
                        break 'fast Err(e);
                    }
                    continue 'fast;
                }
                if got_socket {
                    continue 'fast;
                }
            }

            // 6. RTT exceeded 100us (or pending writes): arm EPOLLET cleanly and
            //    park in epoll with exact timeout enforcement.
            match raw.prepare_park_read() {
                Ok(_) => continue 'fast,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(_) => {
                    break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                }
            }
            if raw.has_pending_writes() {
                if raw.prepare_park_write().is_err() {
                    break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                }
            }
            let deadline_at =
                tokio::time::Instant::now() + timeout.saturating_sub(oldest_start.elapsed());
            let can_send_more = !config_changed && in_flight.len() < FAST_PIPELINE_DEPTH;
            if raw.has_pending_writes() {
                tokio::select! {
                    biased;
                    _ = ctx.cancelled() => break 'fast Ok(FastLoopExit::Shutdown),
                    _ = connection.ctx.cancelled() => break 'fast Err(connection.stream.canceled_err()),
                    res = raw.sock().readable() => {
                        if res.is_err() {
                            break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                        }
                    }
                    res = raw.sock().writable() => {
                        if res.is_err() || raw.flush_writes().is_err() {
                            break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                        }
                    }
                    req = request_rx.recv(), if can_send_more => match req {
                        Some(req) => {
                            if !req.request_ctx.is_cancelled() {
                                if let Err(e) = send_one_batch(&mut raw, request_rx, &mut in_flight, &mut free_vecs, Some(req)) {
                                    break 'fast Err(e);
                                }
                            }
                        }
                        None => break 'fast Ok(FastLoopExit::Shutdown),
                    },
                    _ = crate::go::transport::sleep_until(deadline_at) => {
                        log::error!(source = "tso"; "[pd] the deadline is reached");
                        connection.cancel();
                        break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = ctx.cancelled() => break 'fast Ok(FastLoopExit::Shutdown),
                    _ = connection.ctx.cancelled() => break 'fast Err(connection.stream.canceled_err()),
                    res = raw.sock().readable() => {
                        if res.is_err() {
                            break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                        }
                    }
                    req = request_rx.recv(), if can_send_more => match req {
                        Some(req) => {
                            if !req.request_ctx.is_cancelled() {
                                if let Err(e) = send_one_batch(&mut raw, request_rx, &mut in_flight, &mut free_vecs, Some(req)) {
                                    break 'fast Err(e);
                                }
                            }
                        }
                        None => break 'fast Ok(FastLoopExit::Shutdown),
                    },
                    _ = crate::go::transport::sleep_until(deadline_at) => {
                        log::error!(source = "tso"; "[pd] the deadline is reached");
                        connection.cancel();
                        break 'fast Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                    }
                }
            }
        };

        // Sync metrics, monotonicity floor, and fail any remaining in-flight batches.
        local_request_duration_tso.flush();
        local_tso_batch_size.flush();
        if let Some((physical, logical, kg_id)) = last_ts {
            let mut latest = self.latest_tso_info.lock().unwrap();
            let replace = latest
                .as_ref()
                .is_none_or(|old| !ts_less_equal(physical, logical, old.physical, old.logical));
            if replace {
                *latest = Some(TsoInfo {
                    tso_server: connection.stream.server_url_arc(),
                    req_keyspace_group_id: kg_id,
                    resp_keyspace_group_id: kg_id,
                    resp_received_at: None,
                    physical,
                    logical,
                    source_stream_id: Arc::clone(&connection.stream.stream_id),
                });
            }
        }
        if !in_flight.is_empty() {
            let fail_err: Error = match &loop_res {
                Err(e) => dup_error(e),
                Ok(_) => Error::ContextCanceled,
            };
            while let Some(mut batch) = in_flight.pop_front() {
                for mut req in batch.reqs.drain(..) {
                    req.try_done(Err(dup_error(&fail_err)));
                }
            }
        }
        loop_res
    }
}

/// Go `tsoutil.TSLessEqual`.
fn ts_less_equal(physical: i64, logical: i64, other_physical: i64, other_logical: i64) -> bool {
    physical < other_physical || (physical == other_physical && logical <= other_logical)
}

/// Rust additionally rejects a range that cannot compose into timestamps
/// before handing any of it out.
pub(super) fn check_batch(result: &TsoRequestResult) -> crate::Result<()> {
    let response = pdpb::TsoResponse {
        header: None,
        count: result.count,
        timestamp: Some(pdpb::Timestamp {
            physical: result.physical,
            logical: result.logical,
            suffix_bits: result.suffix_bits,
        }),
    };
    TsoBatch::from_response(&response, result.count)
        .map(|_| ())
        .map_err(|error| {
            if error.kind == "tso_count_mismatch" {
                Error::from(errs::ERR_TSO_LENGTH.error().with_stack())
            } else {
                Error::StringError(format!("{}: {}", error.kind, error.message))
            }
        })
}
