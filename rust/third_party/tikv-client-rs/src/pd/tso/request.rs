// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! pd-client `clients/tso/request.go`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::oneshot;

use crate::async_util::Cancellation;
use crate::proto::pdpb::Timestamp;
use crate::{Error, Result};

/// Go `tso.Request`: the caller's result slot and its ctx (`requestCtx`,
/// whose client span the batch reports to).
pub(crate) struct Request {
    done: Option<oneshot::Sender<Result<Timestamp>>>,
    pub(crate) client_spans: Option<crate::trace::ClientSpanContext>,
    /// Go `requestCtx`: the caller stopped waiting.
    pub(crate) request_cancelled: Arc<AtomicBool>,
    /// Go `start`.
    start: Instant,
}

/// Go `TSFuture`: the waiting half of a [`Request`].
pub(crate) struct TsFuture {
    receiver: oneshot::Receiver<Result<Timestamp>>,
    request_cancelled: Arc<AtomicBool>,
    start: Instant,
}

impl Request {
    /// Go `GetTSORequest`, without the pool.
    pub(crate) fn new() -> (Self, TsFuture) {
        let (done, receiver) = oneshot::channel();
        let start = Instant::now();
        let request_cancelled = Arc::new(AtomicBool::new(false));
        (
            Self {
                done: Some(done),
                client_spans: crate::trace::current_client_span_context(),
                request_cancelled: Arc::clone(&request_cancelled),
                start,
            },
            TsFuture {
                receiver,
                request_cancelled,
                start,
            },
        )
    }

    /// Go `TryDone`: a second result is dropped.
    pub(crate) fn try_done(&mut self, result: Result<Timestamp>) {
        if let Some(done) = self.done.take() {
            let _ = done.send(result);
        }
    }
}

impl TsFuture {
    /// Go `Request.Wait` (`waitCtx(requestCtx)`). `client_ctx` is the TSO
    /// client's ctx (Go `clientCtx`); a result already delivered wins over a
    /// closed client.
    #[cfg(test)]
    pub(crate) async fn wait(self, client_ctx: &Cancellation) -> Result<Timestamp> {
        let metrics = crate::pd::metrics::global_metrics();
        let start = Instant::now();
        metrics
            .cmd_duration_tso_async_wait
            .observe(start.duration_since(self.start).as_secs_f64());
        let _cancel_on_drop = CancelOnDrop(self.request_cancelled, true);
        let result = tokio::select! {
            biased;
            result = self.receiver => result.unwrap_or_else(|_| {
                Err(crate::pd::errs::ERR_CLOSING.error().with_stack().into())
            }),
            _ = client_ctx.cancelled() => return Err(Error::ContextCanceled),
        };
        let now = Instant::now();
        match &result {
            Ok(_) => {
                metrics
                    .cmd_duration_tso_wait
                    .observe(now.duration_since(start).as_secs_f64());
                metrics
                    .cmd_duration_tso
                    .observe(now.duration_since(self.start).as_secs_f64());
            }
            Err(_) => {
                metrics
                    .cmd_failed_duration_tso_wait
                    .observe(now.duration_since(start).as_secs_f64());
                metrics
                    .cmd_failed_duration_tso
                    .observe(now.duration_since(self.start).as_secs_f64());
            }
        }
        result
    }

    /// Lock-free wait for a request already owned by a live `TsoDispatcher`.
    /// When `client_ctx` is cancelled, `TsoDispatcher` resolves or closes every
    /// pending request's oneshot channel, avoiding global `Notify` mutex
    /// contention across concurrent TSO callers.
    pub(crate) async fn wait_dispatched(self, client_ctx: &Cancellation) -> Result<Timestamp> {
        let metrics = crate::pd::metrics::global_metrics();
        let start = Instant::now();
        metrics
            .cmd_duration_tso_async_wait
            .observe(start.duration_since(self.start).as_secs_f64());
        let mut cancel_on_drop = CancelOnDrop(self.request_cancelled, true);
        let result = match self.receiver.await {
            Ok(res) => res,
            Err(_) => {
                if client_ctx.is_cancelled() {
                    return Err(Error::ContextCanceled);
                }
                Err(crate::pd::errs::ERR_CLOSING.error().with_stack().into())
            }
        };
        cancel_on_drop.1 = false;
        let now = Instant::now();
        match &result {
            Ok(_) => {
                metrics
                    .cmd_duration_tso_wait
                    .observe(now.duration_since(start).as_secs_f64());
                metrics
                    .cmd_duration_tso
                    .observe(now.duration_since(self.start).as_secs_f64());
            }
            Err(_) => {
                metrics
                    .cmd_failed_duration_tso_wait
                    .observe(now.duration_since(start).as_secs_f64());
                metrics
                    .cmd_failed_duration_tso
                    .observe(now.duration_since(self.start).as_secs_f64());
            }
        }
        result
    }
}

/// A waiter that goes away is Go's cancelled `requestCtx`.
struct CancelOnDrop(Arc<AtomicBool>, bool);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.1 {
            self.0.store(true, Ordering::Release);
        }
    }
}
