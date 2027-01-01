// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! pd-client `clients/tso/request.go`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::oneshot;

use crate::async_util::Cancellation;
use crate::proto::pdpb::Timestamp;
use crate::{Error, Result};

/// Lightweight cancellation flag polled by the TSO dispatcher without
/// allocating a `Notify` waiter list that is never awaited.
#[derive(Clone, Default)]
pub(crate) struct RequestCancel(Arc<AtomicBool>);

impl RequestCancel {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    pub(crate) fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Go `tso.Request`: the caller's result slot and its ctx (`requestCtx`,
/// whose client span the batch reports to).
pub(crate) struct Request {
    done: Option<oneshot::Sender<Result<Timestamp>>>,
    pub(crate) client_spans: Option<crate::trace::ClientSpanContext>,
    /// Go `requestCtx`: the caller stopped waiting.
    pub(crate) request_ctx: RequestCancel,
    /// Go `start`.
    #[cfg(test)]
    start: Instant,
}

/// Go `TSFuture`: the waiting half of a [`Request`].
pub(crate) struct TsFuture {
    receiver: oneshot::Receiver<Result<Timestamp>>,
    request_ctx: RequestCancel,
    start: Instant,
}

impl Request {
    /// Go `GetTSORequest`, without the pool.
    pub(crate) fn new() -> (Self, TsFuture) {
        let (done, receiver) = oneshot::channel();
        let start = Instant::now();
        let request_ctx = RequestCancel::default();
        (
            Self {
                done: Some(done),
                client_spans: crate::trace::current_client_span_context(),
                request_ctx: request_ctx.clone(),
                #[cfg(test)]
                start,
            },
            TsFuture {
                receiver,
                request_ctx,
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

#[cfg(not(test))]
struct TlsTsoHistograms {
    async_wait: prometheus::local::LocalHistogram,
    wait: prometheus::local::LocalHistogram,
    total: prometheus::local::LocalHistogram,
    pending: u32,
}

#[cfg(not(test))]
impl TlsTsoHistograms {
    fn new() -> Self {
        let metrics = crate::pd::metrics::global_metrics();
        Self {
            async_wait: metrics.cmd_duration_tso_async_wait.local(),
            wait: metrics.cmd_duration_tso_wait.local(),
            total: metrics.cmd_duration_tso.local(),
            pending: 0,
        }
    }

    #[inline]
    fn flush(&mut self) {
        self.async_wait.flush();
        self.wait.flush();
        self.total.flush();
        self.pending = 0;
    }

    #[inline]
    fn record_async_wait(&mut self, v: f64) {
        self.async_wait.observe(v);
        self.pending += 1;
        if self.pending >= 128 {
            self.flush();
        }
    }

    #[inline]
    fn record_ok(&mut self, wait_s: f64, total_s: f64) {
        self.wait.observe(wait_s);
        self.total.observe(total_s);
        self.pending += 1;
        if self.pending >= 128 {
            self.flush();
        }
    }
}

#[cfg(not(test))]
impl Drop for TlsTsoHistograms {
    fn drop(&mut self) {
        self.flush();
    }
}

#[cfg(not(test))]
thread_local! {
    static TLS_TSO_HISTOGRAMS: std::cell::RefCell<TlsTsoHistograms> =
        std::cell::RefCell::new(TlsTsoHistograms::new());
}

impl TsFuture {
    /// Go `Request.Wait` (`waitCtx(requestCtx)`). `client_ctx` is the TSO
    /// client's ctx (Go `clientCtx`); a result already delivered wins over a
    /// closed client.
    pub(crate) async fn wait(self, client_ctx: &Cancellation) -> Result<Timestamp> {
        let start = Instant::now();
        let async_wait_s = start.duration_since(self.start).as_secs_f64();
        #[cfg(not(test))]
        TLS_TSO_HISTOGRAMS.with(|h| h.borrow_mut().record_async_wait(async_wait_s));
        #[cfg(test)]
        crate::pd::metrics::global_metrics()
            .cmd_duration_tso_async_wait
            .observe(async_wait_s);
        let _cancel_on_drop = CancelOnDrop(self.request_ctx);
        // Production TsoDispatcher always fails/drops every queued or in-flight
        // Request's oneshot::Sender when client_ctx cancels, so checking the
        // atomic cancelled flag avoids locking the single global client_ctx
        // Notify Mutex 275k+/sec across all 40 worker threads.
        #[cfg(not(test))]
        let mut receiver = self.receiver;
        #[cfg(not(test))]
        let result = match receiver.try_recv() {
            Ok(res) => res,
            Err(oneshot::error::TryRecvError::Closed) => {
                if client_ctx.is_cancelled() {
                    return Err(Error::ContextCanceled);
                }
                Err(crate::pd::errs::ERR_CLOSING.error().with_stack().into())
            }
            Err(oneshot::error::TryRecvError::Empty) => {
                if client_ctx.is_cancelled() {
                    return Err(Error::ContextCanceled);
                }
                match receiver.await {
                    Ok(res) => res,
                    Err(_) => {
                        if client_ctx.is_cancelled() {
                            return Err(Error::ContextCanceled);
                        }
                        Err(crate::pd::errs::ERR_CLOSING.error().with_stack().into())
                    }
                }
            }
        };
        #[cfg(test)]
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
                let wait_s = now.duration_since(start).as_secs_f64();
                let total_s = now.duration_since(self.start).as_secs_f64();
                #[cfg(not(test))]
                TLS_TSO_HISTOGRAMS.with(|h| h.borrow_mut().record_ok(wait_s, total_s));
                #[cfg(test)]
                {
                    let metrics = crate::pd::metrics::global_metrics();
                    metrics.cmd_duration_tso_wait.observe(wait_s);
                    metrics.cmd_duration_tso.observe(total_s);
                }
            }
            Err(_) => {
                let metrics = crate::pd::metrics::global_metrics();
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
struct CancelOnDrop(RequestCancel);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ts_future_wait_honors_client_ctx_cancellation_and_marks_drop() {
        let (request, future) = Request::new();
        let client_ctx = Cancellation::default();
        assert!(!request.request_ctx.is_cancelled());
        client_ctx.cancel();
        let err = future.wait(&client_ctx).await.unwrap_err();
        assert!(matches!(err, Error::ContextCanceled));
        assert!(request.request_ctx.is_cancelled());
    }
}
