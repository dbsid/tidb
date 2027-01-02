//! Where the PD client's own goroutines run.
//!
//! pd-client starts goroutines for its TSO dispatcher, its TSO streams'
//! receive loops and its gRPC connections, and Go's scheduler runs a woken
//! goroutine on the waker's P. A tokio task stays on the runtime it was
//! spawned on instead, so each hand-off between those tasks (a request to the
//! dispatcher, a batch to the connection, a response to the receive loop)
//! may park and unpark another thread of that runtime. The embedder can give
//! the PD client a home, an executor that runs them all on one thread with a
//! tokio runtime context: the client's goroutines then hand off within that
//! thread. Without a home they run on the caller's runtime.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::task::{Context, Poll};

use tokio::sync::{mpsc, oneshot};

/// A future the home runs to completion.
pub type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A deferred client-wakeup callback offloaded from the dedicated PD home.
pub(crate) type WakeJob = Box<dyn FnOnce() + Send + 'static>;

pub(crate) enum WakeTask {
    Closure(WakeJob),
    TsoBatch {
        reqs: Vec<crate::pd::tso::request::Request>,
        physical: i64,
        first_logical: i64,
        suffix_bits: u32,
    },
}

impl WakeTask {
    #[inline]
    fn run(self) {
        match self {
            WakeTask::Closure(job) => job(),
            WakeTask::TsoBatch {
                reqs,
                physical,
                first_logical,
                suffix_bits,
            } => {
                for (idx, mut req) in reqs.into_iter().enumerate() {
                    req.try_done(Ok(crate::proto::pdpb::Timestamp {
                        physical,
                        logical: first_logical + idx as i64,
                        suffix_bits,
                    }));
                }
            }
        }
    }
}

static HOME: OnceLock<fn(Job)> = OnceLock::new();
static WAKE_SHARDS: OnceLock<[mpsc::UnboundedSender<WakeTask>; 1]> = OnceLock::new();
static RAW_H2_TSO_ENABLED: AtomicBool = AtomicBool::new(false);

/// Opts into the zero-allocation raw HTTP/2 `pdpb.PD/Tso` fast path for plain
/// `http://` PD connections when a dedicated PD home executor is installed.
///
/// Disabled by default so standard `tikv-client` callers preserve Go
/// `client-go`'s shared-channel, dial-option, and single-in-flight RPC
/// semantics. Embedded single-node deployments (e.g. `tidb-one`) call this
/// alongside [`set_home`].
pub fn enable_raw_h2_tso() {
    RAW_H2_TSO_ENABLED.store(true, Ordering::Release);
}

#[inline]
pub(crate) fn raw_h2_tso_enabled() -> bool {
    RAW_H2_TSO_ENABLED.load(Ordering::Acquire) && WAKE_SHARDS.get().is_some()
}

/// Installs the executor that runs the PD client's goroutines; the first
/// installation wins. Install it before connecting to PD.
pub fn set_home(spawn: fn(Job)) {
    if HOME.set(spawn).is_ok() {
        // Spawn lightweight wakeup threads on the caller (main/shared) affinity
        // so the dedicated PD thread never spends CPU waking SQL callers via
        // futex/sched_wake between TSO batches.
        let _ = WAKE_SHARDS.get_or_init(|| {
            std::array::from_fn(|idx| {
                let (tx, mut rx) = mpsc::unbounded_channel::<WakeTask>();
                let _ = std::thread::Builder::new()
                    .name(format!("tso-wake-{idx}"))
                    .spawn(move || {
                        const SPIN_DUR: std::time::Duration = std::time::Duration::from_micros(65);
                        let mut active_spin = false;
                        loop {
                            let job = match rx.try_recv() {
                                Ok(j) => {
                                    active_spin = true;
                                    Some(j)
                                }
                                Err(mpsc::error::TryRecvError::Disconnected) => None,
                                Err(mpsc::error::TryRecvError::Empty) => {
                                    let mut found = None;
                                    if active_spin {
                                        let deadline = std::time::Instant::now() + SPIN_DUR;
                                        loop {
                                            for _ in 0..32 {
                                                match rx.try_recv() {
                                                    Ok(j) => {
                                                        found = Some(j);
                                                        break;
                                                    }
                                                    Err(mpsc::error::TryRecvError::Disconnected) => {
                                                        return;
                                                    }
                                                    Err(mpsc::error::TryRecvError::Empty) => {
                                                        std::hint::spin_loop();
                                                    }
                                                }
                                            }
                                            if found.is_some() || std::time::Instant::now() >= deadline {
                                                break;
                                            }
                                        }
                                        if found.is_none() {
                                            active_spin = false;
                                        }
                                    }
                                    match found {
                                        Some(j) => Some(j),
                                        None => {
                                            let j = rx.blocking_recv();
                                            if j.is_some() {
                                                active_spin = true;
                                            }
                                            j
                                        }
                                    }
                                }
                            };
                            match job {
                                Some(j) => j.run(),
                                None => break,
                            }
                        }
                    });
                tx
            })
        });
    }
}

#[inline]
pub(crate) fn has_wake_workers() -> bool {
    WAKE_SHARDS.get().is_some()
}

/// Runs a TSO batch wakeup callback on a shared-CPU wake worker when a
/// dedicated PD home is installed, or inline otherwise.
#[inline]
pub(crate) fn dispatch_wake(job: WakeJob) {
    if let Some(shards) = WAKE_SHARDS.get() {
        if let Err(err) = shards[0].send(WakeTask::Closure(job)) {
            err.0.run();
        }
    } else {
        job();
    }
}

/// Dispatches a TSO batch wakeup to `tso-wake-0` with zero `Box` closure allocation.
#[inline]
pub(crate) fn dispatch_tso_wake_batch(
    reqs: Vec<crate::pd::tso::request::Request>,
    physical: i64,
    first_logical: i64,
    suffix_bits: u32,
) {
    let task = WakeTask::TsoBatch {
        reqs,
        physical,
        first_logical,
        suffix_bits,
    };
    if let Some(shards) = WAKE_SHARDS.get() {
        if let Err(err) = shards[0].send(task) {
            err.0.run();
        }
    } else {
        task.run();
    }
}

/// A goroutine [`spawn`] started; awaiting it waits for its end, and it
/// runs on when dropped.
pub(crate) struct Task<T>(oneshot::Receiver<T>);

/// The goroutine ended without a value: it panicked or its executor shut
/// down.
#[derive(Debug)]
pub(crate) struct Abandoned;

impl<T> Future for Task<T> {
    type Output = Result<T, Abandoned>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map_err(|_| Abandoned)
    }
}

/// Go `go f()` for the PD client: on the home when there is one, else on
/// the current runtime.
pub(crate) fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (done, task) = oneshot::channel();
    let job = async move {
        let _ = done.send(future.await);
    };
    match HOME.get() {
        Some(home) => home(Box::pin(job)),
        None => drop(crate::go::spawn(job)),
    }
    Task(task)
}

/// The executor of the PD client's gRPC channels: their connection tasks
/// are PD client goroutines too.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Executor;

impl hyper::rt::Executor<Pin<Box<dyn Future<Output = ()> + Send>>> for Executor {
    fn execute(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
        drop(spawn(future));
    }
}
