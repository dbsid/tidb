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

//! Go `runtime/pprof`'s profiler labels (`pprof.Labels`, `WithLabels`,
//! `SetGoroutineLabels`) for threads.
//!
//! Go's CPU profiler copies the running goroutine's labels into each sample.
//! A pprof-rs sample carries its thread and time instead, so setting a
//! thread's labels appends to that thread's timeline, and the profile encoder
//! reads the labels a sample's thread held at the sample's time.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, SystemTime};

/// Go `pprof.LabelSet`: label keys and their values.
pub type LabelSet = Arc<BTreeMap<String, String>>;

/// How long a thread keeps a replaced label set: a profile window (one
/// second, Go `DefProfileDuration`) is encoded within this time of its
/// samples.
const TIMELINE_RETENTION: Duration = Duration::from_secs(10);

type Timeline = VecDeque<(SystemTime, Option<LabelSet>)>;
type ThreadTimeline = Arc<Mutex<Timeline>>;

thread_local! {
    static CURRENT: RefCell<Option<LabelSet>> = const { RefCell::new(None) };
    static THREAD_TIMELINE: RefCell<Option<ThreadTimeline>> = const { RefCell::new(None) };
}

static TIMELINES: LazyLock<Mutex<HashMap<u64, ThreadTimeline>>> = LazyLock::new(Mutex::default);

fn current_thread_timeline() -> ThreadTimeline {
    THREAD_TIMELINE.with(|slot| {
        if let Some(existing) = slot.borrow().as_ref() {
            return Arc::clone(existing);
        }
        let timeline = TIMELINES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(current_thread_id())
            .or_insert_with(|| Arc::new(Mutex::new(VecDeque::new())))
            .clone();
        *slot.borrow_mut() = Some(Arc::clone(&timeline));
        timeline
    })
}

/// The thread identity pprof-rs stores in each sample (`pthread_self`).
#[must_use]
pub fn current_thread_id() -> u64 {
    nix::sys::pthread::pthread_self() as u64
}

/// Go `pprof.WithLabels(ctx, pprof.Labels(pairs...))`: `parent`'s labels
/// with `pairs` added, a later key replacing an earlier one.
#[must_use]
pub fn with_labels(parent: Option<&LabelSet>, pairs: &[(&str, String)]) -> LabelSet {
    let mut labels = parent.map(|labels| (**labels).clone()).unwrap_or_default();
    for (key, value) in pairs {
        labels.insert((*key).to_owned(), value.clone());
    }
    Arc::new(labels)
}

/// Go `pprof.SetGoroutineLabels(ctx)`: the labels this thread's samples carry
/// from now on.
pub fn set_goroutine_labels(labels: Option<LabelSet>) {
    let unchanged_none = CURRENT.with(|current| {
        let mut slot = current.borrow_mut();
        if slot.is_none() && labels.is_none() {
            return true;
        }
        *slot = labels.clone();
        false
    });
    if unchanged_none {
        return;
    }
    let now = SystemTime::now();
    let shared = current_thread_timeline();
    let mut timeline = shared.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    timeline.push_back((now, labels));
    // Keep the newest replaced set an old sample may still need.
    while timeline.len() > 1 && timeline[1].0 + TIMELINE_RETENTION < now {
        timeline.pop_front();
    }
}

/// The labels this thread set last (Go `ctx`'s labels), which a thread doing
/// work for it carries over (Go goroutines inherit their creator's labels).
#[must_use]
pub fn goroutine_labels() -> Option<LabelSet> {
    CURRENT.with(|current| current.borrow().clone())
}

/// Go's `go f()`: a goroutine starts with its creator's labels. Wraps `f`
/// to run, on whatever thread runs it, with the calling thread's labels.
/// The running thread gets its own labels back when `f` ends, so a reused
/// thread does not carry them into its next task.
pub fn inherit<R>(f: impl FnOnce() -> R) -> impl FnOnce() -> R {
    let labels = goroutine_labels();
    move || {
        let running = goroutine_labels();
        if labels.is_none() && running.is_none() {
            return f();
        }
        let _restore = RestoreGoroutineLabels(running);
        set_goroutine_labels(labels);
        f()
    }
}

/// Gives the thread back the labels it held before an [`inherit`]ed task,
/// on return and on unwind.
struct RestoreGoroutineLabels(Option<LabelSet>);

impl Drop for RestoreGoroutineLabels {
    fn drop(&mut self) {
        set_goroutine_labels(self.0.take());
    }
}

/// Wraps `future` so each poll runs with `labels` and restores the polling
/// thread's own labels afterwards. Callers that spawn onto an executor can
/// check [`goroutine_labels`] first and spawn `future` directly when no labels
/// are active.
pub fn with_inherited_future<F: std::future::Future>(
    labels: LabelSet,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    let mut future = Box::pin(future);
    std::future::poll_fn(move |cx| {
        let _restore = RestoreGoroutineLabels(goroutine_labels());
        set_goroutine_labels(Some(Arc::clone(&labels)));
        future.as_mut().poll(cx)
    })
}

/// [`inherit`] for a task: each poll runs with the creating thread's labels
/// and gives the polling thread its own back after.
pub fn inherit_future<F: std::future::Future>(future: F) -> impl std::future::Future<Output = F::Output> {
    let labels = goroutine_labels();
    let mut future = Box::pin(future);
    std::future::poll_fn(move |cx| {
        let Some(labels) = &labels else {
            return future.as_mut().poll(cx);
        };
        let _restore = RestoreGoroutineLabels(goroutine_labels());
        set_goroutine_labels(Some(Arc::clone(labels)));
        future.as_mut().poll(cx)
    })
}

/// The threads whose labels carried `key = value` at some point of their
/// kept timeline: whose CPU a profile attributes to that label.
#[must_use]
pub fn threads_labelled(key: &str, value: &str) -> Vec<u64> {
    let entries: Vec<(u64, ThreadTimeline)> = {
        let timelines = TIMELINES.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        timelines.iter().map(|(&id, tl)| (id, Arc::clone(tl))).collect()
    };
    entries
        .into_iter()
        .filter(|(_, timeline)| {
            timeline
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .any(|(_, labels)| labels.as_ref().and_then(|labels| labels.get(key)).is_some_and(|v| v == value))
        })
        .map(|(thread_id, _)| thread_id)
        .collect()
}

/// The labels thread `thread_id` held at `at`.
#[must_use]
pub fn labels_at(thread_id: u64, at: SystemTime) -> Option<LabelSet> {
    let timeline = {
        let timelines = TIMELINES.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        timelines.get(&thread_id).cloned()?
    };
    let guard = timeline
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard
        .iter()
        .rev()
        .find(|(since, _)| *since <= at)
        .and_then(|(_, labels)| labels.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sample_reads_the_labels_its_thread_held_at_its_time() {
        let thread = current_thread_id();
        let before = SystemTime::now();
        let sql = with_labels(None, &[("sql_digest", "aa".to_owned())]);
        set_goroutine_labels(Some(Arc::clone(&sql)));
        let with_sql = SystemTime::now();
        let plan = with_labels(Some(&sql), &[("plan_digest", "bb".to_owned()), ("sql_digest", "cc".to_owned())]);
        std::thread::sleep(Duration::from_millis(2));
        set_goroutine_labels(Some(Arc::clone(&plan)));
        let with_plan = SystemTime::now();

        assert_eq!(labels_at(thread, before - Duration::from_secs(1)), None);
        assert_eq!(labels_at(thread, with_sql), Some(sql));
        assert_eq!(labels_at(thread, with_plan).unwrap()["sql_digest"], "cc");
        assert_eq!(labels_at(thread, with_plan).unwrap()["plan_digest"], "bb");
        assert_eq!(goroutine_labels(), Some(plan));
        assert_eq!(labels_at(thread + 1, with_plan), None);
    }

    /// Go goroutines inherit their creator's labels; so do a spawned
    /// thread's closure and a task's polls, which leave the polling thread's
    /// own labels in place afterwards.
    #[test]
    fn spawned_work_inherits_the_creators_labels() {
        let sql = with_labels(None, &[("sql_digest", "aa".to_owned())]);
        set_goroutine_labels(Some(Arc::clone(&sql)));
        let worker = std::thread::spawn(inherit(goroutine_labels)).join().unwrap();
        assert_eq!(worker, Some(Arc::clone(&sql)));
        let unlabeled = std::thread::spawn(goroutine_labels).join().unwrap();
        assert_eq!(unlabeled, None);

        let task = inherit_future(async { goroutine_labels() });
        let polled = std::thread::spawn(move || {
            let own = with_labels(None, &[("sql_digest", "bb".to_owned())]);
            set_goroutine_labels(Some(Arc::clone(&own)));
            let waker = std::task::Waker::noop();
            let mut task = std::pin::pin!(task);
            let std::task::Poll::Ready(seen) = std::future::Future::poll(task.as_mut(), &mut std::task::Context::from_waker(waker)) else {
                panic!("ready")
            };
            (seen, goroutine_labels() == Some(own))
        })
        .join()
        .unwrap();
        assert_eq!(polled, (Some(sql), true));
    }

    /// A thread that runs inherited work for several creators in turn (a
    /// reused lane) carries each creator's labels only while its work runs,
    /// an unlabeled creator's included.
    #[test]
    fn inherited_work_leaves_the_running_thread_its_own_labels() {
        let sql = with_labels(None, &[("sql_digest", "aa".to_owned())]);
        set_goroutine_labels(Some(Arc::clone(&sql)));
        let labeled = inherit(goroutine_labels);
        set_goroutine_labels(None);
        let unlabeled = inherit(goroutine_labels);

        let own = with_labels(None, &[("sql_digest", "bb".to_owned())]);
        let seen = std::thread::spawn(move || {
            set_goroutine_labels(Some(Arc::clone(&own)));
            let seen_labeled = labeled();
            let after_labeled = goroutine_labels();
            let seen_unlabeled = unlabeled();
            let after_unlabeled = goroutine_labels();
            (seen_labeled, after_labeled == Some(Arc::clone(&own)), seen_unlabeled, after_unlabeled == Some(own))
        })
        .join()
        .unwrap();
        assert_eq!(seen, (Some(sql), true, None, true));
    }

    #[test]
    fn with_inherited_future_restores_labels_on_panic() {
        let task_labels = with_labels(None, &[("sql_digest", "cc".to_owned())]);
        let own = with_labels(None, &[("sql_digest", "dd".to_owned())]);
        let restored = std::thread::spawn(move || {
            set_goroutine_labels(Some(Arc::clone(&own)));
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let task = with_inherited_future(task_labels, async {
                    panic!("simulated poll panic");
                });
                let waker = std::task::Waker::noop();
                let mut task = std::pin::pin!(task);
                let _ = std::future::Future::poll(
                    task.as_mut(),
                    &mut std::task::Context::from_waker(waker),
                );
            }));
            assert!(result.is_err());
            goroutine_labels() == Some(own)
        })
        .join()
        .unwrap();
        assert!(restored, "polling thread labels must be restored after unwind");
    }
}
