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

//! Go `collector_test.go`.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::thread;

use tidb_stats_handle_usage_collector::GlobalCollector;

#[test]
fn session_send_delta() {
    let merged = Arc::new(AtomicI64::new(0));
    let merged_by_worker = Arc::clone(&merged);
    let collector = GlobalCollector::new(move |delta| {
        merged_by_worker.fetch_add(delta, Ordering::Relaxed);
    });
    collector.start_worker();
    let mut session = collector.spawn_session();
    let mut expected = 0;
    for _ in 0..256 {
        if session.send_delta(1) {
            expected += 1;
        }
    }
    collector.close();
    assert_eq!(merged.load(Ordering::Relaxed), expected);
}

#[test]
fn session_parallel_send_delta() {
    let merged = Arc::new(AtomicI64::new(0));
    let merged_by_worker = Arc::clone(&merged);
    let collector = Arc::new(GlobalCollector::new(move |delta| {
        merged_by_worker.fetch_add(delta, Ordering::Relaxed);
    }));
    collector.start_worker();
    let expected = Arc::new(AtomicI64::new(0));
    let mut workers = Vec::new();
    for _ in 0..256 {
        let mut session = collector.spawn_session();
        let expected = Arc::clone(&expected);
        workers.push(thread::spawn(move || {
            for _ in 0..256 {
                if session.send_delta(1) {
                    expected.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for worker in workers {
        worker.join().expect("sender panicked");
    }
    collector.close();
    assert_eq!(
        merged.load(Ordering::Relaxed),
        expected.load(Ordering::Relaxed)
    );
}

#[test]
fn session_parallel_send_delta_sync() {
    let merged = Arc::new(AtomicI64::new(0));
    let merged_by_worker = Arc::clone(&merged);
    let collector = Arc::new(GlobalCollector::new(move |delta| {
        merged_by_worker.fetch_add(delta, Ordering::Relaxed);
    }));
    collector.start_worker();
    let mut workers = Vec::new();
    for _ in 0..256 {
        let mut session = collector.spawn_session();
        workers.push(thread::spawn(move || {
            for _ in 0..256 {
                session.send_delta_sync(1);
            }
        }));
    }
    for worker in workers {
        worker.join().expect("sender panicked");
    }
    collector.close();
    assert_eq!(merged.load(Ordering::Relaxed), 256 * 256);
}

#[test]
fn synchronous_send_after_close_matches_the_spawned_go_session() {
    let collector = GlobalCollector::new(|_: i32| {});
    let mut session = collector.spawn_session();
    collector.start_worker();
    collector.close();

    assert!(session.send_delta_sync(1));
}

#[test]
fn drain_pending_waits_for_inflight_worker_merge_and_caps_post_close_queue() {
    use std::sync::Barrier;
    use std::time::Duration;

    let entered = Arc::new(Barrier::new(2));
    let entered_worker = Arc::clone(&entered);
    let merged = Arc::new(AtomicI64::new(0));
    let merged_worker = Arc::clone(&merged);

    let collector = Arc::new(GlobalCollector::new(move |delta: i64| {
        if delta == 1 {
            entered_worker.wait();
            thread::sleep(Duration::from_millis(30));
        }
        merged_worker.fetch_add(delta, Ordering::SeqCst);
    }));
    collector.start_worker();
    let mut session = collector.spawn_session();
    assert!(session.send_delta_sync(1));
    // Wait until worker has popped the queue and entered unlocked merge_batch.
    entered.wait();
    // drain_pending must wait for the in-flight worker merge before returning.
    collector.drain_pending();
    assert_eq!(merged.load(Ordering::SeqCst), 1);

    collector.close();
    // After close, drain_pending must not merge post-close sends, and post-close
    // high-priority buffering is bounded to DEFAULT_CHANNEL_SIZE (10).
    let mut accepted = 0;
    for _ in 0..32 {
        if session.send_delta_sync(2) {
            accepted += 1;
        }
    }
    assert_eq!(accepted, 10);
    collector.drain_pending();
    assert_eq!(merged.load(Ordering::SeqCst), 1);
}
