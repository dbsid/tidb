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

//! Go `pkg/statistics/handle/usage/collector`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const DEFAULT_CHANNEL_SIZE: usize = 10;
const NOTIFY_BATCH_THRESHOLD: usize = 8;
const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(5);
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5 * 60);

struct QueueState<T> {
    normal: VecDeque<T>,
    high_priority: VecDeque<T>,
    closed: bool,
}

struct Shared<T> {
    /// Serializes `drain + merge_batch` between background workers and
    /// `drain_pending` while never blocking `send_delta` producers (which only
    /// lock `state`). Lock ordering: `merge_lock -> state`.
    merge_lock: Mutex<()>,
    state: Mutex<QueueState<T>>,
    not_empty: Condvar,
    hp_not_full: Condvar,
    has_worker: AtomicBool,
}

/// Go `GlobalCollector` and `globalCollector`.
pub struct GlobalCollector<T> {
    shared: Arc<Shared<T>>,
    merge_batch: Arc<dyn Fn(&mut Vec<T>) + Send + Sync>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    close_once: Mutex<bool>,
}

impl<T: Send + 'static> GlobalCollector<T> {
    /// Go `NewGlobalCollector`.
    pub fn new<F>(merge: F) -> Self
    where
        F: Fn(T) + Send + Sync + 'static,
    {
        Self::new_batched(move |batch: &mut Vec<T>| {
            for item in batch.drain(..) {
                merge(item);
            }
        })
    }

    /// Batched variant of [`Self::new`] so callers like the index-usage
    /// collector can merge a drained burst under one write lock.
    pub fn new_batched<F>(merge_batch: F) -> Self
    where
        F: Fn(&mut Vec<T>) + Send + Sync + 'static,
    {
        Self {
            shared: Arc::new(Shared {
                merge_lock: Mutex::new(()),
                state: Mutex::new(QueueState {
                    normal: VecDeque::with_capacity(DEFAULT_CHANNEL_SIZE),
                    high_priority: VecDeque::with_capacity(DEFAULT_CHANNEL_SIZE),
                    closed: false,
                }),
                not_empty: Condvar::new(),
                hp_not_full: Condvar::new(),
                has_worker: AtomicBool::new(false),
            }),
            merge_batch: Arc::new(merge_batch),
            workers: Mutex::new(Vec::new()),
            close_once: Mutex::new(false),
        }
    }

    /// Go `GlobalCollector.SpawnSession`.
    pub fn spawn_session(&self) -> SessionCollector<T> {
        SessionCollector {
            shared: Arc::clone(&self.shared),
            last_update: Instant::now(),
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Go `GlobalCollector.StartWorker`.
    pub fn start_worker(&self) {
        self.shared.has_worker.store(true, Ordering::Release);
        let shared = Arc::clone(&self.shared);
        let merge_batch = Arc::clone(&self.merge_batch);
        self.workers
            .lock()
            .expect("collector worker lock poisoned")
            .push(thread::spawn(move || {
                let mut batch = Vec::with_capacity(DEFAULT_CHANNEL_SIZE * 2);
                loop {
                    {
                        let guard = shared
                            .state
                            .lock()
                            .expect("collector queue lock poisoned");
                        if guard.high_priority.is_empty() && guard.normal.is_empty() {
                            if guard.closed {
                                break;
                            }
                            let _ = shared
                                .not_empty
                                .wait_timeout(guard, WORKER_POLL_INTERVAL)
                                .expect("collector queue lock poisoned");
                            continue;
                        }
                    }
                    let _merge_guard = shared
                        .merge_lock
                        .lock()
                        .expect("collector merge lock poisoned");
                    let mut woke_hp = false;
                    {
                        let mut guard = shared
                            .state
                            .lock()
                            .expect("collector queue lock poisoned");
                        // Prioritize high-priority deltas before normal deltas.
                        if !guard.high_priority.is_empty() {
                            woke_hp = true;
                            batch.extend(guard.high_priority.drain(..));
                        }
                        if !guard.normal.is_empty() {
                            batch.extend(guard.normal.drain(..));
                        }
                        if batch.is_empty() {
                            if guard.closed {
                                break;
                            }
                            continue;
                        }
                    }
                    if woke_hp {
                        shared.hp_not_full.notify_all();
                    }
                    merge_batch(&mut batch);
                    batch.clear();
                }
                // Close stops admission to the worker, not the data channels.
                // Like Go flush, drain accepted deltas before joining.
                loop {
                    let _merge_guard = shared
                        .merge_lock
                        .lock()
                        .expect("collector merge lock poisoned");
                    let mut woke_hp = false;
                    {
                        let mut guard = shared
                            .state
                            .lock()
                            .expect("collector queue lock poisoned");
                        if !guard.high_priority.is_empty() {
                            woke_hp = true;
                            batch.extend(guard.high_priority.drain(..));
                        }
                        if !guard.normal.is_empty() {
                            batch.extend(guard.normal.drain(..));
                        }
                    }
                    if woke_hp {
                        shared.hp_not_full.notify_all();
                    }
                    if batch.is_empty() {
                        break;
                    }
                    merge_batch(&mut batch);
                    batch.clear();
                }
            }));
    }

    /// Drains any currently queued deltas inline when a worker has been started,
    /// giving readers immediate visibility without waiting for the worker poll tick.
    pub fn drain_pending(&self) {
        if !self.shared.has_worker.load(Ordering::Acquire) {
            return;
        }
        let _merge_guard = self
            .shared
            .merge_lock
            .lock()
            .expect("collector merge lock poisoned");
        let mut batch = Vec::new();
        let mut woke_hp = false;
        {
            let mut guard = self
                .shared
                .state
                .lock()
                .expect("collector queue lock poisoned");
            if guard.closed {
                return;
            }
            if !guard.high_priority.is_empty() {
                woke_hp = true;
                batch.extend(guard.high_priority.drain(..));
            }
            if !guard.normal.is_empty() {
                batch.extend(guard.normal.drain(..));
            }
        }
        if woke_hp {
            self.shared.hp_not_full.notify_all();
        }
        if !batch.is_empty() {
            (self.merge_batch)(&mut batch);
        }
    }

    /// Go `GlobalCollector.Close`.
    pub fn close(&self) {
        let mut closed = self
            .close_once
            .lock()
            .expect("collector close lock poisoned");
        if *closed {
            return;
        }
        *closed = true;
        {
            let mut state = self
                .shared
                .state
                .lock()
                .expect("collector queue lock poisoned");
            state.closed = true;
        }
        // Wake every worker and any blocked sync sender, matching Go sync.Once + WaitGroup.
        self.shared.not_empty.notify_all();
        self.shared.hp_not_full.notify_all();
        let workers =
            std::mem::take(&mut *self.workers.lock().expect("collector worker lock poisoned"));
        for worker in workers {
            worker.join().expect("collector worker panicked");
        }
    }
}

/// Go `SessionCollector` and `sessionCollector`.
pub struct SessionCollector<T> {
    shared: Arc<Shared<T>>,
    last_update: Instant,
    timeout: Duration,
}

impl<T: Send + 'static> SessionCollector<T> {
    /// Go `SessionCollector.SendDelta`.
    pub fn send_delta(&mut self, data: T) -> bool {
        let now = Instant::now();
        if now.saturating_duration_since(self.last_update) > self.timeout {
            return self.send_delta_sync(data);
        }
        let should_notify = {
            let mut guard = self
                .shared
                .state
                .lock()
                .expect("collector queue lock poisoned");
            if guard.normal.len() >= DEFAULT_CHANNEL_SIZE {
                return false;
            }
            guard.normal.push_back(data);
            guard.normal.len() >= NOTIFY_BATCH_THRESHOLD
        };
        if should_notify {
            self.shared.not_empty.notify_one();
        }
        self.last_update = now;
        true
    }

    /// Go `SessionCollector.SendDeltaSync`.
    pub fn send_delta_sync(&mut self, data: T) -> bool {
        // Pinned Go `SpawnSession` leaves `sessionCollector.closeCh` nil, so
        // this synchronous path cannot observe `GlobalCollector.Close` and
        // still enqueues while the high-priority channel (`DEFAULT_CHANNEL_SIZE`)
        // has capacity.
        {
            let mut guard = self
                .shared
                .state
                .lock()
                .expect("collector queue lock poisoned");
            while guard.high_priority.len() >= DEFAULT_CHANNEL_SIZE && !guard.closed {
                guard = self
                    .shared
                    .hp_not_full
                    .wait(guard)
                    .expect("collector queue lock poisoned");
            }
            if guard.closed && guard.high_priority.len() >= DEFAULT_CHANNEL_SIZE {
                return false;
            }
            guard.high_priority.push_back(data);
        }
        self.shared.not_empty.notify_one();
        self.last_update = Instant::now();
        true
    }
}
