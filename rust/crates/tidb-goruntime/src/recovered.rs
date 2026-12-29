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
// See the License for the specific language governing permissions and
// limitations under the License.

//! A `recover()` value as Go prints it, and whether a panic gets that far.

use std::any::Any;
use std::cell::Cell;
use std::marker::PhantomData;
use std::panic::{catch_unwind, AssertUnwindSafe};

thread_local! {
    /// How many [`Catching`] scopes the thread is in.
    static CATCHING: Cell<u32> = const { Cell::new(0) };
}

/// Whether a panic on the calling thread is caught: the thread runs a
/// goroutine, or work this crate hands to a thread of its own and whose
/// panic it reports to the joiner.
///
/// For a process-wide panic hook, which runs before any `catch_unwind` and
/// may not return when nothing would catch the panic (`tidb-one` shares its
/// process with a storage engine whose hook exits). Every thread not known
/// here counts as one that nobody watches: the scheduler's own code, sysmon,
/// tokio's threads and plain `std::thread`s.
#[must_use]
pub fn panic_is_caught() -> bool {
    crate::proc::is_goroutine() || CATCHING.get() > 0
}

/// Marks a thread as one whose panics are caught, until dropped. Not for
/// goroutines, which move between scopes on one thread.
pub(crate) struct Catching(PhantomData<*const ()>);

impl Catching {
    pub(crate) fn enter() -> Self {
        CATCHING.set(CATCHING.get() + 1);
        Self(PhantomData)
    }
}

impl Drop for Catching {
    fn drop(&mut self) {
        CATCHING.set(CATCHING.get() - 1);
    }
}

/// `catch_unwind` that [`panic_is_caught`] knows of.
pub(crate) fn catch<T>(f: impl FnOnce() -> T) -> std::thread::Result<T> {
    let _catching = (!crate::proc::is_goroutine()).then(Catching::enter);
    catch_unwind(AssertUnwindSafe(f))
}

/// What a payload no Rust formatter knows prints as.
pub const NON_STRING_PANIC: &str = "non-string panic payload";

/// Go `fmt.Sprint(r)` (`%v`) of a `recover()` value. A Rust panic carries a
/// `&str` or `String` message (`panic!`) or a typed value (`panic_any`); a
/// typed error is turned into that error by the crate that knows its type
/// (Go `util.GetRecoverError`, `tidb_driver_error::panic_recovery`), so this
/// formats the messages.
#[must_use]
pub fn sprint(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_owned();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    NON_STRING_PANIC.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{goroutine, proc, worker_pool};

    #[test]
    fn a_panic_is_caught_where_someone_receives_it() {
        const STACK: usize = 256 * 1024;
        assert!(!panic_is_caught());
        assert!(!std::thread::spawn(panic_is_caught).join().unwrap());
        assert!(proc::spawn(STACK, panic_is_caught).unwrap().join().unwrap());
        assert!(proc::spawn_thread(std::thread::Builder::new(), panic_is_caught).unwrap().join().unwrap());
        assert!(goroutine::spawn(panic_is_caught).join().unwrap());
        assert!(worker_pool::spawn_lane("caught", panic_is_caught).recv().unwrap());
        assert_eq!(worker_pool::map([panic_is_caught; 2], 2), [true; 2]);

        // A goroutine that suspends leaves its worker unmarked, and a scoped
        // thread's panic is its parent's.
        let scoped = || crate::thread::scope(|scope| scope.spawn(panic_is_caught).join().unwrap());
        assert!(!scoped());
        assert!(proc::spawn(STACK, move || {
            proc::sleep(std::time::Duration::from_millis(1));
            scoped() && panic_is_caught()
        })
        .unwrap()
        .join()
        .unwrap());

        // The scope ends with the work, also when it panicked.
        assert!(catch(|| panic!("caught")).is_err());
        assert!(!panic_is_caught());
    }

    #[test]
    fn a_message_prints_as_itself() {
        let literal = std::panic::catch_unwind(|| panic!("boom")).unwrap_err();
        assert_eq!(sprint(literal.as_ref()), "boom");
        let formatted = std::panic::catch_unwind(|| panic!("boom {}", 7)).unwrap_err();
        assert_eq!(sprint(formatted.as_ref()), "boom 7");
        let typed = std::panic::catch_unwind(|| std::panic::panic_any(7_u8)).unwrap_err();
        assert_eq!(sprint(typed.as_ref()), NON_STRING_PANIC);
    }
}
