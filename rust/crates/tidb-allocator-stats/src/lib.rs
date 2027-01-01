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

//! Native allocator statistics used by the Rust transcreation of Go
//! `pkg/util/memory`.

// Let each executable link its global allocator. The standalone server and
// tests link tidb-jemalloc with its Linux profiling options. TiDB One links
// the storage engine's allocator, so this library must not force a second one.
#[cfg(test)]
use tidb_jemalloc as _;

#[cfg(feature = "jemalloc")]
use std::ffi::{c_char, c_void, CString};
#[cfg(feature = "jemalloc")]
use std::io;
#[cfg(feature = "jemalloc")]
use std::path::Path;

#[cfg(feature = "jemalloc")]
fn stat(name: &[u8]) -> Option<i64> {
    let mut value: usize = 0;
    let mut size = std::mem::size_of::<usize>();
    // SAFETY: `name` is a NUL-terminated literal, and `value`/`size` are
    // valid out-parameters for a `size_t` read; no pointer escapes.
    let ok = unsafe {
        tikv_jemalloc_sys::mallctl(
            name.as_ptr().cast(),
            (&mut value as *mut usize).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    } == 0;
    ok.then(|| i64::try_from(value).unwrap_or(i64::MAX))
}

#[cfg(feature = "jemalloc")]
mod sql_arenas {
    use std::ffi::c_void;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Mutex, OnceLock};

    static ARENAS: Mutex<Vec<u32>> = Mutex::new(Vec::new());
    static NEXT_ARENA: AtomicUsize = AtomicUsize::new(0);
    static REGISTER_HOOK: OnceLock<fn(u32)> = OnceLock::new();

    const MAX_SQL_ARENAS: usize = 64;

    // A worker with an unknown binding can retain SQL allocations outside
    // the registered arenas. Prefer RSS over an incomplete SQL sample.
    static BINDING_FAILED: AtomicBool = AtomicBool::new(false);

    pub fn bindings_valid() -> bool {
        !BINDING_FAILED.load(Ordering::Acquire)
    }

    pub fn set_register_hook(hook: fn(u32)) {
        let _ = REGISTER_HOOK.set(hook);
        // Backfill any already-created arenas.
        let existing = indices();
        for idx in existing {
            hook(idx);
        }
    }

    pub fn indices() -> Vec<u32> {
        ARENAS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn bind_current_thread() -> Option<u32> {
        let result = bind_worker();
        if result.is_none() {
            BINDING_FAILED.store(true, Ordering::Release);
        }
        result
    }

    fn bind_worker() -> Option<u32> {
        let target_max = std::thread::available_parallelism()
            .map_or(4, std::num::NonZeroUsize::get)
            .clamp(4, MAX_SQL_ARENAS);
        let arena_idx = {
            let mut list = ARENAS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if list.len() < target_max {
                let mut idx: u32 = 0;
                let mut sz = std::mem::size_of::<u32>();
                // SAFETY: `arenas.create` writes a `u32` arena index into `idx`.
                let rc = unsafe {
                    tikv_jemalloc_sys::mallctl(
                        c"arenas.create".as_ptr(),
                        (&mut idx as *mut u32).cast::<c_void>(),
                        &mut sz,
                        std::ptr::null_mut(),
                        0,
                    )
                };
                if rc != 0 {
                    return None;
                }
                list.push(idx);
                if let Some(hook) = REGISTER_HOOK.get() {
                    hook(idx);
                }
                idx
            } else {
                let slot = NEXT_ARENA.fetch_add(1, Ordering::Relaxed) % list.len();
                list[slot]
            }
        };
        let engine = set_arena(arena_idx)?;
        ENGINE_ARENA.with(|saved| {
            if saved.get().is_none() {
                saved.set(Some(engine));
            }
        });
        Some(arena_idx)
    }

    thread_local! {
        // The original allocator arena is owned by the engine. A repeated
        // bind must not replace it with another SQL arena.
        static ENGINE_ARENA: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
    }

    static THREAD_ARENA_MIB: OnceLock<Option<([usize; 2], usize)>> = OnceLock::new();

    #[inline]
    fn thread_arena_mib() -> Option<&'static [usize]> {
        THREAD_ARENA_MIB
            .get_or_init(|| {
                let mut mib = [0usize; 2];
                let mut miblen = mib.len();
                // SAFETY: "thread.arena" has depth 2; mallctlnametomib writes up to miblen entries.
                let rc = unsafe {
                    tikv_jemalloc_sys::mallctlnametomib(
                        c"thread.arena".as_ptr(),
                        mib.as_mut_ptr(),
                        &mut miblen,
                    )
                };
                (rc == 0 && miblen > 0 && miblen <= mib.len()).then_some((mib, miblen))
            })
            .as_ref()
            .map(|(mib, len)| &mib[..*len])
    }

    #[inline]
    fn set_arena(mut target: u32) -> Option<u32> {
        let mut old = 0_u32;
        let mut size = std::mem::size_of::<u32>();
        // SAFETY: thread.arena swaps two unsigned arena indices. Both u32
        // objects live across this thread-local mallctl call.
        let rc = if let Some(mib) = thread_arena_mib() {
            unsafe {
                tikv_jemalloc_sys::mallctlbymib(
                    mib.as_ptr(),
                    mib.len(),
                    (&mut old as *mut u32).cast::<c_void>(),
                    &mut size,
                    (&mut target as *mut u32).cast::<c_void>(),
                    std::mem::size_of::<u32>(),
                )
            }
        } else {
            unsafe {
                tikv_jemalloc_sys::mallctl(
                    c"thread.arena".as_ptr(),
                    (&mut old as *mut u32).cast::<c_void>(),
                    &mut size,
                    (&mut target as *mut u32).cast::<c_void>(),
                    std::mem::size_of::<u32>(),
                )
            }
        };
        (rc == 0).then_some(old)
    }

    pub fn with_engine_arena<T>(f: impl FnOnce() -> T) -> T {
        struct Restore(u32);
        impl Drop for Restore {
            fn drop(&mut self) {
                // The previous arena stays alive for the life of this process.
                if set_arena(self.0).is_none() {
                    BINDING_FAILED.store(true, Ordering::Release);
                }
            }
        }
        let Some(engine) = ENGINE_ARENA.get() else {
            return f();
        };
        // Some configurations (e.g. percpu_arena) forbid switching back
        // to an automatic arena. Never retry an engine operation on failure.
        let Some(previous) = set_arena(engine) else {
            BINDING_FAILED.store(true, Ordering::Release);
            return f();
        };
        let _restore = Restore(previous);
        f()
    }

    pub fn read_usize(name: &str) -> Option<usize> {
        let cname = std::ffi::CString::new(name).ok()?;
        let mut value: usize = 0;
        let mut size = std::mem::size_of::<usize>();
        // SAFETY: valid NUL-terminated CString and `usize` out-parameter.
        let rc = unsafe {
            tikv_jemalloc_sys::mallctl(
                cname.as_ptr(),
                (&mut value as *mut usize).cast::<c_void>(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        (rc == 0).then_some(value)
    }
}

/// Registers a callback notified whenever a SQL-exclusive jemalloc arena is
/// created (used by single-process `tidb-one` to exclude SQL arenas from the
/// embedded storage engine's jemalloc accounting).
#[cfg(feature = "jemalloc")]
pub fn set_sql_arena_register_hook(hook: fn(u32)) {
    sql_arenas::set_register_hook(hook);
}

/// No-op when compiled without jemalloc.
#[cfg(not(feature = "jemalloc"))]
pub fn set_sql_arena_register_hook(_hook: fn(u32)) {}

/// Binds the calling OS thread to a SQL-exclusive jemalloc arena and returns
/// the arena index.
#[cfg(feature = "jemalloc")]
pub fn bind_current_thread_to_sql_arena() -> Option<u32> {
    sql_arenas::bind_current_thread()
}

/// No-op when compiled without jemalloc.
#[cfg(not(feature = "jemalloc"))]
pub fn bind_current_thread_to_sql_arena() -> Option<u32> {
    None
}

/// Use the original storage arena for a synchronous embedded engine call.
/// The closure must not yield to another task on the worker. Await returned
/// futures outside the closure. A thread cache may still reuse allocations
/// from other arenas. A failed switch preserves the operation and causes
/// subsequent memory samples to fall back to RSS.
/// Threads without a SQL binding keep their existing allocator.
#[cfg(feature = "jemalloc")]
pub fn with_engine_arena<T>(f: impl FnOnce() -> T) -> T {
    sql_arenas::with_engine_arena(f)
}

/// Without jemalloc there is no thread arena to change.
#[cfg(not(feature = "jemalloc"))]
pub fn with_engine_arena<T>(f: impl FnOnce() -> T) -> T {
    f()
}

/// Returns the list of currently registered SQL-exclusive jemalloc arena
/// indices.
#[cfg(feature = "jemalloc")]
#[must_use]
pub fn sql_arena_indices() -> Vec<u32> {
    sql_arenas::indices()
}

/// Returns an empty list when compiled without jemalloc.
#[cfg(not(feature = "jemalloc"))]
#[must_use]
pub fn sql_arena_indices() -> Vec<u32> {
    Vec::new()
}

/// Reads `(allocated, active, resident)` from the running jemalloc.
///
/// When SQL-exclusive arenas are registered (single-process `tidb-one` mode),
/// sums only those SQL arenas so embedded storage caches do not inflate TiDB's
/// `tidb_server_memory_limit` accounting.
#[cfg(feature = "jemalloc")]
#[must_use]
pub fn sample() -> Option<(i64, i64, i64)> {
    let heap = memory_sample(true)?;
    Some((heap.allocated, heap.active, heap.resident))
}

/// Byte counters for the SQL memory limit and process RSS adjustment.
pub struct MemorySample {
    /// Live allocations in the SQL heap.
    pub allocated: i64,
    /// Active pages in the SQL heap.
    pub active: i64,
    /// Resident bytes in the SQL heap, including unused pages.
    pub resident: i64,
    /// All jemalloc resident bytes, including embedded storage.
    pub allocator_resident: i64,
}

/// Use registered SQL arenas even if the caller disables standalone heap
/// sampling. With no registered arenas, sample the process allocator only
/// when the caller requests it. Missing counters invalidate the whole sample.
#[cfg(feature = "jemalloc")]
#[must_use]
pub fn memory_sample(include_standalone: bool) -> Option<MemorySample> {
    if !sql_arenas::bindings_valid() {
        return None;
    }
    let arenas = sql_arenas::indices();
    if arenas.is_empty() && !include_standalone {
        return None;
    }
    let mut epoch: u64 = 0;
    let mut epoch_size = std::mem::size_of::<u64>();
    // SAFETY: passing the same `u64` as old and new value refreshes the
    // documented statistics epoch; no pointer escapes.
    let refreshed = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"epoch".as_ptr(),
            (&mut epoch as *mut u64).cast(),
            &mut epoch_size,
            (&mut epoch as *mut u64).cast(),
            epoch_size,
        )
    } == 0;
    if !refreshed {
        return None;
    }
    let allocator_resident = stat(b"stats.resident\0")?;
    if arenas.is_empty() {
        return Some(MemorySample {
            allocated: stat(b"stats.allocated\0")?,
            active: stat(b"stats.active\0")?,
            resident: allocator_resident,
            allocator_resident,
        });
    }

    let page = sql_arenas::read_usize("arenas.page")?;
    let mut allocated = 0usize;
    let mut active = 0usize;
    let mut resident = 0usize;
    for idx in arenas {
        let read = |suffix: &str| sql_arenas::read_usize(&format!("stats.arenas.{idx}.{suffix}"));
        allocated = allocated
            .saturating_add(read("small.allocated")?)
            .saturating_add(read("large.allocated")?);
        active = active.saturating_add(read("pactive")?.saturating_mul(page));
        resident = resident.saturating_add(read("resident")?);
    }
    Some(MemorySample {
        allocated: i64::try_from(allocated).unwrap_or(i64::MAX),
        active: i64::try_from(active).unwrap_or(i64::MAX),
        resident: i64::try_from(resident).unwrap_or(i64::MAX),
        allocator_resident,
    })
}

/// No heap counters are available without jemalloc.
#[cfg(not(feature = "jemalloc"))]
#[must_use]
pub fn memory_sample(_include_standalone: bool) -> Option<MemorySample> {
    None
}

/// Writes jemalloc's sampled live-allocation profile to `path`.
///
/// Sampling is normally OFF at runtime (see `profile_config`): every
/// sampled allocation pays a libgcc DWARF unwind on the connection
/// thread, which Go's frame-pointer walk does not. Activating sampling
/// here means a memory alarm's FIRST dump is (near-)empty and each
/// later dump accumulates while the alarm keeps firing, which is the
/// only affordable way to keep Go's `pprof`-on-alarm behaviour without
/// taxing every request.
#[cfg(feature = "jemalloc")]
pub fn dump(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    use std::os::unix::ffi::OsStrExt;

    #[cfg(unix)]
    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "profile path contains NUL"))?;
    #[cfg(not(unix))]
    let path = CString::new(path.to_string_lossy().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "profile path contains NUL"))?;
    // SAFETY: each mallctl call passes a NUL-terminated literal option
    // name and, for the boolean, a valid `bool` in/out parameter; no
    // pointer escapes beyond the call.
    let result = unsafe {
        let mut active = true;
        tikv_jemalloc_sys::mallctl(
            c"prof.active".as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            (&mut active as *mut bool).cast::<c_void>(),
            std::mem::size_of::<bool>(),
        );
        let mut path_ptr = path.as_ptr();
        tikv_jemalloc_sys::mallctl(
            c"prof.dump".as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            (&mut path_ptr as *mut *const c_char).cast::<c_void>(),
            std::mem::size_of::<*const c_char>(),
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(result))
    }
}

#[cfg(all(feature = "jemalloc", not(target_os = "linux")))]
mod profile_config {
    use std::ffi::c_char;

    union Pointer {
        bytes: &'static u8,
        chars: &'static c_char,
    }

    #[allow(non_upper_case_globals)]
    #[export_name = "_rjem_malloc_conf"]
    pub static malloc_conf: Option<&'static c_char> = Some(unsafe {
        Pointer {
            // `prof:true` bootstraps the profiling structures (so
            // `prof.dump` and runtime `prof.active` toggles exist), but
            // `prof_active:false` keeps sampling OFF while requests run.
            // (The option is `prof_active`; `prof.active` is only the
            // mallctl name, and jemalloc rejects it in a conf string --
            // "Malformed conf string" -- leaving sampling on.)
            // Every sampled allocation pays a libgcc DWARF unwind here,
            // where Go's `MemProfileRate` sampling walks frame pointers,
            // and that unwind tax measured up to 9% of connection-thread
            // CPU on allocation-heavy index lookups -- a throughput
            // regression against Go, so it must stay off on the hot path
            // (`dump` re-activates sampling when a memory alarm asks for
            // a heap record; that first record is near-empty and later
            // alarm rounds accumulate, unlike Go whose very first record
            // is complete).
            //
            // `lg_prof_sample:19` keeps Go's `MemProfileRate` (512 KiB)
            // for when sampling is active.
            //
            // `oversize_threshold:0`: jemalloc returns an allocation above
            // its oversize threshold (8 MiB) to the OS the moment it is
            // freed, so every coprocessor response payload of that size was
            // page-faulted in again on the next request (TPC-H Q9: 600k
            // minor faults, about 0.7 s of node CPU). Go's page heap keeps a
            // freed span for reuse and lets the background scavenger release
            // memory on its own pace; the ordinary dirty-page decay
            // (`dirty_decay_ms`, 10 s) is jemalloc's counterpart, and this
            // setting routes huge allocations through it.
            bytes: &b"prof:true,prof_active:false,lg_prof_sample:19,oversize_threshold:0\0"[0],
        }
        .chars
    });
}
