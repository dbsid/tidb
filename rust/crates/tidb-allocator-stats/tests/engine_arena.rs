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

//! Arena registration is process-wide. Keep it isolated from unrelated tests.
#![cfg(feature = "jemalloc")]

use tidb_allocator_stats::{bind_current_thread_to_sql_arena, memory_sample, with_engine_arena};
use tidb_jemalloc as _;

fn current_arena() -> u32 {
    let mut arena = 0_u32;
    let mut size = std::mem::size_of::<u32>();
    // SAFETY: thread.arena returns an unsigned int and both pointers remain valid.
    let result = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"thread.arena".as_ptr(),
            (&mut arena as *mut u32).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    assert_eq!(result, 0);
    arena
}

#[test]
fn engine_calls_restore_the_sql_binding() {
    let original = current_arena();
    assert_eq!(with_engine_arena(current_arena), original);
    assert!(memory_sample(false).is_none());
    let have_stats = memory_sample(true).is_some();
    let first = bind_current_thread_to_sql_arena().unwrap();
    assert_ne!(first, original);
    let sql = bind_current_thread_to_sql_arena().unwrap();
    assert_eq!(current_arena(), sql);
    with_engine_arena(|| {
        assert_eq!(current_arena(), original);
        assert_eq!(with_engine_arena(current_arena), original);
        assert_eq!(current_arena(), original);
    });
    assert_eq!(current_arena(), sql);
    let panic = std::panic::catch_unwind(|| with_engine_arena(|| panic!("engine error")));
    assert!(panic.is_err());
    assert_eq!(current_arena(), sql);
    std::thread::spawn(|| {
        let unbound = current_arena();
        assert_eq!(with_engine_arena(current_arena), unbound);
    })
    .join()
    .unwrap();

    // TiDB One enables the allocator dependency's jemalloc feature even
    // when tidb-memory's standalone sampling feature is off.
    if have_stats {
        let storage = with_engine_arena(|| vec![0x5c_u8; 4 << 20]);
        let request = vec![0xc7_u8; 1 << 20];
        let sample = memory_sample(false).expect("bound SQL arenas");
        assert!(sample.allocated >= 1 << 20);
        assert!(sample.active < 4 << 20);
        assert!(sample.allocator_resident >= sample.resident + (4 << 20));
        std::hint::black_box((storage, request));
    } else {
        assert!(memory_sample(false).is_none());
    }
}
