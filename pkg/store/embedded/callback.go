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

//go:build tidbone

package embedded

/*
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

extern void tidbOneEmbedDone(uint64_t token, int32_t code, uint8_t *resp, size_t resp_len);
static inline void tidbOneInvokeEmbedDoneForTest(uint64_t token, int32_t code, const uint8_t *resp, size_t resp_len) {
	tidbOneEmbedDone(token, code, (uint8_t *)resp, resp_len);
}
*/
import "C"

import (
	"math"
	"sync/atomic"
	"unsafe"

	"github.com/pingcap/tidb/pkg/store/embedded/calls"
)

// activePending holds the *calls.Pending owned by the currently active Store.
// Each Store allocates a fresh *calls.Pending so a stopped Store's post-fence
// tracker stays permanently fenced across restarts.
var activePending atomic.Pointer[calls.Pending]

// copyCBytes copies n bytes from a C/Rust buffer into Go-owned memory without
// truncating size_t through C.int (32-bit signed). Returns ok=false if n
// exceeds Go slice bounds.
func copyCBytes(ptr *C.uint8_t, n C.size_t) ([]byte, bool) {
	if ptr == nil || n == 0 {
		return nil, true
	}
	if uint64(n) > uint64(math.MaxInt) {
		return nil, false
	}
	src := unsafe.Slice((*byte)(unsafe.Pointer(ptr)), int(n))
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst, true
}

// tidbOneEmbedDone is the completion callback of tikv_embed_submit and
// tikv_embed_prewrite_submit. It runs on a TiKV thread (or synchronously on
// the calling thread if a future resolves on its first poll): it copies any
// payload bytes needed into Go memory and hands the result to the waiting
// caller without blocking.
//
//export tidbOneEmbedDone
func tidbOneEmbedDone(token C.uint64_t, code C.int32_t, resp *C.uint8_t, respLen C.size_t) {
	p := activePending.Load()
	if p == nil {
		return
	}
	var payload []byte
	if resp != nil && respLen > 0 {
		if uint64(respLen) > uint64(math.MaxInt) {
			if ch := p.Take(uint64(token)); ch != nil {
				ch <- calls.Result{Code: codeError, Data: []byte("embedded TiKV response exceeds maximum slice length")}
			}
			return
		}
		payload = unsafe.Slice((*byte)(unsafe.Pointer(resp)), int(respLen))
	}
	dispatchCompletion(p, uint64(token), int32(code), payload)
}


func invokeEmbedDoneFromCForTest(token uint64, code int32, payload []byte) {
	if len(payload) == 0 {
		C.tidbOneInvokeEmbedDoneForTest(C.uint64_t(token), C.int32_t(code), nil, 0)
		return
	}
	buf := (*C.uint8_t)(C.malloc(C.size_t(len(payload))))
	defer C.free(unsafe.Pointer(buf))
	copy(unsafe.Slice((*byte)(unsafe.Pointer(buf)), len(payload)), payload)
	C.tidbOneInvokeEmbedDoneForTest(C.uint64_t(token), C.int32_t(code), buf, C.size_t(len(payload)))
}
