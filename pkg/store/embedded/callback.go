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
*/
import "C"

import (
	"math"
	"unsafe"

	"github.com/pingcap/tidb/pkg/store/embedded/calls"
)

// pending holds the local calls of the process; there is one embedded CSE TiKV.
var pending = &calls.Pending{}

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

// tidbOneEmbedDone is the borrowed-buffer completion callback of
// tikv_embed_submit (installed via tikv_embed_set_done_v2). It runs on a TiKV
// thread: it copies the response into Go memory and hands the copy to the
// waiting caller without blocking. Rust owns and drops resp after this returns.
//
//export tidbOneEmbedDone
func tidbOneEmbedDone(token C.uint64_t, code C.int32_t, resp *C.uint8_t, respLen C.size_t) {
	ch := pending.Take(uint64(token))
	if ch != nil {
		data, ok := copyCBytes(resp, respLen)
		if !ok {
			ch <- calls.Result{Code: codeError, Data: []byte("embedded TiKV response exceeds maximum slice length")}
			return
		}
		ch <- calls.Result{Code: int32(code), Data: data}
	}
}
