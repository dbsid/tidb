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
	"unsafe"

	"github.com/pingcap/tidb/pkg/store/embedded/calls"
)

// pending holds the local calls of the process; there is one embedded TiKV.
var pending = &calls.Pending{}

// tidbOneEmbedDone is the completion callback of tikv_embed_submit and
// tikv_embed_prewrite_submit. It runs on a TiKV thread (or synchronously on
// the calling thread when wait_us == 0 and the future resolves on its first
// poll): it copies any payload bytes needed into Go memory and hands the
// result to the waiting caller without blocking.
//
//export tidbOneEmbedDone
func tidbOneEmbedDone(token C.uint64_t, code C.int32_t, resp *C.uint8_t, respLen C.size_t) {
	var payload []byte
	if resp != nil && respLen > 0 {
		payload = unsafe.Slice((*byte)(unsafe.Pointer(resp)), int(respLen))
	}
	dispatchCompletion(pending, uint64(token), int32(code), payload)
}
