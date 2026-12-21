// Copyright 2018 PingCAP, Inc.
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

package memory

import (
	"sync"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/sysutil"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/util/cgroup"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/shirou/gopsutil/v3/mem"
	"go.uber.org/zap"
)

// MemTotal returns the total amount of RAM on this system
var MemTotal func() (uint64, error)

// MemUsed returns the total used amount of RAM on this system
var MemUsed func() (uint64, error)

var (
	memClockNow       = time.Now
	readVirtualMemory = mem.VirtualMemory
	detectInContainer = cgroup.InContainer
	readCgroupLimit   = cgroup.GetMemoryLimit
	readCgroupUsage   = cgroup.GetMemoryUsage
	registerSysMemCap = sysutil.RegisterGetMemoryCapacity
)

// GetMemTotalIgnoreErr returns the total amount of RAM on this system/container. If error occurs, return 0.
func GetMemTotalIgnoreErr() uint64 {
	if memTotal, err := MemTotal(); err == nil {
		failpoint.Inject("GetMemTotalError", func(val failpoint.Value) {
			if val, ok := val.(bool); val && ok {
				memTotal = 0
			}
		})
		return memTotal
	}
	return 0
}

// MemTotalNormal returns the total amount of RAM on this system in non-container environment.
func MemTotalNormal() (uint64, error) {
	total, t := normalMemLimit.get()
	if !t.IsZero() && memClockNow().Sub(t) < 60*time.Second {
		return total, nil
	}
	return memTotalNormal()
}

func memTotalNormal() (uint64, error) {
	v, err := readVirtualMemory()
	if err != nil {
		return 0, err
	}
	normalMemLimit.set(v.Total, memClockNow())
	return v.Total, nil
}

// MemUsedNormal returns the total used amount of RAM on this system in non-container environment.
func MemUsedNormal() (uint64, error) {
	used, t := normalMemUsage.get()
	if !t.IsZero() && memClockNow().Sub(t) < 500*time.Millisecond {
		return used, nil
	}
	v, err := readVirtualMemory()
	if err != nil {
		return 0, err
	}
	normalMemUsage.set(v.Used, memClockNow())
	return v.Used, nil
}

type memInfoCache struct {
	updateTime time.Time
	mu         *sync.RWMutex
	mem        uint64
}

func newMemInfoCache() *memInfoCache {
	return &memInfoCache{mu: &sync.RWMutex{}}
}

func (c *memInfoCache) get() (memo uint64, t time.Time) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	memo, t = c.mem, c.updateTime
	return
}

func (c *memInfoCache) set(memo uint64, t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mem, c.updateTime = memo, t
}

func (c *memInfoCache) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mem = 0
	c.updateTime = time.Time{}
}

// Keep physical and cgroup caches isolated so physical host reads during
// InitMemoryHook never poison cgroup limit/usage queries (and vice versa).
var (
	// expiration time is 60s
	normalMemLimit *memInfoCache
	cgroupMemLimit *memInfoCache

	// expiration time is 500ms
	normalMemUsage *memInfoCache
	cgroupMemUsage *memInfoCache

	// expiration time is 500ms
	// save the memory usage of the server process
	serverMemUsage *memInfoCache
)

func resetMemoryCaches() {
	if normalMemLimit != nil {
		normalMemLimit.reset()
	}
	if normalMemUsage != nil {
		normalMemUsage.reset()
	}
	if cgroupMemLimit != nil {
		cgroupMemLimit.reset()
	}
	if cgroupMemUsage != nil {
		cgroupMemUsage.reset()
	}
}

// RefreshMemTotal drops the cached memory limit and reads it again, so a live
// cgroup change is seen at once. Usage sampling keeps its own cache.
func RefreshMemTotal() (uint64, error) {
	if normalMemLimit != nil {
		normalMemLimit.reset()
	}
	if cgroupMemLimit != nil {
		cgroupMemLimit.reset()
	}
	return MemTotal()
}

// MemTotalCGroup returns the total amount of RAM on this system in container environment.
func MemTotalCGroup() (uint64, error) {
	memo, t := cgroupMemLimit.get()
	if !t.IsZero() && memClockNow().Sub(t) < 60*time.Second {
		return memo, nil
	}
	memo, err := readCgroupLimit()
	if err != nil {
		return memo, err
	}
	v, err := readVirtualMemory()
	if err != nil {
		return 0, err
	}
	memo = min(v.Total, memo)
	cgroupMemLimit.set(memo, memClockNow())
	return memo, nil
}

// MemUsedCGroup returns the total used amount of RAM on this system in container environment.
func MemUsedCGroup() (uint64, error) {
	memo, t := cgroupMemUsage.get()
	if !t.IsZero() && memClockNow().Sub(t) < 500*time.Millisecond {
		return memo, nil
	}
	memo, err := readCgroupUsage()
	if err != nil {
		return memo, err
	}
	v, err := readVirtualMemory()
	if err != nil {
		return 0, err
	}
	memo = min(v.Used, memo)
	cgroupMemUsage.set(memo, memClockNow())
	return memo, nil
}

// it is for test and init.
func init() {
	normalMemLimit = newMemInfoCache()
	normalMemUsage = newMemInfoCache()
	cgroupMemLimit = newMemInfoCache()
	cgroupMemUsage = newMemInfoCache()
	serverMemUsage = newMemInfoCache()
	if detectInContainer() {
		MemTotal = MemTotalCGroup
		MemUsed = MemUsedCGroup
		registerSysMemCap(MemTotalCGroup)
	} else {
		MemTotal = MemTotalNormal
		MemUsed = MemUsedNormal
	}
	_, err := MemTotal()
	terror.MustNil(err)
	_, err = MemUsed()
	terror.MustNil(err)
}

// InitMemoryHook initializes the memory hook.
// It is to solve the problem that tidb cannot read cgroup in the systemd.
// so if we are not in the container, we compare the cgroup memory limit and the physical memory,
// the cgroup memory limit is smaller, we use the cgroup memory hook.
func InitMemoryHook() error {
	resetMemoryCaches()
	if detectInContainer() {
		MemTotal = MemTotalCGroup
		MemUsed = MemUsedCGroup
		registerSysMemCap(MemTotalCGroup)
		logutil.BgLogger().Info("use cgroup memory hook because TiDB is in the container")
		if _, err := MemTotal(); err != nil {
			return err
		}
		_, err := MemUsed()
		return err
	}
	cgroupValue, err := readCgroupLimit()
	if err != nil {
		return err
	}
	physicalValue, err := memTotalNormal()
	if err != nil {
		return err
	}
	if physicalValue > cgroupValue && cgroupValue != 0 {
		MemTotal = MemTotalCGroup
		MemUsed = MemUsedCGroup
		registerSysMemCap(MemTotalCGroup)
		logutil.BgLogger().Info("use cgroup memory hook", zap.Int64("cgroupMemorySize", int64(cgroupValue)), zap.Int64("physicalMemorySize", int64(physicalValue)))
	} else {
		MemTotal = MemTotalNormal
		MemUsed = MemUsedNormal
		registerSysMemCap(MemTotalNormal)
		logutil.BgLogger().Info("use physical memory hook", zap.Int64("cgroupMemorySize", int64(cgroupValue)), zap.Int64("physicalMemorySize", int64(physicalValue)))
	}
	_, err = MemTotal()
	if err != nil {
		return err
	}
	_, err = MemUsed()
	return err
}

// InstanceMemUsed returns the memory usage of this TiDB server
func InstanceMemUsed() (uint64, error) {
	used, t := serverMemUsage.get()
	if !t.IsZero() && memClockNow().Sub(t) < 500*time.Millisecond {
		return used, nil
	}
	var memoryUsage uint64
	instanceStats := ReadMemStats()
	memoryUsage = instanceStats.HeapAlloc
	serverMemUsage.set(memoryUsage, memClockNow())
	return memoryUsage, nil
}
