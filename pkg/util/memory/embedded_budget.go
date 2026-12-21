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

package memory

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	// EmbeddedMaxCombinedMemoryRatio caps TiDB + embedded TiKV/CSE budgets at 85%
	// of effective container/cgroup/host RAM.
	EmbeddedMaxCombinedMemoryRatio = 0.85
	// EmbeddedMinTiDBMemoryBytes matches TiDB's 512 MiB server memory limit floor.
	EmbeddedMinTiDBMemoryBytes = uint64(512 << 20)
)

type embeddedBudgetState struct {
	active             bool
	allowOvercommit    bool
	tikvBudgetBytes    uint64
	instancePinnedSpec string
	runtimeDegraded    bool
}

type embeddedInstanceLimitApplyKey struct{}
type embeddedInstanceDefaultUnpinKey struct{}

var (
	embeddedBudgetMu        sync.RWMutex
	embeddedBudget          embeddedBudgetState
	embeddedLimitOpMu       sync.Mutex
	embeddedLimitPublishMu  sync.Mutex
	embeddedLimitPublishSeq atomic.Uint64
)

// NextEmbeddedServerMemoryLimitPublishSeq advances and returns the monotonic
// local publication generation for tidb_server_memory_limit. Callers should
// invoke it while holding LockEmbeddedServerMemoryLimitPublish whenever the
// local runtime/cache value of tidb_server_memory_limit is published.
func NextEmbeddedServerMemoryLimitPublishSeq() uint64 {
	return embeddedLimitPublishSeq.Add(1)
}

// CurrentEmbeddedServerMemoryLimitPublishSeq returns the latest local
// publication generation for tidb_server_memory_limit.
func CurrentEmbeddedServerMemoryLimitPublishSeq() uint64 {
	return embeddedLimitPublishSeq.Load()
}

// LockEmbeddedServerMemoryLimitOp serializes top-level local SET GLOBAL and
// SET INSTANCE operations on tidb_server_memory_limit while an embedded engine
// is active. Callers must acquire it outside Domain.sysVarCache.rebuildLock and
// LockEmbeddedServerMemoryLimitPublish.
func LockEmbeddedServerMemoryLimitOp() {
	embeddedLimitOpMu.Lock()
}

// UnlockEmbeddedServerMemoryLimitOp releases the operation lock acquired by
// LockEmbeddedServerMemoryLimitOp.
func UnlockEmbeddedServerMemoryLimitOp() {
	embeddedLimitOpMu.Unlock()
}

// LockEmbeddedServerMemoryLimitPublish serializes runtime publication of
// tidb_server_memory_limit across SET INSTANCE, SET GLOBAL, and sysvar cache
// rebuilds so pin state, effective memory limit, GC tuner, and memory
// arbitrator stay consistent.
func LockEmbeddedServerMemoryLimitPublish() {
	embeddedLimitPublishMu.Lock()
}

// UnlockEmbeddedServerMemoryLimitPublish releases the publication lock acquired
// by LockEmbeddedServerMemoryLimitPublish.
func UnlockEmbeddedServerMemoryLimitPublish() {
	embeddedLimitPublishMu.Unlock()
}

// WithEmbeddedInstanceLimitApply marks ctx as applying an explicit limit while
// the caller already holds LockEmbeddedServerMemoryLimitPublish.
func WithEmbeddedInstanceLimitApply(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, embeddedInstanceLimitApplyKey{}, true)
}

// IsEmbeddedInstanceLimitApply reports whether ctx was marked by
// WithEmbeddedInstanceLimitApply.
func IsEmbeddedInstanceLimitApply(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(embeddedInstanceLimitApplyKey{}).(bool)
	return v
}

// WithEmbeddedInstanceDefaultUnpin marks ctx as resetting
// tidb_server_memory_limit to DEFAULT via SET INSTANCE.
func WithEmbeddedInstanceDefaultUnpin(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, embeddedInstanceDefaultUnpinKey{}, true)
}

// IsEmbeddedInstanceDefaultUnpin reports whether ctx was marked by
// WithEmbeddedInstanceDefaultUnpin.
func IsEmbeddedInstanceDefaultUnpin(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(embeddedInstanceDefaultUnpinKey{}).(bool)
	return v
}

// RegisterEmbeddedMemoryBudget activates runtime combined memory budget checks
// for tidb_server_memory_limit against the active embedded engine budget.
func RegisterEmbeddedMemoryBudget(tikvBudgetBytes uint64, allowOvercommit bool) {
	embeddedBudgetMu.Lock()
	defer embeddedBudgetMu.Unlock()
	embeddedBudget.active = true
	embeddedBudget.tikvBudgetBytes = tikvBudgetBytes
	embeddedBudget.allowOvercommit = allowOvercommit
	embeddedBudget.runtimeDegraded = false
}

// ClearEmbeddedMemoryBudget clears any registered embedded engine memory budget.
func ClearEmbeddedMemoryBudget() {
	embeddedBudgetMu.Lock()
	embeddedBudget = embeddedBudgetState{}
	embeddedBudgetMu.Unlock()

	localEmbeddedPendingWritersMu.Lock()
	clear(localEmbeddedPendingWriters)
	localEmbeddedPendingWritersMu.Unlock()
}

// IsEmbeddedMemoryBudgetActive reports whether an embedded engine memory budget
// is registered in this process.
func IsEmbeddedMemoryBudgetActive() bool {
	embeddedBudgetMu.RLock()
	defer embeddedBudgetMu.RUnlock()
	return embeddedBudget.active
}

// PinEmbeddedInstanceServerMemoryLimit records an explicit instance-level
// tidb_server_memory_limit override (from SET INSTANCE) so sysvar cache reloads
// preserve this node's instance override over cluster-wide global defaults.
func PinEmbeddedInstanceServerMemoryLimit(spec string) {
	embeddedBudgetMu.Lock()
	defer embeddedBudgetMu.Unlock()
	if embeddedBudget.active {
		embeddedBudget.instancePinnedSpec = spec
	}
}

// UnpinEmbeddedInstanceServerMemoryLimit clears any runtime SET INSTANCE
// override so the node resumes following its config-initialized limit or the
// cluster-wide global variable.
func UnpinEmbeddedInstanceServerMemoryLimit() {
	embeddedBudgetMu.Lock()
	defer embeddedBudgetMu.Unlock()
	embeddedBudget.instancePinnedSpec = ""
}

// EmbeddedInstanceServerMemoryLimit returns any runtime SET INSTANCE override
// pinned while an embedded engine is active.
func EmbeddedInstanceServerMemoryLimit() (string, bool) {
	embeddedBudgetMu.RLock()
	defer embeddedBudgetMu.RUnlock()
	if !embeddedBudget.active || embeddedBudget.instancePinnedSpec == "" {
		return "", false
	}
	return embeddedBudget.instancePinnedSpec, true
}

// ClampEmbeddedTiDBMinBudget applies TiDB's 512 MiB floor when totalMem >= 512 MiB.
func ClampEmbeddedTiDBMinBudget(budget, totalMem uint64) uint64 {
	if budget > 0 && budget < EmbeddedMinTiDBMemoryBytes && totalMem >= EmbeddedMinTiDBMemoryBytes {
		return EmbeddedMinTiDBMemoryBytes
	}
	return budget
}

// ValidateEmbeddedServerMemoryLimit verifies that candidateTiDBBytes fits within
// floor(0.85 * effectiveTotalMem) alongside the active embedded storage engine's
// memory budget. It reads the effective limit fresh (RefreshMemTotal), so a live
// cgroup reduction applies at once. It is a no-op for standalone TiDB or when
// AllowOvercommit is enabled.
func ValidateEmbeddedServerMemoryLimit(candidateTiDBBytes uint64) error {
	embeddedBudgetMu.RLock()
	state := embeddedBudget
	embeddedBudgetMu.RUnlock()

	if !state.active || state.allowOvercommit {
		return nil
	}
	if MemTotal == nil {
		return fmt.Errorf("embedded resource guard (P2): memory hook is not initialized")
	}
	totalMem, err := RefreshMemTotal()
	if err != nil || totalMem == 0 {
		return fmt.Errorf("embedded resource guard (P2): unable to determine container/host memory total")
	}
	if candidateTiDBBytes == 0 {
		return fmt.Errorf(
			"embedded resource guard (P2): tidb_server_memory_limit cannot be disabled (0) while embedded TiKV (%s) is active; configure an explicit limit whose sum with TiKV is <= %.0f%% of %s",
			formatEmbeddedBytesIEC(state.tikvBudgetBytes),
			EmbeddedMaxCombinedMemoryRatio*100,
			formatEmbeddedBytesIEC(totalMem),
		)
	}
	effectiveTiDB := ClampEmbeddedTiDBMinBudget(candidateTiDBBytes, totalMem)
	combined := effectiveTiDB + state.tikvBudgetBytes
	if combined < effectiveTiDB {
		combined = math.MaxUint64
	}
	maxCombined := uint64(math.Floor(EmbeddedMaxCombinedMemoryRatio * float64(totalMem)))
	if combined > maxCombined {
		ratioPct := (float64(combined) / float64(totalMem)) * 100.0
		return fmt.Errorf(
			"embedded resource guard (P2): combined memory budget TiDB (%s) + TiKV (%s) = %s (%.1f%% of %s) exceeds %.0f%% limit (%s)",
			formatEmbeddedBytesIEC(effectiveTiDB),
			formatEmbeddedBytesIEC(state.tikvBudgetBytes),
			formatEmbeddedBytesIEC(combined),
			ratioPct,
			formatEmbeddedBytesIEC(totalMem),
			EmbeddedMaxCombinedMemoryRatio*100,
			formatEmbeddedBytesIEC(maxCombined),
		)
	}
	return nil
}

// MaxSafeEmbeddedServerMemoryLimit computes the largest legal TiDB server memory
// limit (in bytes and decimal string form) that satisfies both TiDB's 512 MiB
// floor and floor(0.85 * effectiveTotalMem) alongside the active embedded
// storage engine budget. It returns (0, "", false) when no embedded budget is
// active, overcommit is allowed, or effective memory has shrunk so far that
// even the 512 MiB TiDB floor plus the engine budget exceeds 85%.
func MaxSafeEmbeddedServerMemoryLimit() (limitBytes uint64, originText string, ok bool) {
	embeddedBudgetMu.RLock()
	state := embeddedBudget
	embeddedBudgetMu.RUnlock()

	if !state.active || state.allowOvercommit || MemTotal == nil {
		return 0, "", false
	}
	totalMem, err := RefreshMemTotal()
	if err != nil || totalMem == 0 {
		return 0, "", false
	}
	maxCombined := uint64(math.Floor(EmbeddedMaxCombinedMemoryRatio * float64(totalMem)))
	if maxCombined <= state.tikvBudgetBytes {
		return 0, "", false
	}
	avail := maxCombined - state.tikvBudgetBytes
	effective := ClampEmbeddedTiDBMinBudget(avail, totalMem)
	if effective == 0 || effective+state.tikvBudgetBytes > maxCombined {
		return 0, "", false
	}
	return effective, fmt.Sprintf("%d", effective), true
}

// EmergencyFloorEmbeddedServerMemoryLimit returns TiDB's minimum emergency
// server memory limit floor (512 MiB, or effectiveTotalMem when totalMem <
// 512 MiB) for cgroup shrink scenarios where even 512 MiB plus the embedded
// storage engine budget exceeds 85% of effectiveTotalMem. It returns (0, "",
// false) when no embedded budget is active or overcommit is allowed.
func EmergencyFloorEmbeddedServerMemoryLimit() (limitBytes uint64, originText string, ok bool) {
	embeddedBudgetMu.RLock()
	state := embeddedBudget
	embeddedBudgetMu.RUnlock()

	if !state.active || state.allowOvercommit {
		return 0, "", false
	}
	floor := EmbeddedMinTiDBMemoryBytes
	if MemTotal != nil {
		if totalMem, err := RefreshMemTotal(); err == nil && totalMem > 0 && totalMem < floor {
			floor = totalMem
		}
	}
	return floor, fmt.Sprintf("%d", floor), true
}

// SetEmbeddedServerMemoryLimitDegraded records whether the currently published
// runtime tidb_server_memory_limit has been degraded below the configured or
// pinned target due to a live cgroup shrink.
func SetEmbeddedServerMemoryLimitDegraded(degraded bool) {
	embeddedBudgetMu.Lock()
	defer embeddedBudgetMu.Unlock()
	if embeddedBudget.active {
		embeddedBudget.runtimeDegraded = degraded
	}
}

// IsEmbeddedServerMemoryLimitDegraded reports whether the currently published
// runtime tidb_server_memory_limit is in a cgroup-shrunk degraded state.
func IsEmbeddedServerMemoryLimitDegraded() bool {
	embeddedBudgetMu.RLock()
	defer embeddedBudgetMu.RUnlock()
	return embeddedBudget.active && embeddedBudget.runtimeDegraded
}

func formatEmbeddedBytesIEC(b uint64) string {
	const (
		kib = 1024
		mib = 1024 * kib
		gib = 1024 * mib
	)
	switch {
	case b >= gib:
		return fmt.Sprintf("%.2fGiB", float64(b)/float64(gib))
	case b >= mib:
		return fmt.Sprintf("%.1fMiB", float64(b)/float64(mib))
	case b >= kib:
		return fmt.Sprintf("%.1fKiB", float64(b)/float64(kib))
	default:
		return fmt.Sprintf("%dB", b)
	}
}

// EmbeddedMemoryLimitStateKey is the mysql.tidb key storing pending and accepted
// cluster-wide tidb_server_memory_limit updates while an embedded engine is active.
const EmbeddedMemoryLimitStateKey = "tidb_one_server_memory_limit_state"

// MaxEmbeddedMemoryLimitStateChars matches mysql.tidb.VARIABLE_VALUE VARCHAR(1024).
const MaxEmbeddedMemoryLimitStateChars = 1024

// DefaultEmbeddedMemoryLimitPendingTTL is the default PD TSO physical age after
// which an unconfirmed pending embedded memory limit entry from an unknown
// (remote node or post-restart) writer exceeds its tentative lease and is
// eligible for reclamation when capacity is reached.
const DefaultEmbeddedMemoryLimitPendingTTL = 30 * time.Second

const embeddedMemoryLimitStateCommentPrefix = "tidb_one_mem_limit_state:seq="

// LocalEmbeddedPendingWriterStatus describes the process-local liveness state
// of a pending embedded memory limit writer identified by OrigCommitTS.
type LocalEmbeddedPendingWriterStatus uint8

const (
	// LocalPendingWriterUnknown indicates OrigCommitTS is not tracked by this
	// process (e.g., a remote TiDB node or a writer from before a process
	// restart).
	LocalPendingWriterUnknown LocalEmbeddedPendingWriterStatus = iota
	// LocalPendingWriterAlive indicates OrigCommitTS belongs to an open, live
	// local session in this process and must not be evicted by TTL.
	LocalPendingWriterAlive
	// LocalPendingWriterClosed indicates OrigCommitTS belonged to a local
	// session in this process that has closed and is provably abandoned.
	LocalPendingWriterClosed
)

var (
	embeddedMemoryLimitPendingTTL atomic.Int64

	localEmbeddedPendingWritersMu sync.Mutex
	localEmbeddedPendingWriters   = make(map[uint64]*atomic.Bool)
)

// FormatEmbeddedMemoryLimitStateComment returns the canonical mysql.tidb
// COMMENT bound to stateSeq so external metadata-only edits while a pending
// tip's CommitTS is still unbound can be detected and fail closed.
func FormatEmbeddedMemoryLimitStateComment(stateSeq uint64) string {
	return fmt.Sprintf("%s%d", embeddedMemoryLimitStateCommentPrefix, stateSeq)
}

// EmbeddedMemoryLimitPendingTTL returns the physical TSO age after which an
// unconfirmed pending embedded memory limit entry is eligible for automatic
// reclamation when pending state capacity is reached.
func EmbeddedMemoryLimitPendingTTL() time.Duration {
	if ns := embeddedMemoryLimitPendingTTL.Load(); ns > 0 {
		return time.Duration(ns)
	}
	return DefaultEmbeddedMemoryLimitPendingTTL
}

// SetEmbeddedMemoryLimitPendingTTLForTest overrides the pending orphan TTL for
// tests and returns a restore function.
func SetEmbeddedMemoryLimitPendingTTLForTest(d time.Duration) func() {
	old := embeddedMemoryLimitPendingTTL.Swap(int64(d))
	return func() {
		embeddedMemoryLimitPendingTTL.Store(old)
	}
}

// RegisterLocalEmbeddedPendingWriter tracks a tentative embedded memory limit
// write created by a live session in this TiDB process so that if the session
// closes without confirming or rolling back, subsequent SET GLOBAL operations
// can provably reclaim its pending slot when capacity is reached.
func RegisterLocalEmbeddedPendingWriter(commitTS uint64, sessionClosed *atomic.Bool) {
	if commitTS == 0 || sessionClosed == nil {
		return
	}
	localEmbeddedPendingWritersMu.Lock()
	localEmbeddedPendingWriters[commitTS] = sessionClosed
	localEmbeddedPendingWritersMu.Unlock()
}

// UnregisterLocalEmbeddedPendingWriter removes commitTS from the process-local
// pending writer registry once it has been confirmed, rolled back, or pruned.
func UnregisterLocalEmbeddedPendingWriter(commitTS uint64) {
	if commitTS == 0 {
		return
	}
	localEmbeddedPendingWritersMu.Lock()
	delete(localEmbeddedPendingWriters, commitTS)
	localEmbeddedPendingWritersMu.Unlock()
}

// UnregisterLocalEmbeddedPendingWriters removes all entries' OrigCommitTS values
// from the process-local pending writer registry.
func UnregisterLocalEmbeddedPendingWriters(entries []PendingEmbeddedMemoryLimitEntry) {
	if len(entries) == 0 {
		return
	}
	localEmbeddedPendingWritersMu.Lock()
	for _, entry := range entries {
		if entry.OrigCommitTS != 0 {
			delete(localEmbeddedPendingWriters, entry.OrigCommitTS)
		}
	}
	localEmbeddedPendingWritersMu.Unlock()
}

// GetLocalEmbeddedPendingWriterStatus returns the 3-state process-local
// liveness status of origCommitTS.
func GetLocalEmbeddedPendingWriterStatus(origCommitTS uint64) LocalEmbeddedPendingWriterStatus {
	if origCommitTS == 0 {
		return LocalPendingWriterUnknown
	}
	localEmbeddedPendingWritersMu.Lock()
	closedFlag, ok := localEmbeddedPendingWriters[origCommitTS]
	localEmbeddedPendingWritersMu.Unlock()
	if !ok || closedFlag == nil {
		return LocalPendingWriterUnknown
	}
	if closedFlag.Load() {
		return LocalPendingWriterClosed
	}
	return LocalPendingWriterAlive
}

// IsLocalEmbeddedPendingWriterAbandoned reports whether commitTS was written by
// a session in this TiDB process that has since called Close().
func IsLocalEmbeddedPendingWriterAbandoned(commitTS uint64) bool {
	return GetLocalEmbeddedPendingWriterStatus(commitTS) == LocalPendingWriterClosed
}

// ReconcileLocalEmbeddedPendingWriters prunes closed local writer entries whose
// OrigCommitTS <= snapshotTS and that are no longer present in an authoritative
// committed mysql.tidb pending snapshot. Live local writers and concurrent
// registrations with OrigCommitTS > snapshotTS are always preserved.
func ReconcileLocalEmbeddedPendingWriters(snapshotTS uint64, activePendingOrigCommitTS []uint64) {
	if snapshotTS == 0 {
		return
	}
	localEmbeddedPendingWritersMu.Lock()
	defer localEmbeddedPendingWritersMu.Unlock()
	if len(localEmbeddedPendingWriters) == 0 {
		return
	}
	var activeSet map[uint64]struct{}
	if len(activePendingOrigCommitTS) > 0 {
		activeSet = make(map[uint64]struct{}, len(activePendingOrigCommitTS))
		for _, ts := range activePendingOrigCommitTS {
			if ts != 0 {
				activeSet[ts] = struct{}{}
			}
		}
	}
	for origTS, closedFlag := range localEmbeddedPendingWriters {
		if origTS > snapshotTS {
			continue
		}
		if closedFlag == nil || !closedFlag.Load() {
			continue
		}
		if activeSet != nil {
			if _, stillPending := activeSet[origTS]; stillPending {
				continue
			}
		}
		delete(localEmbeddedPendingWriters, origTS)
	}
}

// PendingEmbeddedMemoryLimitEntry tracks an in-flight (not yet confirmed)
// SET GLOBAL tidb_server_memory_limit write in commit order.
type PendingEmbeddedMemoryLimitEntry struct {
	OrigKeyHex     string `json:"-"`
	OrigCommitTS   uint64 `json:"ot,omitempty"`
	ActiveKeyHex   string `json:"-"`
	ActiveCommitTS uint64 `json:"at,omitempty"`
	Restored       bool   `json:"rb,omitempty"`
	Val            string `json:"v"`
	Rejected       bool   `json:"rj,omitempty"`
}

type pendingEmbeddedMemoryLimitEntryWire struct {
	OrigKeyB64      string `json:"k,omitempty"`
	ActiveKeyB64    string `json:"a,omitempty"`
	LegacyOrigHex   string `json:"ok,omitempty"`
	LegacyActiveHex string `json:"ak,omitempty"`
	OrigCommitTS    uint64 `json:"ot,omitempty"`
	ActiveCommitTS  uint64 `json:"at,omitempty"`
	Restored        bool   `json:"rb,omitempty"`
	Val             string `json:"v"`
	Rejected        bool   `json:"rj,omitempty"`
}

// MarshalJSON encodes PendingEmbeddedMemoryLimitEntry compactly using
// base64.RawStdEncoding keys and omits ActiveKey when it matches OrigKey so
// clustered and collated keys stay well within mysql.tidb VARCHAR(1024).
func (e PendingEmbeddedMemoryLimitEntry) MarshalJSON() ([]byte, error) {
	wire := pendingEmbeddedMemoryLimitEntryWire{
		OrigCommitTS:   e.OrigCommitTS,
		ActiveCommitTS: e.ActiveCommitTS,
		Restored:       e.Restored,
		Val:            e.Val,
		Rejected:       e.Rejected,
	}
	if e.OrigKeyHex != "" {
		origBytes, err := hex.DecodeString(e.OrigKeyHex)
		if err != nil {
			return nil, fmt.Errorf("invalid embedded memory limit orig key hex: %w", err)
		}
		wire.OrigKeyB64 = base64.RawStdEncoding.EncodeToString(origBytes)
	}
	if e.ActiveKeyHex != "" && !strings.EqualFold(e.ActiveKeyHex, e.OrigKeyHex) {
		activeBytes, err := hex.DecodeString(e.ActiveKeyHex)
		if err != nil {
			return nil, fmt.Errorf("invalid embedded memory limit active key hex: %w", err)
		}
		wire.ActiveKeyB64 = base64.RawStdEncoding.EncodeToString(activeBytes)
	}
	return json.Marshal(wire)
}

// UnmarshalJSON decodes both compact base64 ("k"/"a") and legacy hex ("ok"/"ak")
// pending entry formats and reconstructs ActiveKeyHex = OrigKeyHex when omitted.
func (e *PendingEmbeddedMemoryLimitEntry) UnmarshalJSON(data []byte) error {
	var wire pendingEmbeddedMemoryLimitEntryWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	var origHex string
	switch {
	case wire.OrigKeyB64 != "":
		raw, err := base64.RawStdEncoding.DecodeString(wire.OrigKeyB64)
		if err != nil {
			return fmt.Errorf("invalid embedded memory limit orig key base64: %w", err)
		}
		origHex = hex.EncodeToString(raw)
	case wire.LegacyOrigHex != "":
		raw, err := hex.DecodeString(wire.LegacyOrigHex)
		if err != nil {
			return fmt.Errorf("invalid embedded memory limit legacy orig key hex: %w", err)
		}
		origHex = hex.EncodeToString(raw)
	}
	var activeHex string
	switch {
	case wire.ActiveKeyB64 != "":
		raw, err := base64.RawStdEncoding.DecodeString(wire.ActiveKeyB64)
		if err != nil {
			return fmt.Errorf("invalid embedded memory limit active key base64: %w", err)
		}
		activeHex = hex.EncodeToString(raw)
	case wire.LegacyActiveHex != "":
		raw, err := hex.DecodeString(wire.LegacyActiveHex)
		if err != nil {
			return fmt.Errorf("invalid embedded memory limit legacy active key hex: %w", err)
		}
		activeHex = hex.EncodeToString(raw)
	default:
		activeHex = origHex
	}
	*e = PendingEmbeddedMemoryLimitEntry{
		OrigKeyHex:     origHex,
		OrigCommitTS:   wire.OrigCommitTS,
		ActiveKeyHex:   activeHex,
		ActiveCommitTS: wire.ActiveCommitTS,
		Restored:       wire.Restored,
		Val:            wire.Val,
		Rejected:       wire.Rejected,
	}
	return nil
}

// EmbeddedMemoryLimitPersistState records the last confirmed accepted
// tidb_server_memory_limit baseline together with any in-flight pending writes.
type EmbeddedMemoryLimitPersistState struct {
	StateSeq    uint64                            `json:"seq,omitempty"`
	AcceptedHad bool                              `json:"ah"`
	AcceptedVal string                            `json:"av,omitempty"`
	AcceptedTS  uint64                            `json:"at,omitempty"`
	Pending     []PendingEmbeddedMemoryLimitEntry `json:"pd,omitempty"`
}

// EncodeEmbeddedMemoryLimitPersistState marshals state and enforces the
// mysql.tidb.VARIABLE_VALUE VARCHAR(1024) capacity limit before any SQL write so
// internal SQL can never silently truncate and corrupt the JSON payload.
func EncodeEmbeddedMemoryLimitPersistState(state EmbeddedMemoryLimitPersistState) (string, error) {
	raw, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	encoded := string(raw)
	charCount := utf8.RuneCountInString(encoded)
	if len(encoded) > MaxEmbeddedMemoryLimitStateChars || charCount > MaxEmbeddedMemoryLimitStateChars {
		return "", fmt.Errorf(
			"embedded memory limit pending state capacity exceeded (%d chars / %d bytes > %d max for mysql.tidb.variable_value); retry after concurrent SET GLOBAL completes or abandoned writers expire (%s TTL), or after stopping concurrent SET GLOBAL writers verify mysql.global_variables and delete mysql.tidb row %s",
			charCount,
			len(encoded),
			MaxEmbeddedMemoryLimitStateChars,
			EmbeddedMemoryLimitPendingTTL(),
			EmbeddedMemoryLimitStateKey,
		)
	}
	return encoded, nil
}

func jsonEncodedStringLen(s string) int {
	if s == "" {
		return 0
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return len(s)
	}
	return len(raw)
}

// ValidateEmbeddedMemoryLimitPersistStateCapacity verifies that state fits in
// mysql.tidb.VARIABLE_VALUE (VARCHAR(1024)) both immediately and after worst-case
// subsequent lifecycle expansion (uint64 sequence/timestamp hydration, Restored
// and Rejected flags, confirming the longest JSON-encoded pending value,
// AcceptedHad=false serialization, and non-clustered predecessor ActiveKey
// divergence).
func ValidateEmbeddedMemoryLimitPersistStateCapacity(state EmbeddedMemoryLimitPersistState) error {
	if _, err := EncodeEmbeddedMemoryLimitPersistState(state); err != nil {
		return err
	}
	worst := state
	worst.StateSeq = math.MaxUint64
	// "ah":false is 1 byte longer than "ah":true and has no omitempty, so always
	// budget the false form regardless of AcceptedVal.
	worst.AcceptedHad = false
	worst.AcceptedTS = math.MaxUint64
	longestVal := state.AcceptedVal
	longestJSONLen := jsonEncodedStringLen(longestVal)
	for _, p := range state.Pending {
		if pJSONLen := jsonEncodedStringLen(p.Val); pJSONLen > longestJSONLen {
			longestVal = p.Val
			longestJSONLen = pJSONLen
		}
	}
	worst.AcceptedVal = longestVal
	if len(state.Pending) > 0 {
		worst.Pending = make([]PendingEmbeddedMemoryLimitEntry, len(state.Pending))
		for i, p := range state.Pending {
			cp := p
			cp.OrigCommitTS = math.MaxUint64
			cp.ActiveCommitTS = math.MaxUint64
			cp.Restored = true
			cp.Rejected = true
			longestDiffKeyHex := ""
			if cp.ActiveKeyHex != "" && !strings.EqualFold(cp.ActiveKeyHex, cp.OrigKeyHex) {
				longestDiffKeyHex = cp.ActiveKeyHex
			}
			for j := i + 1; j < len(state.Pending); j++ {
				later := state.Pending[j]
				for _, cand := range []string{later.OrigKeyHex, later.ActiveKeyHex} {
					if cand != "" && !strings.EqualFold(cand, cp.OrigKeyHex) && len(cand) > len(longestDiffKeyHex) {
						longestDiffKeyHex = cand
					}
				}
			}
			if longestDiffKeyHex != "" {
				cp.ActiveKeyHex = longestDiffKeyHex
			}
			worst.Pending[i] = cp
		}
	}
	_, err := EncodeEmbeddedMemoryLimitPersistState(worst)
	return err
}

// DecodeEmbeddedMemoryLimitPersistState parses a non-empty JSON payload from
// mysql.tidb[EmbeddedMemoryLimitStateKey], returning an actionable error if the
// persisted state is malformed.
func DecodeEmbeddedMemoryLimitPersistState(raw string) (EmbeddedMemoryLimitPersistState, error) {
	var state EmbeddedMemoryLimitPersistState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return EmbeddedMemoryLimitPersistState{}, fmt.Errorf(
			"corrupt %s state in mysql.tidb (to recover a pre-existing corrupt row after verifying mysql.global_variables, delete mysql.tidb row %s): %w",
			EmbeddedMemoryLimitStateKey,
			EmbeddedMemoryLimitStateKey,
			err,
		)
	}
	return state, nil
}
