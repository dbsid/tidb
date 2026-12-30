// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package globalsort

import (
	"bytes"
	"context"
	"encoding/hex"
	goerrors "errors"
	"io"
	"time"

	"github.com/docker/go-units"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ingestor/simplesst"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// in readAllData, expected concurrency less than this value will not use
// concurrent reader.
var readAllDataConcThreshold = uint64(4)

func readAllData(
	ctx context.Context,
	store storeapi.Storage,
	dataFiles, statsFiles []string,
	startKey, endKey []byte,
	startOffsets, estimatedEndOffsets []uint64,
	smallBlockBufPool *membuf.Pool,
	largeBlockBufPool *membuf.Pool,
	output *memKVsAndBuffers,
) error {
	readConn := min(1000, len(dataFiles))
	budget := smallBlockBufPool.MemoryLimit()
	if budget > 0 {
		// Reserve space for each reader's 1 MiB block, bookkeeping and
		// additional data. Hotspot prefetch shares the same limiter.
		readConn = min(readConn, max(1, budget/(2*smallBlockSize)))
	}
	if output.retry != nil {
		readConn = 1
	}
	for {
		err := readAllDataOnce(ctx, store, dataFiles, statsFiles, startKey, endKey,
			startOffsets, estimatedEndOffsets, smallBlockBufPool, largeBlockBufPool, output, readConn)
		if readConn <= 1 || !goerrors.Is(err, simplesst.ErrKVExceedsReadLimit) {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// The failed attempt released all readers and partial buffers. Keep
		// the whole batch and its original offsets, but give each remaining
		// reader a larger share of the same decode budget.
		readConn = (readConn + 1) / 2
	}
}

func readAllDataOnce(
	ctx context.Context,
	store storeapi.Storage,
	dataFiles, statsFiles []string,
	startKey, endKey []byte,
	startOffsets, estimatedEndOffsets []uint64,
	smallBlockBufPool *membuf.Pool,
	largeBlockBufPool *membuf.Pool,
	output *memKVsAndBuffers,
	readConn int,
) (err error) {
	task := log.BeginTask(logutil.Logger(ctx), "read all data")
	task.Info("arguments",
		zap.Int("data-file-count", len(dataFiles)),
		zap.Int("readers", readConn),
		zap.Int("stat-file-count", len(statsFiles)),
		zap.String("start-key", hex.EncodeToString(startKey)),
		zap.String("end-key", hex.EncodeToString(endKey)),
	)
	defer func() {
		if err != nil {
			output.kvs = nil
			output.kvsPerFile = nil
			for _, b := range output.memKVBuffers {
				b.Destroy()
			}
			output.memKVBuffers = nil
			output.size = 0
			output.droppedSize = 0
			output.droppedSizePerFile = nil
		} else {
			// try to fix a bug that the memory is retained in http2 package
			if gcs, ok := store.(*objstore.GCSStorage); ok {
				err = gcs.Reset(ctx)
			}
		}
		if errors.Cause(err) == membuf.ErrCannotAcquireMemory {
			task.End(zap.DebugLevel, err)
		} else {
			task.End(zap.ErrorLevel, err)
		}
	}()

	budget := smallBlockBufPool.MemoryLimit()
	if retry := output.retry; retry != nil {
		retry.nextOffsets = append([]uint64(nil), startOffsets...)
		retry.splitKey = nil
		retry.sawStart = false
	}
	// NextKV may need a temporary copy of the whole payload before the
	// destination buffer acquires its quota. Bound that peak across files.
	maxKVBytes := 0
	if budget > 0 && readConn > 1 {
		maxKVBytes = budget / (2 * readConn)
	}
	concurrences := make([]uint64, len(statsFiles))
	totalFileSize := uint64(0)
	bufSize := uint64(simplesst.ConcurrentReaderBufferSizePerConc)
	for i := range statsFiles {
		size := max(estimatedEndOffsets[i], startOffsets[i]) - startOffsets[i]
		totalFileSize += size
		expectedConc := size / bufSize
		// let the stat internals cover the [startKey, endKey) since the offsets
		// always point to a position that is less than or equal to the key.
		expectedConc += 1

		if output.retry != nil {
			expectedConc = 1
		} else if budget > 0 {
			expectedConc = min(expectedConc, uint64(budget/2/max(1, readConn))/bufSize)
		}
		if expectedConc >= readAllDataConcThreshold {
			concurrences[i] = expectedConc
		} else {
			concurrences[i] = 1
		}
		if expectedConc > 1 {
			logutil.Logger(ctx).Info("found hotspot file in readAllData",
				zap.String("filename", statsFiles[i]),
				zap.Uint64("startOffset", startOffsets[i]),
				zap.Uint64("endOffset", estimatedEndOffsets[i]),
				zap.Uint64("expectedConc", expectedConc),
				zap.Uint64("concurrency", concurrences[i]),
			)
		}
	}
	logutil.Logger(ctx).Info("estimated file size of this range group",
		zap.String("totalSize", units.BytesSize(float64(totalFileSize))))

	eg, egCtx := util.NewErrorGroupWithRecoverWithCtx(ctx)
	taskCh := make(chan int)
	output.memKVBuffers = make([]*membuf.Buffer, readConn*2)
	for readIdx := range readConn {
		eg.Go(func() error {
			output.memKVBuffers[readIdx] = smallBlockBufPool.NewBuffer()
			output.memKVBuffers[readIdx+readConn] = largeBlockBufPool.NewBuffer()
			smallBlockBuf := output.memKVBuffers[readIdx]
			largeBlockBuf := output.memKVBuffers[readIdx+readConn]

			for {
				select {
				case <-egCtx.Done():
					return egCtx.Err()
				case fileIdx, ok := <-taskCh:
					if !ok {
						return nil
					}
					if output.retry != nil && startOffsets[fileIdx] == fileExhausted {
						continue
					}
					err2 := readOneFile(
						egCtx,
						fileIdx,
						store,
						dataFiles[fileIdx],
						startKey,
						endKey,
						startOffsets[fileIdx],
						concurrences[fileIdx],
						maxKVBytes,
						smallBlockBuf,
						largeBlockBuf,
						output,
					)
					if err2 != nil {
						return errors.Annotatef(err2, "failed to read file %s", dataFiles[fileIdx])
					}
				}
			}
		})
	}

	for fileIdx := range dataFiles {
		select {
		case <-egCtx.Done():
			return eg.Wait()
		case taskCh <- fileIdx:
		}
	}
	close(taskCh)
	return eg.Wait()
}

const fileExhausted = ^uint64(0)

func readOneFile(
	ctx context.Context,
	fileIdx int,
	storage storeapi.Storage,
	dataFile string,
	startKey, endKey []byte,
	startOffset uint64,
	concurrency uint64,
	maxKVBytes int,
	smallBlockBuf *membuf.Buffer,
	largeBlockBuf *membuf.Buffer,
	output *memKVsAndBuffers,
) error {
	readAndSortDurHist := metrics.GlobalSortReadFromCloudStorageDuration.WithLabelValues("read_one_file")

	ts := time.Now()

	rd, err := simplesst.NewKVReader(ctx, dataFile, storage, startOffset, 64*1024)
	if err != nil {
		return err
	}
	defer func() {
		_ = rd.Close()
	}()
	if concurrency > 1 {
		rd.EnableConcurrentRead(
			storage,
			dataFile,
			int(concurrency),
			simplesst.ConcurrentReaderBufferSizePerConc,
			largeBlockBuf,
		)
		err = rd.SwitchConcurrentMode(true)
		if err != nil {
			return err
		}
	}

	var kvs []simplesst.KVPair
	size := 0
	droppedSize := 0

	for {
		k, v, err := rd.NextKVWithLimit(maxKVBytes)
		if err != nil {
			if goerrors.Is(err, io.EOF) {
				if output.retry != nil {
					output.retry.nextOffsets[fileIdx] = fileExhausted
				}
				break
			}
			return errors.Trace(err)
		}
		if bytes.Compare(k, endKey) >= 0 {
			break
		}
		if output.retry != nil {
			output.retry.nextOffsets[fileIdx] += uint64(2*simplesst.LengthBytes + len(k) + len(v))
		}
		if bytes.Compare(k, startKey) < 0 {
			droppedSize += len(k) + len(v)
			continue
		}
		if retry := output.retry; retry != nil && retry.consumeDuplicate != nil {
			if err := retry.consumeDuplicate(k, v); err != nil {
				return err
			}
			continue
		}
		pair, err := copyKVToBuffer(smallBlockBuf, k, v)
		if err != nil {
			if retry := output.retry; retry != nil {
				// Retry reads files serially. A later file can start
				// before every key already read in earlier files.
				pivot := k
				if bytes.Equal(pivot, startKey) {
					for _, file := range output.kvsPerFile {
						if len(file) > 0 && bytes.Compare(file[len(file)-1].Key, pivot) > 0 {
							pivot = file[len(file)-1].Key
						}
					}
				}
				retry.splitKey = bytes.Clone(pivot)
			}
			return err
		}
		if retry := output.retry; retry != nil && bytes.Equal(k, startKey) {
			retry.sawStart = true
		}
		kvs = append(kvs, pair)
		size += len(k) + len(v)
	}
	readAndSortDurHist.Observe(time.Since(ts).Seconds())
	output.mu.Lock()
	output.kvsPerFile = append(output.kvsPerFile, kvs)
	output.size += size
	output.droppedSizePerFile = append(output.droppedSizePerFile, droppedSize)
	output.mu.Unlock()
	return nil
}

func copyKVToBuffer(b *membuf.Buffer, k, v []byte) (simplesst.KVPair, error) {
	if len(k)+len(v) > smallBlockSize {
		// Reserve an oversized entry as a unit. Allocating the key first
		// could keep its value from ever acquiring the full pool.
		buf, err := b.TryAllocBytes(len(k) + len(v))
		if err != nil {
			return simplesst.KVPair{}, err
		}
		copy(buf, k)
		copy(buf[len(k):], v)
		return simplesst.KVPair{Key: buf[:len(k):len(k)], Value: buf[len(k):]}, nil
	}
	// Account for both slice headers on the small-record path.
	key, err := b.TryAddBytes(k)
	if err != nil {
		return simplesst.KVPair{}, err
	}
	val, err := b.TryAddBytes(v)
	return simplesst.KVPair{Key: key, Value: val}, err
}

// ReadKVFilesAsync reads multiple KV files asynchronously and sends the KV pairs
// to the returned channel, the channel will be closed when finish read.
func ReadKVFilesAsync(ctx context.Context, eg *util.ErrorGroupWithRecover,
	store storeapi.Storage, files []string) chan *simplesst.KVPair {
	pairCh := make(chan *simplesst.KVPair)
	eg.Go(func() error {
		defer close(pairCh)
		for _, file := range files {
			if err := readOneKVFile2Ch(ctx, store, file, pairCh); err != nil {
				return errors.Trace(err)
			}
		}
		return nil
	})
	return pairCh
}

func readOneKVFile2Ch(ctx context.Context, store storeapi.Storage, file string, outCh chan *simplesst.KVPair) error {
	reader, err := simplesst.NewKVReader(ctx, file, store, 0, 3*simplesst.DefaultReadBufferSize)
	if err != nil {
		return err
	}
	// if we successfully read all data, it's ok to ignore the error of Close
	//nolint: errcheck
	defer reader.Close()
	for {
		key, val, err := reader.NextKV()
		if err != nil {
			if goerrors.Is(err, io.EOF) {
				break
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case outCh <- &simplesst.KVPair{
			Key:   bytes.Clone(key),
			Value: bytes.Clone(val),
		}:
		}
	}
	return nil
}
