// Package releasefixture generates only artificial samples for the release smoke.
package releasefixture

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

const (
	Tenant  = "release-smoke"
	Start   = 1704067200000 // 2024-01-01 00:00 UTC
	Minute  = 60_000
	Cutover = Start + 120*Minute
	End     = Cutover + 30*Minute
)

// Block holds the source path and the same samples in memory for the oracle.
type Block struct {
	Path   string
	Series []storage.Series
}

// Write creates the history tenant bucket and the later TSDB source block.
func Write(ctx context.Context, dir string) (history, later Block, err error) {
	bucket := filepath.Join(dir, "bucket", Tenant)
	history, err = writeBlock(ctx, bucket, "00000000000000000000000001", Start, Cutover, "archive", "west")
	if err != nil {
		return history, later, err
	}
	indexFile, err := os.Create(filepath.Join(bucket, "bucket-index.json.gz"))
	if err != nil {
		return history, later, err
	}
	gz := gzip.NewWriter(indexFile)
	_, err = fmt.Fprintf(gz, `{"version":1,"updated_at":%d,"blocks":[{"block_id":%q,"min_time":%d,"max_time":%d}],"block_deletion_marks":[]}`,
		time.Now().Unix(), filepath.Base(history.Path), Start, Cutover)
	if err := errors.Join(err, gz.Close(), indexFile.Close()); err != nil {
		return history, later, err
	}
	later, err = writeBlock(ctx, filepath.Join(dir, "native-source"), "00000000000000000000000002", Cutover, End, "recent", "east")
	return history, later, err
}

type seriesSpec struct {
	labels labels.Labels
	value  func(int64) float64
}

func specs(phase, site string) []seriesSpec {
	series := []seriesSpec{
		{labels.FromStrings("__name__", "release_requests_total", "job", "api", "instance", "shared"), func(i int64) float64 { return float64(i%60) * 7 }},
		{labels.FromStrings("__name__", "release_requests_total", "job", "worker", "instance", "shared"), func(i int64) float64 { return float64(i) * 11 }},
		{labels.FromStrings("__name__", "release_temperature_celsius", "job", "api", "instance", "shared"), func(i int64) float64 { return 16 + float64(i%17)/8 }},
		{labels.FromStrings("__name__", "release_temperature_celsius", "job", "api", "instance", phase, "site", site), func(i int64) float64 { return -3 + float64(i%11)/4 }},
		{labels.FromStrings("__name__", "release_duration_seconds_bucket", "job", "api", "le", "0.1"), func(i int64) float64 { return float64(i) * 2 }},
		{labels.FromStrings("__name__", "release_duration_seconds_bucket", "job", "api", "le", "0.5"), func(i int64) float64 { return float64(i) * 5 }},
		{labels.FromStrings("__name__", "release_duration_seconds_bucket", "job", "api", "le", "+Inf"), func(i int64) float64 { return float64(i) * 6 }},
		{labels.FromStrings("__name__", "release_duration_seconds_count", "job", "api"), func(i int64) float64 { return float64(i) * 6 }},
		{labels.FromStrings("__name__", "release_duration_seconds_sum", "job", "api"), func(i int64) float64 { return float64(i) * 1.75 }},
	}
	slices.SortFunc(series, func(a, b seriesSpec) int { return labels.Compare(a.labels, b.labels) })
	return series
}

func writeBlock(ctx context.Context, dir, id string, start, end int64, phase, site string) (block Block, err error) {
	path := filepath.Join(dir, id)
	chunkDir := filepath.Join(path, "chunks")
	if err := os.MkdirAll(chunkDir, 0700); err != nil {
		return block, err
	}
	chunkWriter, err := chunks.NewWriter(chunkDir, chunks.WithSegmentSize(64<<10))
	if err != nil {
		return block, err
	}
	defer func() { err = errors.Join(err, chunkWriter.Close()) }()
	indexWriter, err := index.NewWriter(ctx, filepath.Join(path, "index"))
	if err != nil {
		return block, err
	}
	defer func() { err = errors.Join(err, indexWriter.Close()) }()

	series := specs(phase, site)
	symbols := make(map[string]struct{})
	for _, row := range series {
		row.labels.Range(func(label labels.Label) {
			symbols[label.Name] = struct{}{}
			symbols[label.Value] = struct{}{}
		})
	}
	for _, s := range slices.Sorted(maps.Keys(symbols)) {
		if err := indexWriter.AddSymbol(s); err != nil {
			return block, err
		}
	}
	var sampleCount int
	for i, row := range series {
		chunk := chunkenc.NewXORChunk()
		app, err := chunk.Appender()
		if err != nil {
			return block, err
		}
		for ts := start; ts < end; ts += Minute {
			app.Append(0, ts, row.value((ts-Start)/Minute))
		}
		chunk.Compact()
		sampleCount += chunk.NumSamples()
		meta := []chunks.Meta{{MinTime: start, MaxTime: end - Minute, Chunk: chunk}}
		if err := chunkWriter.WriteChunks(meta...); err != nil {
			return block, err
		}
		if err := indexWriter.AddSeries(storage.SeriesRef(i+1), row.labels, meta...); err != nil {
			return block, err
		}
		block.Series = append(block.Series, &storage.SeriesEntry{Lset: row.labels, SampleIteratorFn: chunk.Iterator})
	}

	meta := map[string]any{
		"ulid": id, "version": 1, "minTime": start, "maxTime": end,
		"stats":      map[string]int{"numSamples": sampleCount, "numSeries": len(series), "numChunks": len(series)},
		"compaction": map[string]any{"level": 1, "sources": []string{id}},
		"thanos":     map[string]any{"version": 1, "segment_files": []string{"000001"}},
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return block, err
	}
	block.Path = path
	return block, os.WriteFile(filepath.Join(path, "meta.json"), data, 0600)
}
