package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	fixture "github.com/bookingcom/carbonapi/prom/cmd/promreader/testdata/release"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"
)

var releaseSmokeBins = flag.String("prom-release-smoke-bin-dir", "", "directory containing the promreader release executable")

func TestPromReleaseSmoke(t *testing.T) {
	if *releaseSmokeBins == "" {
		t.Skip("run make prom-release-smoke to supply the promreader executable")
	}

	dir := t.TempDir()
	history, later, err := fixture.Write(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	partRoot := filepath.Join(dir, "native")
	if err := os.CopyFS(partRoot, os.DirFS("testdata/release/native")); err != nil {
		t.Fatal(err)
	}
	store := releaseOracle(history, later)
	engine := promql.NewEngine(promql.EngineOpts{
		MaxSamples:               100_000,
		Timeout:                  time.Second,
		LookbackDelta:            5 * time.Minute,
		NoStepSubqueryIntervalFn: func(int64) int64 { return time.Minute.Milliseconds() },
		EnableAtModifier:         true,
		EnableNegativeOffset:     true,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
	defer cancel()
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{}}
	t.Cleanup(client.CloseIdleConnections)
	origin := startReleaseReader(t, ctx, client, dir, filepath.Dir(history.Path), partRoot)

	const (
		counter = "release_requests_total"
		gauge   = "release_temperature_celsius"
		rate    = "rate(" + counter + "[5m])"
		grouped = "sum by (job) (" + rate + ")"
		buckets = "histogram_quantile(0.9, sum by (le) (rate(release_duration_seconds_bucket[5m])))"
		info    = "rate(" + gauge + "[5m])"
		old     = fixture.Cutover - 15*fixture.Minute
		recent  = fixture.Cutover + 15*fixture.Minute
	)
	for _, tc := range []struct {
		name, expr string
		at         int64
	}{
		{"history counter", counter, old},
		{"native counter", counter, recent},
		{"counter reset", rate, fixture.Start + 62*fixture.Minute},
		{"history rate", rate, old},
		{"native rate", rate, recent},
		{"group by", grouped, recent},
		{"history histogram", buckets, old},
		{"native histogram", buckets, recent},
		{"rate across cutover", rate, fixture.Cutover + fixture.Minute},
		{"gauge rate info", info, recent},
		{"scalar", "scalar(sum(" + gauge + "))", old + 123},
		{"empty vector", "release_missing", recent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := url.Values{"query": {tc.expr}, "time": {releaseTime(tc.at)}}
			want := releaseQueryAnswer(t, ctx, engine, store, tc.expr, tc.at, 0)
			checkReleaseResponse(t, ctx, client, origin, "query", args, http.StatusOK, want, true)
		})
	}
	for _, tc := range []struct {
		name, expr string
		start, end int64
	}{
		{"range history rate", rate, old, old + 5*fixture.Minute},
		{"range native rate", rate, recent, recent + 5*fixture.Minute},
		{"range rate across cutover", rate, old, recent},
		{"range history group by", grouped, old, old + 5*fixture.Minute},
		{"range native group by", grouped, recent, recent + 5*fixture.Minute},
		{"range gauges across cutover", gauge, old, recent},
		{"range histogram across cutover", buckets, old, recent},
		{"range gauge rate info", info, recent, recent + 5*fixture.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := url.Values{"query": {tc.expr}, "start": {releaseTime(tc.start)}, "end": {releaseTime(tc.end)}, "step": {"60"}}
			want := releaseQueryAnswer(t, ctx, engine, store, tc.expr, tc.start, tc.end)
			checkReleaseResponse(t, ctx, client, origin, "query_range", args, http.StatusOK, want, true)
		})
	}

	for _, tc := range []struct {
		name       string
		start, end int64
		match      string
	}{
		{"history", old, old + fixture.Minute, gauge},
		{"native", recent, recent + fixture.Minute, gauge},
		{"both sources", old, recent, `{__name__=~"release_.+"}`},
	} {
		for _, path := range []string{"series", "labels", "label/instance/values"} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				args := url.Values{"match[]": {tc.match}, "start": {releaseTime(tc.start)}, "end": {releaseTime(tc.end)}}
				want := releaseDiscoveryAnswer(t, ctx, store, path, tc.match, tc.start, tc.end)
				checkReleaseResponse(t, ctx, client, origin, path, args, http.StatusOK, want, false)
			})
		}
	}
	t.Run("query exceeds tenant limit", func(t *testing.T) {
		args := url.Values{"query": {"rate(" + counter + "[4h])"}, "time": {releaseTime(recent)}}
		// Stock Prometheus has no tenant query-length policy. Pin the public
		// policy response independently from the engine-backed success cases.
		want := map[string]any{
			"status":    "error",
			"errorType": "execution",
			"error":     "the query exceeded the max_query_length limit (limit: 3h0m0s) (err-mimir-max-query-length)",
		}
		checkReleaseResponse(t, ctx, client, origin, "query", args, http.StatusUnprocessableEntity, releaseJSON(t, want), false)
	})
}

func releaseTime(ms int64) string {
	return time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)
}

func releaseOracle(blocks ...fixture.Block) storage.Queryable {
	return storage.QueryableFunc(func(mint, maxt int64) (storage.Querier, error) {
		return &storage.MockQuerier{
			SelectMockFunction: func(_ bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
				start, end := mint, maxt
				if hints != nil {
					start, end = max(start, hints.Start), min(end, hints.End)
				}
				var sources []storage.SeriesSet
				for _, block := range blocks {
					source := &releaseSeriesSet{}
					for _, series := range block.Series {
						ls := series.Labels()
						if slices.ContainsFunc(matchers, func(m *labels.Matcher) bool { return !m.Matches(ls.Get(m.Name)) }) {
							continue
						}
						it := series.Iterator(nil)
						if it.Seek(start) != chunkenc.ValNone && it.AtT() <= end {
							source.series = append(source.series, series)
						}
					}
					sources = append(sources, source)
				}
				return storage.NewMergeSeriesSet(sources, 0, storage.ChainedSeriesMerge)
			},
		}, nil
	})
}

type releaseSeriesSet struct {
	series []storage.Series
	next   int
}

func (s *releaseSeriesSet) Next() bool {
	s.next++
	return s.next <= len(s.series)
}

func (s *releaseSeriesSet) At() storage.Series                { return s.series[s.next-1] }
func (s *releaseSeriesSet) Err() error                        { return nil }
func (s *releaseSeriesSet) Warnings() annotations.Annotations { return nil }

func releaseQueryAnswer(t *testing.T, ctx context.Context, engine *promql.Engine, store storage.Queryable, expr string, start, end int64) []byte {
	t.Helper()
	opts := promql.NewPrometheusQueryOpts(false, 0)
	var query promql.Query
	var err error
	if end == 0 {
		query, err = engine.NewInstantQuery(ctx, store, opts, expr, time.UnixMilli(start))
	} else {
		query, err = engine.NewRangeQuery(ctx, store, opts, expr, time.UnixMilli(start), time.UnixMilli(end), time.Minute)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer query.Close()
	result := query.Exec(ctx)
	if result.Err != nil {
		t.Fatalf("Prometheus oracle: %v", result.Err)
	}
	warnings, infos := result.Warnings.AsStrings(expr, 0, 0)
	data := map[string]any{"resultType": result.Value.Type(), "result": result.Value}
	answer := map[string]any{"status": "success", "data": data}
	if len(warnings) != 0 {
		answer["warnings"] = warnings
	}
	if len(infos) != 0 {
		answer["infos"] = infos
	}
	return releaseJSON(t, answer)
}

func releaseDiscoveryAnswer(t *testing.T, ctx context.Context, store storage.Queryable, path, match string, start, end int64) []byte {
	t.Helper()
	matchers, err := parser.NewParser(parser.Options{}).ParseMetricSelector(match)
	if err != nil {
		t.Fatal(err)
	}
	q, err := store.Querier(start, end)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := q.Close(); err != nil {
			t.Error(err)
		}
	}()
	set := q.Select(ctx, true, &storage.SelectHints{Start: start, End: end, Func: "series"}, matchers...)
	series := []labels.Labels{}
	values := make(map[string]struct{})
	for set.Next() {
		ls := set.At().Labels()
		switch path {
		case "series":
			series = append(series, ls)
		case "labels":
			ls.Range(func(label labels.Label) { values[label.Name] = struct{}{} })
		case "label/instance/values":
			if ls.Has("instance") {
				values[ls.Get("instance")] = struct{}{}
			}
		default:
			t.Fatalf("unknown discovery route %q", path)
		}
	}
	if err := set.Err(); err != nil {
		t.Fatalf("Prometheus discovery oracle: %v", err)
	}
	var data any = series
	if path != "series" {
		list := slices.Sorted(maps.Keys(values))
		if list == nil {
			list = []string{}
		}
		data = list
	}
	return releaseJSON(t, map[string]any{"status": "success", "data": data})
}

func releaseJSON(t *testing.T, response map[string]any) []byte {
	t.Helper()
	body, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func checkReleaseResponse(t *testing.T, ctx context.Context, client *http.Client, origin, path string, args url.Values, status int, want []byte, query bool) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/prometheus/api/v1/"+path+"?"+args.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Scope-OrgID", fixture.Tenant)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(res.Body)
	if err := errors.Join(err, res.Body.Close()); err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != status {
		t.Fatalf("HTTP %d, want %d: %s", res.StatusCode, status, body)
	}
	if !reflect.DeepEqual(releaseDecoded(t, body, query), releaseDecoded(t, want, query)) {
		t.Fatalf("response differs from expected\n got: %s\nwant: %s", body, want)
	}
}

func releaseDecoded(t *testing.T, body []byte, query bool) map[string]any {
	t.Helper()
	var response map[string]any
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decode response: %v: %s", err, body)
	}
	for _, key := range []string{"warnings", "infos"} {
		if raw, ok := response[key]; ok {
			messages, ok := raw.([]any)
			if !ok {
				t.Fatalf("invalid %s: %v", key, raw)
			}
			set := make(map[string]struct{}, len(messages))
			for _, message := range messages {
				text, ok := message.(string)
				if !ok {
					t.Fatalf("invalid %s message: %v", key, message)
				}
				set[text] = struct{}{}
			}
			delete(response, key)
			if len(set) != 0 {
				response[key] = set
			}
		}
	}
	if query {
		releaseDecodeQuery(t, response["data"])
	}
	return response
}

func releaseDecodeQuery(t *testing.T, raw any) {
	t.Helper()
	data, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("invalid query data: %v", raw)
	}
	switch data["resultType"] {
	case "scalar":
		data["result"] = releasePointBits(t, data["result"])
	case "vector", "matrix":
		rows, ok := data["result"].([]any)
		if !ok {
			t.Fatalf("invalid query result: %v", data["result"])
		}
		for _, row := range rows {
			series, ok := row.(map[string]any)
			if !ok {
				t.Fatalf("invalid series: %v", row)
			}
			if data["resultType"] == "vector" {
				series["value"] = releasePointBits(t, series["value"])
			} else {
				points, ok := series["values"].([]any)
				if !ok {
					t.Fatalf("invalid series values: %v", series["values"])
				}
				for i, point := range points {
					points[i] = releasePointBits(t, point)
				}
			}
		}
	default:
		t.Fatalf("unexpected result type: %v", data["resultType"])
	}
}

func releasePointBits(t *testing.T, raw any) [2]uint64 {
	t.Helper()
	point, ok := raw.([]any)
	if !ok || len(point) != 2 {
		t.Fatalf("invalid sample: %v", raw)
	}
	ts, timeOK := point[0].(float64)
	value, valueOK := point[1].(string)
	if !timeOK || !valueOK {
		t.Fatalf("invalid sample fields: %v", point)
	}
	v, err := strconv.ParseFloat(value, 64)
	if err != nil {
		t.Fatal(err)
	}
	return [2]uint64{math.Float64bits(ts), math.Float64bits(v)}
}

func startReleaseReader(t *testing.T, ctx context.Context, client *http.Client, dir, bucket, partRoot string) string {
	t.Helper()
	bin, err := filepath.Abs(filepath.Join(*releaseSmokeBins, "promreader"))
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer reservation.Close()
	address := reservation.Addr().String()
	frontend := writeConfig(t, dir, "reader.yaml", releaseConfig(t, "reader.yaml", address, fixture.Tenant))
	backend := writeConfig(t, dir, "backend.toml", releaseConfig(t, "backend.toml", partRoot, fixture.Tenant, bucket, fixture.Cutover))

	logFile, err := os.Create(filepath.Join(dir, "promreader.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	ctx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, bin, "-config", frontend, "-inproc-backend", backend)
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = time.Second
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Logf("started promreader PID %d on %s", cmd.Process.Pid, address)
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		t.Logf("reaped promreader PID %d", cmd.Process.Pid)
		if waitErr != nil && !errors.Is(waitErr, context.Canceled) {
			t.Errorf("promreader PID %d: %v", cmd.Process.Pid, waitErr)
		}
		if t.Failed() {
			log, err := os.ReadFile(logFile.Name())
			if err == nil && len(log) > 0 {
				t.Logf("promreader log:\n%s", log)
			}
		}
	})

	origin := "http://" + address
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/ready", nil)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := client.Do(req); err == nil {
			_ = res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return origin
			}
		}
		select {
		case <-done:
			t.Fatalf("promreader exited before readiness: %v", waitErr)
		case <-ctx.Done():
			t.Fatalf("promreader readiness: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func releaseConfig(t *testing.T, name string, args ...any) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", "release", name))
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(string(body), args...)
}
