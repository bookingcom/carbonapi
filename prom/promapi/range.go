package promapi

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

// QueryRange executes a GET or form POST to /api/v1/query_range.
func (a *API) QueryRange(w http.ResponseWriter, r *http.Request) {
	a.queryRange(w, r, false)
}

func (a *API) queryRange(w http.ResponseWriter, r *http.Request, frontend bool) {
	a.serveQuery(w, r, frontend, true)
}

func (a *API) evaluateRange(w http.ResponseWriter, r *http.Request, q queryable, frontend bool, cutoff time.Time) {
	limit, ok := queryResultLimits.read(w, r, frontend)
	if !ok {
		return
	}
	start, end, step, err := rangeParams(r.Form, frontend)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_data", err)
		return
	}
	if maxPoints := a.limits.MaxPoints; maxPoints > 0 && rangeIntervals(start, end, step) >= int64(maxPoints) {
		a.writeEvaluationError(w, exceededQueryLimit("max_points_per_query", "max-points-per-query", maxPoints))
		return
	}
	ctx, cancel, opts := a.queryOptions(w, r, frontend)
	if opts == nil {
		return
	}
	defer cancel()

	expression, err := a.queryExpression(r.Form.Get("query"), q, frontend, end.Sub(start))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_data", err)
		return
	}
	if !cutoff.IsZero() {
		if end.Before(cutoff) {
			a.writeExpiredQuery(w, r)
			return
		}
		if start.Before(cutoff) {
			start = cutoff
		}
	}
	strictSplit := frontend && a.engineMode == "strict" && a.splitInterval > 0
	var parts []rangeSplit
	if strictSplit {
		start, end = time.UnixMilli(start.UnixMilli()), time.UnixMilli(end.UnixMilli())
		parts = frontendRangeSplits(start.UnixMilli(), end.UnixMilli(), step.Milliseconds(), a.splitInterval.Milliseconds())
	}
	query, err := a.engine.NewRangeQuery(ctx, q, opts, expression, start, end, step)
	if err != nil {
		writeInvalidParam(w, "query", a.rangeExpressionError(expression, err))
		return
	}
	defer query.Close()
	stmt := query.Statement().(*parser.EvalStmt)

	if err := a.validateQuery(stmt, frontend, r.Form.Get("lookback_delta") != ""); err != nil {
		a.writeEvaluationError(w, err)
		return
	}
	release, ok := a.admit(w, ctx, q.tenant, true)
	if !ok {
		return
	}
	defer release()
	format := negotiateQueryFormat(strings.Join(r.Header.Values("Accept"), ","))
	cache := len(q.sources) == 0 && q.lookbackCutoff == 0 && a.resultsCache != nil && a.limits.MaxEstimatedMemoryConsumptionPerQuery == 0 && a.limits.MaxFetchedChunkBytes == 0 &&
		format != queryUnsupported && limit == 0 && (frontend || r.Form.Get("timeout") == "") &&
		!queryCacheDisabled(r) && cacheableRangeExpression(stmt.Expr)
	var result *promql.Result
	if strictSplit {
		if len(parts) > 1 || parts[0].end != end.UnixMilli() {
			anchored, err := a.anchorFrontendRange(expression, start.UnixMilli(), end.UnixMilli())
			if err != nil {
				writeInvalidParam(w, "query", err)
				return
			}
			matrix, warnings, infos, err := a.evalFrontendSplits(ctx, q, opts, anchored, step, parts, cache)
			if err != nil {
				a.writeEvaluationError(w, err)
				return
			}
			value, _ := limitQueryResult(matrix, limit)
			writeQueryValue(w, value, warnings, infos, format, frontend)
			return
		}
	} else {
		result = a.splitRange(ctx, q, opts, expression, query, frontend, cache)
	}
	split := result != nil
	if !split {
		result = a.evalRangeExtent(ctx, q, query, expression, cache, frontend)
	}
	// Mimir's split/cache middleware merges even a single query extent.
	if frontend && (a.splitInterval > 0 || a.resultsCache != nil) {
		if matrix, ok := result.Value.(promql.Matrix); ok {
			sortFrontendMatrix(matrix)
		}
	}
	var positions map[string]string
	if strictSplit && result.Err == nil && len(result.Warnings) != 0 && format != queryUnsupported {
		// With the original bounds, the engine already resolves relative @
		// correctly. Keep its cached query text and translate annotation positions.
		positions = a.anchoredRangePositions(expression, start.UnixMilli(), end.UnixMilli())
	}
	a.writeQueryResultWithPositions(w, result, expression, limit, format, frontend, frontend && !split, strictAnnotationExpr(query), positions)
}

func sortFrontendMatrix(matrix promql.Matrix) {
	if len(matrix) < 2 {
		return
	}
	type keyedSeries struct {
		key    string
		series promql.Series
	}
	ordered := make([]keyedSeries, len(matrix))
	for i, series := range matrix {
		ordered[i] = keyedSeries{key: mimirLabelKey(series.Metric), series: series}
	}
	slices.SortFunc(ordered, func(a, b keyedSeries) int {
		return strings.Compare(a.key, b.key)
	})
	for i, item := range ordered {
		matrix[i] = item.series
	}
}

// Mimir sorts encoded label sets in the frontend matrix merge and the
// distributor exemplar response. A separator sorts after any UTF-8 byte in
// a label, so this order can differ from labels.Compare for label prefixes.
func mimirLabelKey(ls labels.Labels) string {
	var b []byte
	ls.Range(func(l labels.Label) {
		b = append(b, 0xff)
		b = append(b, l.Name...)
		b = append(b, 0xff)
		b = append(b, l.Value...)
	})
	return string(b)
}

func rangeParams(form url.Values, frontend bool) (time.Time, time.Time, time.Duration, error) {
	parseBound := func(name string) (time.Time, error) {
		value := form.Get(name)
		if frontend && value == "" {
			return time.Time{}, fmt.Errorf("missing required parameter %q", name)
		}
		t, err := parseRangeTime(value)
		if err != nil {
			return time.Time{}, invalidParam(name, err)
		}
		return t, nil
	}
	start, err := parseBound("start")
	if err != nil {
		return time.Time{}, time.Time{}, 0, err
	}
	end, err := parseBound("end")
	if err != nil {
		return time.Time{}, time.Time{}, 0, err
	}
	if end.Before(start) {
		return time.Time{}, time.Time{}, 0, invalidParam("end", errors.New("end timestamp must not be before start time"))
	}
	step, err := parseDuration(form.Get("step"))
	if err != nil {
		return time.Time{}, time.Time{}, 0, invalidParam("step", err)
	}
	// The stock evaluator steps in whole milliseconds. Reject a step that
	// becomes zero, and apply the resolution limit to its actual step grid.
	step = step.Truncate(time.Millisecond)
	if step <= 0 {
		return time.Time{}, time.Time{}, 0, invalidParam("step", errors.New("zero or negative query resolution step widths are not accepted. Try a positive integer"))
	}
	if rangeIntervals(start, end, step) > 11000 {
		return time.Time{}, time.Time{}, 0, errors.New("exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)")
	}
	return start, end, step, nil
}

func parseRangeTime(s string) (time.Time, error) {
	// The engine's evaluator converts through UnixNano, so reject dates
	// outside its representable range before it can wrap their timestamps.
	if s != "" {
		if t, err := parseTime(s, time.Time{}); err == nil &&
			!t.Before(time.Unix(0, math.MinInt64)) && !t.After(time.Unix(0, math.MaxInt64)) {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse %q to a valid timestamp", s)
}

func rangeIntervals(start, end time.Time, step time.Duration) int64 {
	// Use the same millisecond grid as the stock engine.
	startMS := start.UnixNano() / int64(time.Millisecond)
	endMS := end.UnixNano() / int64(time.Millisecond)
	return (endMS - startMS) / step.Milliseconds()
}
