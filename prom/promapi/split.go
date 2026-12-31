package promapi

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/promqlcompat"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"golang.org/x/sync/errgroup"
)

type rangeSplit struct{ start, end int64 }

// Bound the number of backend round trips for unusually small configured intervals.
const maxRangeSplits = 128

// splitQueryByInterval cuts at epoch-aligned boundaries, keeping each
// evaluation timestamp on the original query's grid. The last partition
// retains the requested end, including any tail shorter than one step.
func splitQueryByInterval(start, end, step, width int64) []rangeSplit {
	var splits []rangeSplit
	for len(splits) < maxRangeSplits {
		untilBoundary := width - start%width
		if untilBoundary > width {
			untilBoundary -= width // Floor-based intervals also before the epoch.
		}
		last := start + (untilBoundary-1)/step*step
		if end-last < step {
			return append(splits, rangeSplit{start, end})
		}
		splits = append(splits, rangeSplit{start, last})
		start = last + step
	}
	return nil
}

// frontendRangeSplits cuts the original evaluation grid at interval boundaries.
// A final point exactly one small step past a cut belongs to the preceding extent.
func frontendRangeSplits(start, end, step, width int64) []rangeSplit {
	const maxFoldStep = int64(5 * time.Minute / time.Millisecond)
	var parts []rangeSplit
	for start <= end {
		// The frontend's epoch bucket uses integer division toward zero.
		boundary := (start/width + 1) * width
		last := start + (boundary-start-1)/step*step
		if step <= maxFoldStep && end-last == step {
			last = end
		}
		last = min(last, end)
		parts = append(parts, rangeSplit{start, last})
		start = last + step
	}
	return parts
}

// anchorFrontendRange resolves relative @ modifiers before any extent has
// its own start and end. Reprinting also sets the downstream annotation positions.
func (a *API) anchorFrontendRange(expression string, start, end int64) (string, error) {
	if !strings.Contains(expression, "@") {
		return expression, nil
	}
	expr, err := a.parser.ParseExpr(expression)
	if err != nil {
		return "", err
	}
	bounds := map[parser.ItemType]*int64{parser.START: &start, parser.END: &end}
	changed := false
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		switch n := n.(type) {
		case *parser.VectorSelector:
			if bound := bounds[n.StartOrEnd]; bound != nil {
				n.Timestamp, n.StartOrEnd = bound, 0
				changed = true
			}
		case *parser.SubqueryExpr:
			if bound := bounds[n.StartOrEnd]; bound != nil {
				n.Timestamp, n.StartOrEnd = bound, 0
				changed = true
			}
		}
		return nil
	})
	if !changed {
		return expression, nil
	}
	return promqlcompat.Reprint(expression, expr), nil
}

// anchoredRangePositions translates diagnostics for a single extent without
// inserting a timestamp-specific expression into the execution parse cache.
func (a *API) anchoredRangePositions(expression string, start, end int64) map[string]string {
	anchored, err := a.anchorFrontendRange(expression, start, end)
	if err != nil || anchored == expression {
		return nil
	}
	original, err := a.parser.ParseExpr(expression)
	if err != nil {
		return nil
	}
	rewritten, err := queryParser.ParseExpr(anchored)
	if err != nil {
		return nil
	}
	common := commonExpressionPositions(rewritten, anchored)
	positions := make(map[string]string)
	var visit func(parser.Node, parser.Node)
	visit = func(from, to parser.Node) {
		if from == nil || to == nil {
			return
		}
		old := from.PositionRange().StartPosInput(expression, 0)
		new := to.PositionRange().StartPosInput(anchored, 0)
		if position, ok := common[new]; ok {
			new = position
		}
		positions[old] = new
		left, right := parser.Children(from), parser.Children(to)
		for i := 0; i < min(len(left), len(right)); i++ {
			visit(left[i], right[i])
		}
	}
	visit(original, rewritten)
	return positions
}

type frontendExtent struct {
	query           promql.Query
	matrix          promql.Matrix
	warnings, infos []string
}

func (a *API) evalFrontendSplits(ctx context.Context, q queryable, opts promql.QueryOpts, expression string, step time.Duration, parts []rangeSplit, cache bool) (promql.Matrix, []string, []string, error) {
	extents := make([]frontendExtent, len(parts))
	defer func() {
		for _, extent := range extents {
			if extent.query != nil {
				extent.query.Close()
			}
		}
	}()

	group, extentCtx := errgroup.WithContext(ctx)
	// Match the reference frontend's default extent concurrency.
	group.SetLimit(14)
	for i, part := range parts {
		if extentCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			if err := extentCtx.Err(); err != nil {
				return err
			}
			extent, err := a.evalFrontendExtent(extentCtx, q, opts, expression, step, part, cache)
			extents[i] = extent
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}

	byMetric := make(map[string]promql.Series)
	warnings, infos := make(map[string]struct{}), make(map[string]struct{})
	for i, extent := range extents {
		for _, warning := range extent.warnings {
			warnings[warning] = struct{}{}
		}
		for _, info := range extent.infos {
			infos[info] = struct{}{}
		}
		spliceRange(byMetric, extent.matrix)
		extent.query.Close()
		extents[i] = frontendExtent{}
	}
	out := slices.Collect(maps.Values(byMetric))
	sortFrontendMatrix(out)
	return out, slices.Sorted(maps.Keys(warnings)), slices.Sorted(maps.Keys(infos)), nil
}

func (a *API) evalFrontendExtent(ctx context.Context, q queryable, opts promql.QueryOpts, expression string, step time.Duration, part rangeSplit, cache bool) (frontendExtent, error) {
	// Each query owns its storage querier and fetch limits. The engine includes
	// selector lookback in Select hints.
	query, err := a.engine.NewRangeQuery(ctx, q, opts, expression, time.UnixMilli(part.start), time.UnixMilli(part.end), step)
	if err != nil {
		return frontendExtent{}, err
	}
	result := a.evalRangeExtent(ctx, q, query, expression, cache, true)
	if result.Err != nil {
		query.Close()
		return frontendExtent{}, result.Err
	}
	var positions map[string]string
	if expr := strictAnnotationExpr(query); expr != nil && len(result.Warnings) != 0 {
		positions = commonExpressionPositions(expr, expression)
	}
	warnings, infos := responseAnnotations(result.Warnings, expression, true, false, positions)
	matrix := result.Value.(promql.Matrix)
	if size := queryResponseSize(matrix, warnings, infos); size >= maxResponseSize {
		query.Close()
		return frontendExtent{}, &responseSizeError{size}
	}
	return frontendExtent{query: query, matrix: matrix, warnings: warnings, infos: infos}, nil
}

// splitSelector admits only a bare selector and rate over a range selector
// for a single metric. These expressions have no dependency on the overall
// evaluation range. In particular, @ modifiers and subqueries run whole.
func splitSelector(stmt *parser.EvalStmt) (metric string, ok bool) {
	var selector *parser.VectorSelector
	window := stmt.LookbackDelta
	switch expr := stmt.Expr.(type) {
	case *parser.VectorSelector:
		selector = expr
	case *parser.Call:
		if expr.Func.Name != "rate" {
			return "", false
		}
		matrix, ok := expr.Args[0].(*parser.MatrixSelector)
		if !ok || matrix.RangeExpr != nil {
			return "", false
		}
		selector = matrix.VectorSelector.(*parser.VectorSelector)
		window = matrix.Range
		for _, matcher := range selector.LabelMatchers {
			if matcher.Name == labels.MetricName && matcher.Type == labels.MatchEqual {
				metric = matcher.Value
				break
			}
		}
		if metric == "" {
			return "", false
		}
	default:
		return "", false
	}
	// Wider steps can leave gaps between the parts' fetch windows.
	// These routes preserve whole-query storage admission.
	return metric, selector.Timestamp == nil && selector.OriginalOffsetExpr == nil &&
		!selector.Anchored && !selector.Smoothed && stmt.Interval <= window
}

var errUnsafeRangeSplit = errors.New("range partition requires whole-query evaluation")

type rangeSplitBudget struct {
	remaining  int
	rateMetric string
}

func (b *rangeSplitBudget) use(samples int) bool {
	b.remaining -= samples
	return b.remaining >= 0
}

// splitRange returns nil when the original query must be evaluated whole.
func (a *API) splitRange(ctx context.Context, q queryable, opts promql.QueryOpts, expression string, query promql.Query, frontend, cache bool) *promql.Result {
	stmt := query.Statement().(*parser.EvalStmt)
	if a.splitInterval == 0 || stmt.Start.Nanosecond()%int(time.Millisecond) != 0 || stmt.End.Nanosecond()%int(time.Millisecond) != 0 {
		return nil
	}
	metric, safe := splitSelector(stmt)
	if !safe {
		return nil
	}
	splits := splitQueryByInterval(stmt.Start.UnixMilli(), stmt.End.UnixMilli(), stmt.Interval.Milliseconds(), a.splitInterval.Milliseconds())
	if len(splits) < 2 {
		return nil
	}
	// Bound whole-query sample use by charging raw inputs and output points.
	// Strict evaluation uses an estimated memory budget instead.
	sampleLimit := a.limits.evaluationSampleLimit()
	if usesStrictCompatibility(query) {
		sampleLimit = math.MaxInt
	}
	q.splitBudget = &rangeSplitBudget{remaining: sampleLimit, rateMetric: metric}
	byMetric := make(map[string]promql.Series)
	for _, part := range splits {
		query, err := a.engine.NewRangeQuery(ctx, q, opts, expression, time.UnixMilli(part.start), time.UnixMilli(part.end), stmt.Interval)
		if err != nil {
			return nil
		}
		result := a.evalRangeExtent(ctx, q, query, expression, cache, frontend)
		if result.Err != nil || len(result.Warnings) != 0 {
			query.Close()
			if result.Err == nil || errors.Is(result.Err, errUnsafeRangeSplit) {
				return nil // Preserve whole-query annotation order and limits.
			}
			return result
		}
		if frontend {
			if size := queryResponseSize(result.Value, nil, nil); size >= maxResponseSize {
				query.Close()
				return &promql.Result{Err: &responseSizeError{size}}
			}
		}
		matrix := result.Value.(promql.Matrix)
		if !q.splitBudget.use(matrix.TotalSamples()) {
			query.Close()
			return nil
		}
		spliceRange(byMetric, matrix)
		query.Close()
	}
	out := make(promql.Matrix, 0, len(byMetric))
	for _, series := range byMetric {
		out = append(out, series)
	}
	// The frontend applies its merge order to split and unsplit matrices alike.
	if !frontend {
		sort.Sort(out)
	}
	return &promql.Result{Value: out}
}

// spliceRange copies each part before the engine returns its point slices to
// the pool. If a timestamp is already present, the earlier part owns it.
func spliceRange(byMetric map[string]promql.Series, part promql.Matrix) {
	var keyBuffer []byte
	for _, series := range part {
		keyBuffer = series.Metric.Bytes(keyBuffer)
		key := string(keyBuffer)
		merged, found := byMetric[key]
		if !found {
			merged.Metric, merged.DropName = series.Metric.Copy(), series.DropName
		}
		points := series.Floats
		if n := len(merged.Floats); n > 0 {
			last := merged.Floats[n-1].T
			for len(points) > 0 && points[0].T <= last {
				points = points[1:]
			}
		}
		merged.Floats = append(merged.Floats, points...)
		histograms := series.Histograms
		if n := len(merged.Histograms); n > 0 {
			last := merged.Histograms[n-1].T
			for len(histograms) > 0 && histograms[0].T <= last {
				histograms = histograms[1:]
			}
		}
		for _, point := range histograms {
			merged.Histograms = append(merged.Histograms, promql.HPoint{T: point.T, H: point.H.Copy()})
		}
		byMetric[key] = merged
	}
}
