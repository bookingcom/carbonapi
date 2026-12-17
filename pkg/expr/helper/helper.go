package helper

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/bookingcom/carbonapi/pkg/expr/interfaces"
	"github.com/bookingcom/carbonapi/pkg/expr/metadata"
	"github.com/bookingcom/carbonapi/pkg/expr/types"
	"github.com/bookingcom/carbonapi/pkg/parser"

	"github.com/wangjohn/quickselect"
	"gonum.org/v1/gonum/mat"
)

var evaluator interfaces.Evaluator

// Backref is a pre-compiled expression for backref
var Backref = regexp.MustCompile(`\\(\d+)`)

var ErrUnknownFunction = parser.ParseError("unknown function")

// SetEvaluator sets evaluator for all helper functions
func SetEvaluator(e interfaces.Evaluator) {
	evaluator = e
}

// GetSeriesArg returns argument from series.
func GetSeriesArg(ctx context.Context, arg parser.Expr, from, until int32, values map[parser.MetricRequest][]*types.MetricData, getTargetData interfaces.GetTargetData) ([]*types.MetricData, error) {
	if !arg.IsName() && !arg.IsFunc() {
		return nil, parser.ErrMissingTimeseries
	}

	a, err := evaluator.EvalExpr(ctx, arg, from, until, values, getTargetData)
	if err != nil {
		return nil, err
	}

	return a, nil
}

// GetSeriesArgForTransform also reports whether the direct child gives this
// evaluation exclusive point storage. Only an explicit ownership contract
// permits reuse; names and functions that share input storage keep copying.
func GetSeriesArgForTransform(ctx context.Context, arg parser.Expr, from, until int32, values map[parser.MetricRequest][]*types.MetricData, getTargetData interfaces.GetTargetData) ([]*types.MetricData, bool, error) {
	args, err := GetSeriesArg(ctx, arg, from, until, values, getTargetData)
	if err != nil || !arg.IsFunc() {
		return args, false, err
	}
	metadata.FunctionMD.RLock()
	f := metadata.FunctionMD.Functions[arg.Target()]
	metadata.FunctionMD.RUnlock()
	owner, ok := f.(interfaces.PointStorageOwner)
	return args, ok && owner.OwnsPointStorage(), nil
}

// RemoveEmptySeriesFromName removes empty series from list of names.
func RemoveEmptySeriesFromName(args []*types.MetricData) string {
	var argNames []string
	for _, arg := range args {
		argNames = append(argNames, arg.Name)
	}

	return strings.Join(argNames, ",")
}

// GetSeriesArgs returns arguments of series
func GetSeriesArgs(ctx context.Context, e []parser.Expr, from, until int32, values map[parser.MetricRequest][]*types.MetricData, getTargetData interfaces.GetTargetData) ([]*types.MetricData, error) {
	var args []*types.MetricData

	for _, arg := range e {
		a, err := GetSeriesArg(ctx, arg, from, until, values, getTargetData)
		if err != nil && err != parser.ErrSeriesDoesNotExist {
			return nil, err
		}
		args = append(args, a...)
	}

	if len(args) == 0 {
		return nil, parser.ErrSeriesDoesNotExist
	}

	return args, nil
}

// GetSeriesArgsAndRemoveNonExisting will fetch all required arguments, but will also filter out non existing Series
// This is needed to be graphite-web compatible in cases when you pass non-existing Series to, for example, sumSeries
func GetSeriesArgsAndRemoveNonExisting(ctx context.Context, e parser.Expr, from, until int32, values map[parser.MetricRequest][]*types.MetricData, getTargetData interfaces.GetTargetData) ([]*types.MetricData, error) {
	args, err := GetSeriesArgs(ctx, e.Args(), from, until, values, getTargetData)
	if err != nil {
		return nil, err
	}

	// We need to rewrite name if there are some missing metrics
	if len(args) < len(e.Args()) {
		e.SetRawArgs(RemoveEmptySeriesFromName(args))
	}

	return args, nil
}

type seriesFunc func(*types.MetricData, *types.MetricData) *types.MetricData

// ForEachSeriesDo do action for each serie in list.
func ForEachSeriesDo(ctx context.Context, e parser.Expr, from, until int32, values map[parser.MetricRequest][]*types.MetricData, function seriesFunc, getTargetData interfaces.GetTargetData) ([]*types.MetricData, error) {
	arg, err := GetSeriesArg(ctx, e.Args()[0], from, until, values, getTargetData)
	if err != nil {
		return nil, parser.ErrMissingTimeseries
	}
	var results []*types.MetricData

	for _, a := range arg {
		r := *a
		r.Name = fmt.Sprintf("%s(%s)", e.Target(), a.Name)
		r.Values = make([]float64, len(a.Values))
		r.IsAbsent = make([]bool, len(a.Values))
		results = append(results, function(a, &r))
	}
	return results, nil
}

// AggregateFunc type that defined aggregate function
type AggregateFunc func([]float64) (float64, bool)

// AggregateSeries aggregates series
func AggregateSeries(name string, args []*types.MetricData, absent_if_first_series_absent bool, absent_if_any_absent bool, function AggregateFunc) ([]*types.MetricData, error) {
	// Aggregation reads its inputs and writes a separate result. Borrow point
	// slices that already have the common step instead of copying them.
	seriesList, start, end, step, err := normalize(args, false)
	if err != nil {
		return nil, err
	}
	if len(seriesList) == 0 {
		return seriesList, nil
	}
	length := int((end - start) / step)
	result := make([]float64, length)
	isAbsent := make([]bool, length)
	// Reused for every point: the aggregate functions only read (or reorder)
	// the values and never keep the slice.
	values := make([]float64, 0, len(seriesList))
	for i := 0; i < length; i++ {
		values = values[:0]
		absent := false
		for _, s := range seriesList {
			if i < len(s.IsAbsent) && !s.IsAbsent[i] {
				values = append(values, s.Values[i])
			} else {
				absent = absent || absent_if_any_absent
			}
		}
		result[i] = 0
		isAbsent[i] = true

		absent = absent || (absent_if_first_series_absent && (i >= len(seriesList[0].IsAbsent) || seriesList[0].IsAbsent[i]))
		if len(values) > 0 && !absent {
			result[i], isAbsent[i] = function(values)
		}
	}
	ret := types.New(name, result, isAbsent, step, start)
	return []*types.MetricData{ret}, nil
}

// AggregateSeries aggregates series with wildcarcs
func AggregateSeriesWithWildcards(name string, args []*types.MetricData, fields []int, function AggregateFunc) ([]*types.MetricData, error) {
	var results []*types.MetricData

	nodeList := []string{}
	groups := make(map[string][]*types.MetricData)

	for _, a := range args {
		metric := ExtractMetric(a.Name)
		nodes := strings.Split(metric, ".")
		var s []string
		// Yes, this is O(n^2), but len(nodes) < 10 and len(fields) < 3
		// Iterating an int slice is faster than a map for n ~ 30
		// http://www.antoine.im/posts/someone_is_wrong_on_the_internet
		for i, n := range nodes {
			if !Contains(fields, i) {
				s = append(s, n)
			}
		}

		node := strings.Join(s, ".")

		if len(groups[node]) == 0 {
			nodeList = append(nodeList, node)
		}

		groups[node] = append(groups[node], a)
	}

	for _, series := range nodeList {
		groupArgs := groups[series]
		groupName := fmt.Sprintf("%s(%s)", name, series)
		res, err := AggregateSeries(groupName, groupArgs, false, false, function)
		if err != nil {
			return nil, err
		}
		results = append(results, res[0])
	}
	return results, nil
}

// SummarizeValues summarizes values
func SummarizeValues(f string, values []float64, absent []bool) (float64, bool, error) {
	rv := 0.0

	if len(values) == 0 {
		return 0, true, nil
	}

	switch f {
	case "sum", "total":
		for i, av := range values {
			if !absent[i] {
				rv += av
			}
		}
	case "avg", "average":
		total := 0
		for i, av := range values {
			if !absent[i] {
				rv += av
				total++
			}
		}
		if total > 0 {
			rv /= float64(total)
		}
	case "max":
		rv = math.Inf(-1)
		present := false
		for i, av := range values {
			if !absent[i] {
				present = true
				if av > rv {
					rv = av
				}
			}
		}
		if !present {
			return 0, true, nil
		}
	case "min":
		rv = math.Inf(1)
		for i, av := range values {
			if !absent[i] {
				if av < rv {
					rv = av
				}
			}
		}
	case "range", "rangeOf":
		present := presentValues(values, absent)
		if len(present) == 0 {
			return 0, true, nil
		}
		rv = slices.Max(present) - slices.Min(present)
	case "diff":
		present := presentValues(values, absent)
		if len(present) == 0 {
			return 0, true, nil
		}
		rv = present[0]
		for _, av := range present[1:] {
			rv -= av
		}
	case "multiply":
		// Unlike the other functions, Graphite returns no value if any point is missing.
		if slices.Contains(absent, true) {
			return 0, true, nil
		}
		rv = 1
		for _, av := range values {
			rv *= av
		}
	case "avg_zero":
		// Missing points count as zeros.
		for i, av := range values {
			if !absent[i] {
				rv += av
			}
		}
		rv /= float64(len(values))
	case "last", "current":
		for i := len(values) - 1; i >= 0; i-- {
			if !absent[i] {
				rv = values[i]
				break
			}
		}
	case "count":
		total := 0
		for i := range values {
			if !absent[i] {
				total++
			}
		}
		rv = float64(total)
	case "median":
		val, abs := Percentile(presentValues(values, absent), 50, true)
		return val, abs, nil
	case "stddev":
		rv = math.Sqrt(VarianceValue(values, absent))
		return rv, false, nil
	default:
		looks_like_percentile, err := regexp.MatchString(`^p\d\d?$`, f)
		if err != nil {
			return 0, true, err
		}
		if looks_like_percentile {
			f = strings.Split(f, "p")[1]
			percent, err := strconv.ParseFloat(f, 64)
			if err != nil {
				return 0, true, parser.ParseError(err.Error())
			}
			val, abs := Percentile(presentValues(values, absent), percent, true)
			return val, abs, nil
		} else {
			return 0, true, parser.ParseError(fmt.Sprintf("unsupported aggregation function: %s", f))
		}
	}
	return rv, false, nil
}

// presentValues returns a new slice with the values that are not absent.
// Percentile reorders its input, so callers must not pass series data directly.
func presentValues(values []float64, absent []bool) []float64 {
	res := make([]float64, 0, len(values))
	for i, v := range values {
		if !absent[i] {
			res = append(res, v)
		}
	}
	return res
}

// ExtractMetric extracts metric out of function list
func ExtractMetric(s string) string {

	// search for a metric name in 's'
	// metric name is defined to be a Series of name characters terminated by a ',' or ')'
	// work sample: bla(bla{bl,a}b[la,b]la) => bla{bl,a}b[la

	var (
		start, braces, i, w int
		r                   rune
	)

FOR:
	for braces, i = 0, 0; i < len(s); i += w {

		w = 1
		if parser.IsNameChar(s[i]) {
			continue
		}

		switch s[i] {
		case '{':
			braces++
		case '}':
			if braces == 0 {
				break FOR
			}
			braces--
		case ',':
			if braces == 0 {
				break FOR
			}
		case ')':
			break FOR
		default:
			r, w = utf8.DecodeRuneInString(s[i:])
			if unicode.In(r, parser.RangeTables...) {
				continue
			}
			start = i + 1
		}

	}

	return s[start:i]
}

// Contains check if slice 'a' contains value 'i'
func Contains(a []int, i int) bool {
	for _, aa := range a {
		if aa == i {
			return true
		}
	}
	return false
}

// Percentile returns percent-th percentile. Can interpolate if needed
func Percentile(data []float64, percent float64, interpolate bool) (float64, bool) {
	if len(data) == 0 || percent < 0 || percent > 100 {
		return 0, true
	}
	if len(data) == 1 {
		return data[0], false
	}
	k := (float64(len(data)-1) * percent) / 100
	length := int(math.Ceil(k)) + 1
	err := quickselect.Float64QuickSelect(data, length)
	if err != nil {
		return 0, true
	}
	top, secondTop := math.Inf(-1), math.Inf(-1)
	for _, val := range data[0:length] {
		if val > top {
			secondTop = top
			top = val
		} else if val > secondTop {
			secondTop = val
		}
	}
	remainder := k - float64(int(k))
	if remainder == 0 || !interpolate {
		return top, false
	}
	return (top * remainder) + (secondTop * (1 - remainder)), false
}

// MaxValue returns maximum from the list
func MaxValue(f64s []float64, absent []bool) float64 {
	m := math.Inf(-1)
	for i, v := range f64s {
		if absent[i] {
			continue
		}
		if v > m {
			m = v
		}
	}
	return m
}

// MinValue returns minimal from the list
func MinValue(f64s []float64, absent []bool) float64 {
	m := math.Inf(1)
	for i, v := range f64s {
		if absent[i] {
			continue
		}
		if v < m {
			m = v
		}
	}
	return m
}

// AvgValue returns average of list of values
func AvgValue(f64s []float64, absent []bool) float64 {
	var t float64
	var elts int
	for i, v := range f64s {
		if absent[i] {
			continue
		}
		elts++
		t += v
	}
	return t / float64(elts)
}

// CurrentValue returns last non-absent value (if any), otherwise returns NaN
func CurrentValue(f64s []float64, absent []bool) float64 {
	for i := len(f64s) - 1; i >= 0; i-- {
		if !absent[i] {
			return f64s[i]
		}
	}

	return math.NaN()
}

// VarianceValue gets variances of list of values
func VarianceValue(f64s []float64, absent []bool) float64 {
	var squareSum float64
	var elts int

	mean := AvgValue(f64s, absent)
	if math.IsNaN(mean) {
		return mean
	}

	for i, v := range f64s {
		if absent[i] {
			continue
		}
		elts++
		squareSum += (mean - v) * (mean - v)
	}
	return squareSum / float64(elts)
}

// Vandermonde creates a Vandermonde matrix
func Vandermonde(absent []bool, deg int) *mat.Dense {
	e := []float64{}
	for i := range absent {
		if absent[i] {
			continue
		}
		v := 1
		for j := 0; j < deg+1; j++ {
			e = append(e, float64(v))
			v *= i
		}
	}
	return mat.NewDense(len(e)/(deg+1), deg+1, e)
}

// Poly computes polynom with specified coefficients
func Poly(x float64, coeffs ...float64) float64 {
	y := coeffs[0]
	v := 1.0
	for _, c := range coeffs[1:] {
		v *= x
		y += c * v
	}
	return y
}

// GCD computes the Greatest Common Divisor of two numbers
func GCD(a, b int32) int32 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// LCM computes the Least Commong Multiple of two numbers
func LCM(a, b int32) int32 {
	return a * (b / GCD(a, b))
}

func AggKey(series *types.MetricData, fields []int) (string, error) {
	metric := ExtractMetric(series.Name)
	nodes := strings.Split(metric, ".")
	nodeKey := make([]string, 0, len(fields))
	for _, f := range fields {
		if f < 0 || f >= len(nodes) {
			return "", fmt.Errorf("%w: %d", parser.ErrInvalidArgumentValue, f)
		}
		nodeKey = append(nodeKey, nodes[f])
	}
	node := strings.Join(nodeKey, ".")
	return node, nil
}

func GroupByNodes(nodes []int, seriesList []*types.MetricData) (map[string][]*types.MetricData, map[string]bool, error) {
	nodeGroupSeries := make(map[string][]*types.MetricData)
	keys := make(map[string]bool)
	for _, series := range seriesList {
		key, err := AggKey(series, nodes)
		if err != nil {
			return nil, nil, err
		}
		nodeGroupSeries[key] = append(nodeGroupSeries[key], series)
		keys[key] = true
	}
	return nodeGroupSeries, keys, nil
}
