package promapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"sync"
	"unicode/utf8"

	jsoniter "github.com/json-iterator/go"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

// Keep small responses on the same buffer across requests without retaining
// the backing arrays of large range results.
const maxPooledQueryJSONBytes = 64 << 10

var queryJSONBuffers = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 1024)
		return &b
	},
}

func appendVectorJSON(b []byte, v promql.Vector, frontend bool) []byte {
	b = append(b, '[')
	labelEncoding := prometheusLabelJSON
	if frontend {
		labelEncoding = escapedJSON
	}
	for i, s := range v {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendMetric(b, s.Metric, labelEncoding)
		if s.H == nil {
			b = append(b, `,"value":`...)
			b = appendPoint(b, s.T, s.F, frontend, frontend)
		} else {
			b = append(b, `,"histogram":`...)
			b = appendHistogramPoint(b, s.T, s.H, frontend)
		}
		b = append(b, '}')
	}
	return append(b, ']')
}

func appendMatrixJSON(b []byte, m promql.Matrix, frontend bool) []byte {
	b = append(b, '[')
	for i, s := range m {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendMetric(b, s.Metric, prometheusLabelJSON)
		if len(s.Floats) > 0 {
			b = append(b, `,"values":[`...)
			for j, p := range s.Floats {
				if j > 0 {
					b = append(b, ',')
				}
				b = appendPoint(b, p.T, p.F, false, frontend)
			}
			b = append(b, ']')
		}
		if len(s.Histograms) > 0 {
			b = append(b, `,"histograms":[`...)
			for j, p := range s.Histograms {
				if j > 0 {
					b = append(b, ',')
				}
				b = appendHistogramPoint(b, p.T, p.H, frontend)
			}
			b = append(b, ']')
		}
		b = append(b, '}')
	}
	return append(b, ']')
}

func appendHistogramPoint(b []byte, at int64, h *histogram.FloatHistogram, frontend bool) []byte {
	b = append(b, '[')
	if frontend {
		b = strconv.AppendFloat(b, float64(at)/1000, 'f', -1, 64)
	} else {
		b = appendMillis(b, at)
	}
	b = append(b, `,{"count":`...)
	count, sum := h.Count, h.Sum
	if frontend {
		if count == 0 {
			count = 0
		}
		if sum == 0 {
			sum = 0
		}
		if h.ZeroThreshold == 0 && math.Signbit(h.ZeroThreshold) {
			normalized := *h
			normalized.ZeroThreshold = 0
			h = &normalized
		}
	}
	b = appendQuotedFloat(b, count, frontend)
	b = appendQuotedFloat(append(b, `,"sum":`...), sum, frontend)
	found := false
	it := h.AllBucketIterator()
	for it.Next() {
		bucket := it.At()
		if bucket.Count == 0 {
			continue
		}
		if found {
			b = append(b, ',')
		} else {
			b = append(b, `,"buckets":[`...)
			found = true
		}
		boundary := byte('2')
		if bucket.LowerInclusive {
			boundary = '1'
			if bucket.UpperInclusive {
				boundary = '3'
			}
		} else if bucket.UpperInclusive {
			boundary = '0'
		}
		b = appendQuotedFloat(append(b, '[', boundary, ','), bucket.Lower, frontend)
		b = appendQuotedFloat(append(b, ','), bucket.Upper, frontend)
		b = appendQuotedFloat(append(b, ','), bucket.Count, frontend)
		b = append(b, ']')
	}
	if found {
		b = append(b, ']')
	} else if frontend {
		b = append(b, `,"buckets":[]`...)
	}
	return append(b, '}', ']')
}

func appendMetric(b []byte, ls labels.Labels, encoding queryStringEncoding) []byte {
	b = append(b, `{"metric":`...)
	start := len(b)
	b = append(b, '{')
	var previous string
	first, ordered := true, true
	ls.Range(func(l labels.Label) {
		if !first {
			b = append(b, ',')
			if encoding == escapedJSON && l.Name <= previous {
				ordered = false
			}
		}
		first, previous = false, l.Name
		b = appendQueryString(b, l.Name, encoding)
		b = appendQueryString(append(b, ':'), l.Value, encoding)
	})
	if !ordered {
		// The frontend labels marshaler sorts keys and collapses duplicates.
		metric, _ := ls.MarshalJSON()
		return append(b[:start], metric...)
	}
	return append(b, '}')
}

type queryStringEncoding uint8

const (
	prometheusLabelJSON queryStringEncoding = iota // Prometheus uses jsoniter without HTML escaping.
	plainJSON                                      // The response encoder disables HTML escaping.
	escapedJSON                                    // Frontend instant labels and string values use json.Marshal.
)

var queryLabelJSON = jsoniter.Config{EscapeHTML: false}.Froze()

func appendQueryString(b []byte, s string, encoding queryStringEncoding) []byte {
	escapeHTML := encoding == escapedJSON
	initial := b
	b = append(b, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			return appendEscapedQueryString(initial, s, encoding)
		}
		if c >= ' ' && c != '"' && c != '\\' &&
			(!escapeHTML || (c != '<' && c != '>' && c != '&')) {
			continue
		}
		b = append(b, s[start:i]...)
		switch c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\n':
			b = append(b, `\n`...)
		case '\r':
			b = append(b, `\r`...)
		case '\t':
			b = append(b, `\t`...)
		default:
			const hex = "0123456789abcdef"
			switch {
			case c == '\b' && encoding != prometheusLabelJSON:
				b = append(b, `\b`...)
			case c == '\f' && encoding != prometheusLabelJSON:
				b = append(b, `\f`...)
			default:
				b = append(b, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
			}
		}
		start = i + 1
	}
	return append(append(b, s[start:]...), '"')
}

// Keep unusual strings on the encoders that define their wire bytes. In
// particular, jsoniter and encoding/json differ on control bytes and invalid
// UTF-8. Go versions also handle raw Unicode separators differently.
func appendEscapedQueryString(b []byte, s string, encoding queryStringEncoding) []byte {
	if encoding == escapedJSON {
		quoted, _ := json.Marshal(s)
		return append(b, quoted...)
	}
	var value any = s
	if encoding == prometheusLabelJSON {
		stream := jsoniter.NewStream(queryLabelJSON, nil, 0)
		stream.WriteString(s)
		value = json.RawMessage(stream.Buffer())
	}
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(value)
	return append(b, out.Bytes()[:out.Len()-1]...)
}

func appendQueryAnnotations(b []byte, name string, messages []string) []byte {
	if len(messages) == 0 {
		return b
	}
	b = append(b, name...)
	for i, message := range messages {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendQueryString(b, message, plainJSON)
	}
	return append(b, ']')
}

func writeQueryJSON(w http.ResponseWriter, value parser.Value, warnings, infos []string, frontend bool) {
	buf := queryJSONBuffers.Get().(*[]byte)
	b := append((*buf)[:0], `{"status":"success","data":{"resultType":"`...)
	b = append(b, value.Type()...)
	b = append(b, `","result":`...)
	switch v := value.(type) {
	case promql.Vector:
		b = appendVectorJSON(b, v, frontend)
	case promql.Matrix:
		b = appendMatrixJSON(b, v, frontend)
	case promql.Scalar:
		b = appendPoint(b, v.T, v.V, true, frontend)
	case promql.String:
		b = strconv.AppendFloat(append(b, '['), float64(v.T)/1000, 'f', -1, 64)
		b = appendQueryString(append(b, ','), v.V, escapedJSON)
		b = append(b, ']')
	default:
		queryJSONBuffers.Put(buf)
		writeJSON(w, response{Status: "success", Data: queryData{ResultType: value.Type(), Result: value}, Warnings: warnings, Infos: infos}, false)
		return
	}
	b = append(b, '}')
	b = appendQueryAnnotations(b, `,"warnings":[`, warnings)
	b = appendQueryAnnotations(b, `,"infos":[`, infos)
	b = append(b, '}')

	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
	if cap(b) <= maxPooledQueryJSONBytes {
		*buf = b[:0]
	}
	queryJSONBuffers.Put(buf)
}

func appendPoint(b []byte, at int64, value float64, shortest, frontend bool) []byte {
	b = append(b, '[')
	if shortest {
		b = strconv.AppendFloat(b, float64(at)/1000, 'f', -1, 64)
	} else {
		b = appendMillis(b, at)
	}
	if frontend && value == 0 {
		value = 0 // The frontend's worker message omits both signs of zero.
	}
	b = appendQuotedFloat(append(b, ','), value, shortest)
	return append(b, ']')
}

func appendQuotedFloat(b []byte, value float64, fixed bool) []byte {
	format := byte('f')
	if !fixed {
		if abs := math.Abs(value); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
			format = 'e'
		}
	}
	b = strconv.AppendFloat(append(b, '"'), value, format, -1, 64)
	return append(b, '"')
}

func appendMillis(b []byte, at int64) []byte {
	// Prometheus preserves all three millisecond digits in float sample pairs.
	magnitude := uint64(at)
	if at < 0 {
		b = append(b, '-')
		magnitude = -magnitude
	}
	b = strconv.AppendUint(b, magnitude/1000, 10)
	if fraction := magnitude % 1000; fraction != 0 {
		b = append(b, '.', byte('0'+fraction/100), byte('0'+fraction/10%10), byte('0'+fraction%10))
	}
	return b
}

func (a *API) writeQueryResult(w http.ResponseWriter, result *promql.Result, expression string, limit int, format queryFormat, frontend, checkSize bool, annotationExpr parser.Expr) {
	a.writeQueryResultWithPositions(w, result, expression, limit, format, frontend, checkSize, annotationExpr, nil)
}

func (a *API) writeQueryResultWithPositions(w http.ResponseWriter, result *promql.Result, expression string, limit int, format queryFormat, frontend, checkSize bool, annotationExpr parser.Expr, positions map[string]string) {
	if result.Err != nil {
		a.writeEvaluationError(w, result.Err)
		return
	}
	if format == queryUnsupported {
		writeQueryValue(w, nil, nil, nil, format, frontend)
		return
	}
	if positions == nil && annotationExpr != nil && len(result.Warnings) != 0 {
		positions = commonExpressionPositions(annotationExpr, expression)
	}
	// The cap applies before a frontend merges splits or truncates output.
	var warnings, infos []string
	if checkSize {
		warnings, infos = responseAnnotations(result.Warnings, expression, frontend, false, positions)
		if size := queryResponseSize(result.Value, warnings, infos); size >= maxResponseSize {
			a.writeEvaluationError(w, &responseSizeError{size})
			return
		}
	}
	value, truncated := limitQueryResult(result.Value, limit)
	if !checkSize || truncated {
		warnings, infos = responseAnnotations(result.Warnings, expression, frontend, truncated, positions)
	}
	writeQueryValue(w, value, warnings, infos, format, frontend)
}

func writeQueryValue(w http.ResponseWriter, value parser.Value, warnings, infos []string, format queryFormat, frontend bool) {
	if format == queryUnsupported {
		writeError(w, http.StatusNotAcceptable, "not_acceptable", errors.New("none of the content types in the Accept header are supported"))
		return
	}
	if format == queryProtobuf {
		w.Header().Set("Content-Type", mimirQueryProtobuf)
		_, _ = w.Write(marshalQueryProtobuf(value, warnings, infos))
		return
	}
	writeQueryJSON(w, value, warnings, infos, frontend)
}

func limitQueryResult(value parser.Value, limit int) (parser.Value, bool) {
	switch v := value.(type) {
	case promql.Vector:
		out, truncated := limitDiscovery(v, limit)
		return promql.Vector(out), truncated
	case promql.Matrix:
		out, truncated := limitDiscovery(v, limit)
		return promql.Matrix(out), truncated
	default:
		return value, false
	}
}
