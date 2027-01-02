package promapi

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/prometheus/prometheus/model/value"
)

// spec: A strict Select with an oversized prepared response reads two disjoint windows under one snapshot and stops after at most seven subdivisions.
func TestPerfStrictSelectSubdividesPreparedResponse(t *testing.T) {
	const metric = "demo_float"
	whole, left, right := rangeSplit{991, 1064}, rangeSplit{991, 1027}, rangeSplit{1028, 1064}
	data := []engineFixtureSeries{
		{metric: metric, labels: []promwire.Label{{Name: "id", Value: "boundary"}}, points: []promwire.Sample{
			{Timestamp: left.end, Value: 81}, {Timestamp: right.start, Value: 82},
		}},
		{metric: metric, labels: []promwire.Label{{Name: "id", Value: "lookback"}}},
	}
	for ts := int64(1000); ts <= whole.end; ts++ {
		switch {
		case ts >= right.start && ts < 1032, ts > 1032 && ts < 1037:
		case ts == 1032:
			data[1].points = append(data[1].points, promwire.Sample{Timestamp: ts, Value: math.Float64frombits(value.StaleNaN)})
		default:
			data[1].points = append(data[1].points, promwire.Sample{Timestamp: ts, Value: 7})
		}
	}
	scalar := func(window rangeSplit) []byte {
		return encodeFilteredEngineFixture(data, window, func(engineFixtureSeries) bool { return true })
	}
	xor := func(t *testing.T, window rangeSplit) []byte {
		body := []byte{0x08, 5}
		for _, row := range data {
			var points []promwire.Sample
			for _, point := range row.points {
				if point.Timestamp >= window.start && point.Timestamp <= window.end {
					points = append(points, point)
				}
			}
			if len(points) == 0 {
				continue
			}
			name := promwire.Label{Name: "__name__", Value: row.metric}
			var frame []byte
			for _, l := range append([]promwire.Label{name}, row.labels...) {
				label := fixtureBytes(fixtureBytes(nil, 1, []byte(l.Name)), 2, []byte(l.Value))
				frame = fixtureBytes(frame, 1, label)
			}
			body = fixtureBytes(body, 2, fixtureBytes(frame, 6, testXORChunks(t, points, 16)))
		}
		return append(body, 0x20, 1)
	}

	query := engineRouteRequest{endpoint: "query_range", params: url.Values{
		"query": {metric}, "start": {"1"}, "end": {"1.064"}, "step": {"1ms"}, "lookback_delta": {"10ms"},
	}}
	const token = "history-snapshot"
	type reply struct {
		window rangeSplit
		body   []byte
		sizes  []string
		token  string
		unread bool
	}
	run := func(t *testing.T, limit int, compressed bool, replies []reply) *httptest.ResponseRecorder {
		t.Helper()
		var calls atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			index := int(calls.Add(1)) - 1
			if index >= len(replies) {
				t.Errorf("unexpected Select %d", index+1)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			reply := replies[index]
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			window, err := decodeFixtureWindow(raw)
			if err != nil || window != reply.window {
				t.Errorf("Select %d window %+v, want %+v (%v)", index+1, window, reply.window, err)
			}
			if offer := r.Header.Get("X-Prom-Select-Chunks"); offer != "xor" {
				t.Errorf("Select %d chunks %q, want xor", index+1, offer)
			}
			if r.Header.Get(cacheReadHeader) != "2" {
				t.Errorf("Select %d did not request a snapshot", index+1)
			}
			if reply.token != "" {
				w.Header().Set(cacheVersionHeader, reply.token)
			}
			for _, size := range reply.sizes {
				w.Header().Add(selectDecodedBytesHeader, size)
			}
			if reply.unread {
				w.Header().Set(testUnreadSelectHeader, "1")
			}
			w.Header().Set("Content-Type", promwire.ContentType)
			if !compressed {
				w.Header().Set("Content-Length", strconv.Itoa(len(reply.body)))
				_, _ = w.Write(reply.body)
				return
			}
			w.Header().Set("Content-Encoding", "gzip")
			writer := gzip.NewWriter(w)
			_, _ = writer.Write(reply.body)
			_ = writer.Close()
		}))
		defer srv.Close()
		api := newHTTPSFixtureAPI(t, srv, HTTPSBackendOptions{MaxResponseBytes: int64(limit)}, 0, FrontendOptions{Engine: "strict"})
		rejectSelectBodyReads(t, api)
		mux := http.NewServeMux()
		api.RegisterQueries(mux, "")
		got := query.serve(mux)
		if int(calls.Load()) != len(replies) {
			t.Errorf("got %d Selects, want %d", calls.Load(), len(replies))
		}
		return got
	}
	prepared := func(window rangeSplit, body []byte, unread bool) reply {
		return reply{window: window, body: body, sizes: []string{strconv.Itoa(len(body))}, token: token, unread: unread}
	}
	scalarWhole, xorWhole := scalar(whole), xor(t, whole)
	xorLeft, xorRight := xor(t, left), xor(t, right)
	want := run(t, len(scalarWhole), false, []reply{{window: whole, body: scalarWhole}})
	if want.Code != http.StatusOK || !strings.Contains(want.Body.String(), `[1.027,"81"]`) ||
		!strings.Contains(want.Body.String(), `[1.028,"82"]`) || !strings.Contains(want.Body.String(), `[1.031,"7"]`) ||
		strings.Contains(want.Body.String(), `[1.032,"7"]`) {
		t.Fatalf("baseline must contain boundary and lookback samples and respect staleness: HTTP %d %s", want.Code, want.Body)
	}
	for _, tc := range []struct {
		name              string
		root, first, last []byte
		compressed        bool
	}{
		{"XOR joined across the boundary", xorWhole, xorLeft, xorRight, true},
		{"scalar then XOR", scalarWhole, scalar(left), xorRight, false},
		{"XOR then scalar", scalarWhole, xorLeft, scalar(right), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := max(len(tc.first), len(tc.last))
			if len(tc.root) <= limit {
				t.Fatal("complete response must exceed the per-response guard")
			}
			got := run(t, limit, tc.compressed, []reply{
				prepared(whole, tc.root, true), prepared(left, tc.first, false), prepared(right, tc.last, false),
			})
			if got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
				t.Fatalf("subdivided response: HTTP %d %s, want HTTP %d %s", got.Code, got.Body, want.Code, want.Body)
			}
		})
	}

	limit := max(len(xorLeft), len(xorRight))
	root := prepared(whole, xorWhole, true)
	first := prepared(left, xorLeft, false)
	guard := errBackendOversize.Error()
	for _, tc := range []struct {
		name, message string
		replies       []reply
	}{
		{"missing root snapshot", guard, []reply{{whole, xorWhole, root.sizes, "", true}}},
		{"changed child snapshot", "Select snapshot changed", []reply{root, first, {right, xorRight, nil, "changed", true}}},
		{"missing child snapshot", "Select snapshot changed", []reply{root, first, {right, xorRight, nil, "", true}}},
		{"unsupported size", guard, []reply{{whole, xorWhole, []string{"unknown"}, token, false}}},
		{"duplicate size", guard, []reply{{whole, xorWhole, []string{root.sizes[0], "2"}, token, false}}},
		{"understated size", guard, []reply{{whole, xorWhole, []string{"2"}, token, false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := run(t, limit, true, tc.replies)
			if got.Code != http.StatusInternalServerError || !strings.Contains(got.Body.String(), tc.message) {
				t.Fatalf("HTTP %d %s, want storage error containing %q", got.Code, got.Body, tc.message)
			}
		})
	}

	t.Run("cap after a successful leaf", func(t *testing.T) {
		replies := []reply{root, first}
		window := right
		// Seven subdivisions are allowed. The first is the whole
		// window, so the seventh refusal on the right cannot split.
		for range 7 {
			replies = append(replies, prepared(window, xorWhole, true))
			window.end = (window.start + window.end) / 2
		}
		got := run(t, limit, true, replies)
		if got.Code != http.StatusInternalServerError || !strings.Contains(got.Body.String(), guard) {
			t.Fatalf("HTTP %d %s, want storage error after exhausting subdivisions", got.Code, got.Body)
		}
	})
}

const testUnreadSelectHeader = "X-Test-Unread-Select"

type unreadSelectBody struct {
	io.ReadCloser
	t *testing.T
}

func (b unreadSelectBody) Read([]byte) (int, error) {
	b.t.Error("attempted to read a refused Select body")
	return 0, errors.New("refused Select body")
}

func rejectSelectBodyReads(t *testing.T, api *API) {
	client := api.backends[0].client
	transport := client.Transport
	client.Transport = schedulingTransport(func(req *http.Request) (*http.Response, error) {
		resp, err := transport.RoundTrip(req)
		if err == nil && resp.Header.Get(testUnreadSelectHeader) != "" {
			body := resp.Body.(*boundedBackendBody)
			body.ReadCloser = unreadSelectBody{ReadCloser: body.ReadCloser, t: t}
		}
		return resp, err
	})
}
