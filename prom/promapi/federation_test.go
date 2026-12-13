package promapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/prometheus/prometheus/model/labels"
)

type federationRows struct {
	io.ReadCloser
	rows []SelectRow
}

func (r federationRows) ReadSelectRows(visit func(SelectRow) error) error {
	for _, row := range r.rows {
		if err := visit(row); err != nil {
			return err
		}
	}
	return nil
}

func federationSelect(t *testing.T, r *http.Request) (*http.Response, string) {
	t.Helper()
	call, err := decodeDiscoveryCall(r)
	if err != nil {
		t.Fatalf("invalid Select request: %v", err)
	}
	for _, matcher := range call.matchers {
		if matcher.Name == originalTenantLabel {
			t.Fatalf("virtual collision matcher reached Select: %v", matcher)
		}
	}
	sets := map[string][]labels.Labels{
		"alpha": {
			labels.FromStrings("__name__", "fed_test", "job", "a"),
			labels.FromStrings("__name__", "fed_test", tenantLabel, "stored", "job", "collision", originalTenantLabel, "shadow"),
		},
		"beta": {labels.FromStrings("__name__", "fed_test", "job", "b")},
	}
	var rows []SelectRow
	for _, ls := range sets[call.tenant] {
		match := true
		for _, matcher := range call.matchers {
			match = match && matcher.Matches(ls.Get(matcher.Name))
		}
		if match && call.start <= 2_000 && call.end >= 2_000 {
			rows = append(rows, SelectRow{LabelSet: ls, Samples: []SelectSample{{Timestamp: 2_000, Value: 1}}})
		}
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{promwire.ContentType}},
		Body:       federationRows{io.NopCloser(bytes.NewReader(nil)), rows},
	}, call.tenant
}

func federationAPI(t *testing.T, cap int, options FrontendOptions, rt schedulingTransport) *http.ServeMux {
	t.Helper()
	options.SourceMaxFetchedSeries = map[string]int{"alpha": 1}
	api, err := NewWithBackendTransport("http://sealed.example", rt, []string{"alpha", "beta", "gamma"}, 24*time.Hour,
		DiscoveryOptions{TenantFederationMaxTenants: cap},
		QueryLimits{}, options)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterQueries(mux, "")
	return mux
}

const oracleSeriesLimit = "the query exceeded the maximum number of series (limit: 1 series) (err-mimir-max-series-per-query). Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-series-per-query, or contact your service administrator."

func federationQuery(ctx context.Context, mux http.Handler, mount, scope, expr string, ranged bool) *httptest.ResponseRecorder {
	params := url.Values{"query": {expr}, "time": {"2"}}
	endpoint := "query"
	if ranged {
		endpoint = "query_range"
		params = url.Values{"query": {expr}, "start": {"2"}, "end": {"3"}, "step": {"1"}}
	}
	return schedulingRequest(ctx, mux, scope, mount+"/api/v1/"+endpoint+"?"+params.Encode(), "application/json", "")
}

func TestFederatedQuerySourceLimitsAndOrder(t *testing.T) {
	for _, engine := range []string{"prometheus", "strict", "parallel"} {
		t.Run(engine, func(t *testing.T) {
			var calls []string
			mux := federationAPI(t, 2, FrontendOptions{Engine: engine}, func(r *http.Request) (*http.Response, error) {
				resp, tenant := federationSelect(t, r)
				calls = append(calls, tenant)
				return resp, nil
			})
			const selected = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"fed_test","__tenant_id__":"beta","job":"b"},"value":[2,"1"]}]}}`
			const withCollision = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"fed_test","__tenant_id__":"alpha","job":"collision","original___tenant_id__":"stored"},"value":[2,"1"]},{"metric":{"__name__":"fed_test","__tenant_id__":"beta","job":"b"},"value":[2,"1"]}]}}`
			for _, mount := range []string{"", "/prometheus"} {
				for _, tc := range []struct {
					scope, expr, want string
					calls             []string
					ranged            bool
					code              int
				}{
					{"alpha", "fed_test", oracleSeriesLimit, []string{"alpha"}, false, 422},
					{"alpha|alpha", "fed_test", oracleSeriesLimit, []string{"alpha"}, true, 422},
					{"beta|alpha|beta", "fed_test", "error querying tenant_id alpha: " + oracleSeriesLimit, []string{"alpha"}, false, 422},
					{"beta|alpha", `fed_test{__tenant_id__="beta"}`, selected, []string{"beta"}, false, 200},
					{"beta|alpha|beta", `fed_test{job!="a"}`, withCollision, []string{"alpha", "beta"}, false, 200},
				} {
					calls = nil
					w := federationQuery(t.Context(), mux, mount, tc.scope, tc.expr, tc.ranged)
					want := tc.want
					if tc.code == http.StatusUnprocessableEntity {
						body, err := json.Marshal(response{Status: "error", ErrorType: "execution", Error: want})
						if err != nil {
							t.Fatal(err)
						}
						want = string(body)
					}
					if w.Code != tc.code || w.Header().Get("Content-Type") != "application/json" || w.Body.String() != want {
						t.Errorf("%s %q %q: %d %q, want %d %q", mount, tc.scope, tc.expr, w.Code, w.Body, tc.code, want)
					}
					if !reflect.DeepEqual(calls, tc.calls) {
						t.Errorf("Select calls %v, want %v", calls, tc.calls)
					}
				}
			}
		})
	}
}

func TestFederatedQueryRefusesBeforeSelect(t *testing.T) {
	const unauthorized = `{"status":"error","errorType":"unauthorized","error":"tenant is not authorized"}`
	const plain = "text/plain; charset=utf-8"
	const jsonType = "application/json"
	mux := federationAPI(t, 2, FrontendOptions{Coalesce: CoalesceOptions{MaxInflight: 4, MaxResponseBytes: 4096}},
		func(*http.Request) (*http.Response, error) {
			t.Error("refused request issued a Select")
			return nil, context.Canceled
		})
	for _, mount := range []string{"", "/prometheus"} {
		for _, tc := range []struct {
			scope, contentType, body string
			code                     int
			canceled                 bool
		}{
			{"alpha|unknown", jsonType, unauthorized, 401, false},
			{"alpha|", jsonType, unauthorized, 401, false},
			{"alpha|bad/id", plain, "tenant ID 'bad/id' contains unsupported character '/'\n", 401, false},
			{"alpha|..", plain, "tenant ID is '.' or '..'\n", 401, false},
			{"alpha|beta|gamma", plain, "too many tenant IDs present in the request. max: 2 actual: 3\n", 422, false},
			{"alpha||beta", plain, "too many tenant IDs present in the request. max: 2 actual: 3\n", 422, false},
			{"alpha|beta", jsonType, `{"status":"error","errorType":"canceled","error":"context canceled"}`, 499, true},
		} {
			ctx, cancel := context.WithCancel(t.Context())
			if tc.canceled {
				cancel()
			}
			// A virtual matcher on alpha would prune every other component if
			// authorization ran after selection.
			w := federationQuery(ctx, mux, mount, tc.scope, `fed_test{__tenant_id__="alpha"}`, false)
			cancel()
			if w.Code != tc.code || w.Header().Get("Content-Type") != tc.contentType || w.Body.String() != tc.body {
				t.Errorf("%s %q: %d %q %q", mount, tc.scope, w.Code, w.Header().Get("Content-Type"), w.Body)
			}
		}
	}
	disabled := federationAPI(t, 0, FrontendOptions{}, func(*http.Request) (*http.Response, error) {
		t.Error("disabled federation issued a Select")
		return nil, context.Canceled
	})
	w := federationQuery(t.Context(), disabled, "/prometheus", "alpha|beta", "fed_test", false)
	if w.Code != http.StatusUnauthorized || w.Body.String() != unauthorized {
		t.Fatalf("disabled federation: %d %s", w.Code, w.Body)
	}
}

func TestFederatedQueryCoalescesCanonicalScopes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{}, 3)
		release := make(chan struct{})
		defer close(release)
		mux := federationAPI(t, 2, FrontendOptions{Coalesce: CoalesceOptions{MaxInflight: 4, MaxResponseBytes: 4096}},
			func(r *http.Request) (*http.Response, error) {
				started <- struct{}{}
				<-release
				resp, _ := federationSelect(t, r)
				return resp, nil
			})
		responses := make(chan *httptest.ResponseRecorder, 3)
		run := func(mount, scope string) {
			responses <- federationQuery(t.Context(), mux, mount, scope, "fed_test", false)
		}
		go run("/prometheus", "beta|alpha|beta")
		<-started
		go run("/prometheus", "alpha|beta")
		go run("", "alpha|beta")
		synctest.Wait()
		if len(started) != 1 {
			t.Fatal("canonical scopes must share a flight, with a separate direct flight")
		}
		release <- struct{}{}
		release <- struct{}{}
		for range 3 {
			w := <-responses
			want, err := json.Marshal(response{Status: "error", ErrorType: "execution",
				Error: "error querying tenant_id alpha: " + oracleSeriesLimit})
			if err != nil {
				t.Fatal(err)
			}
			if w.Code != 422 || w.Header().Get("Content-Type") != "application/json" || !bytes.Equal(w.Body.Bytes(), want) {
				t.Fatalf("coalesced limit response %d %s", w.Code, w.Body)
			}
		}
	})
}
