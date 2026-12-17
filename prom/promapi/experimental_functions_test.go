package promapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestTenantExperimentalFunctions(t *testing.T) {
	const denied = `{"status":"error","errorType":"bad_data","error":"invalid parameter \"query\": function \"%s\" is not enabled for tenant %s"}`
	const vector = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1704067395,"1"]}]}}`
	const matrix = `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1704067395,"1"],[1704067410,"1"]]}]}}`

	a, err := NewWithFrontendOptions(nil, []string{"demo", "enabled", "selective", "mixed", "space"}, nil, 24*time.Hour,
		DiscoveryOptions{TenantFederationMaxTenants: 4}, QueryLimits{MaxTotalLength: 3 * time.Hour, MaxLength: 2 * time.Hour}, FrontendOptions{
			Engine: "strict", ParseCache: ParseCacheOptions{MaxEntries: 128, MaxBytes: 1 << 20},
			ExperimentalFunctions: map[string]string{"enabled": "all", "selective": "limit_ratio", "mixed": "limitk,info", "space": "limitk, info"},
		})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	a.RegisterQueries(mux, "")
	a.RegisterDiscovery(mux, "")

	request := func(t *testing.T, path, tenant, query string, params url.Values, wantStatus int, wantBody string) {
		t.Helper()
		params.Set("query", query)
		req := httptest.NewRequest(http.MethodGet, path+"?"+params.Encode(), nil)
		req.Header.Set(TenantHeader, tenant)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != wantStatus || w.Body.String() != wantBody {
			t.Fatalf("got HTTP %d %s, want HTTP %d %s", w.Code, w.Body, wantStatus, wantBody)
		}
	}
	paramsFor := func(endpoint string) url.Values {
		if endpoint == "query_range" {
			return url.Values{"start": {"1704067395"}, "end": {"1704067410"}, "step": {"15"}}
		}
		return url.Values{"time": {"1704067395"}}
	}
	for _, endpoint := range []string{"query", "query_range"} {
		t.Run(endpoint, func(t *testing.T) {
			path := "/prometheus/api/v1/" + endpoint
			// These cover the shapes that previously surfaced the upstream feature flag error.
			for _, row := range []struct{ name, expr string }{
				{"bare", "limit_ratio(2, binary_float)"},
				{"parameter parenthesized", "limit_ratio(((2)), binary_float)"},
				{"parameter aggregated", "limit_ratio(scalar(sum(vector(2))), binary_float)"},
				{"parameter subquery", "limit_ratio(scalar(last_over_time(vector(2)[1m:15s])), binary_float)"},
				{"parenthesized", "((limit_ratio(2, binary_float)))"},
				{"negated", "-(limit_ratio(2, binary_float))"},
				{"nested", `label_replace(limit_ratio(2, binary_float), "probe", "1", "__name__", "never_matches")`},
				{"aggregated", "sum without (__name__) (limit_ratio(2, binary_float))"},
				{"subquery", "last_over_time((limit_ratio(2, binary_float))[1m:15s])"},
				{"parameter negated", "limit_ratio(-(2), binary_float)"},
				{"parameter nested", "limit_ratio(scalar(vector(2)), binary_float)"},
			} {
				t.Run(row.name, func(t *testing.T) {
					request(t, path, "demo", row.expr, paramsFor(endpoint), 400, fmt.Sprintf(denied, "limit_ratio", "demo"))
				})
			}
			for _, fn := range []struct{ name, args string }{
				{"limitk", "1, up"},
				{"sort_by_label", `up, "job"`}, {"sort_by_label_desc", `up, "job"`},
				{"info", "up"},
				{"first_over_time", "up[1m]"}, {"mad_over_time", "up[1m]"},
				{"ts_of_first_over_time", "up[1m]"}, {"ts_of_last_over_time", "up[1m]"},
				{"ts_of_min_over_time", "up[1m]"}, {"ts_of_max_over_time", "up[1m]"},
			} {
				t.Run(fn.name, func(t *testing.T) {
					request(t, path, "demo", fn.name+"("+fn.args+")", paramsFor(endpoint), 400,
						fmt.Sprintf(denied, fn.name, "demo"))
				})
			}
			want := vector
			if endpoint == "query_range" {
				want = matrix
			}
			const expr = "limitk(1, vector(1))"
			request(t, path, "enabled", expr, paramsFor(endpoint), 200, want)
			request(t, path, "demo", expr, paramsFor(endpoint), 400, fmt.Sprintf(denied, "limitk", "demo"))
			request(t, path, "mixed", "info("+expr+")", paramsFor(endpoint), 200, want)
			request(t, path, "space", "info("+expr+")", paramsFor(endpoint), 400, fmt.Sprintf(denied, "info", "space"))
			request(t, path, "selective", "limit_ratio(1, vector(1))", paramsFor(endpoint), 200, want)
			request(t, path, "selective", "limit_ratio(1, "+expr+")", paramsFor(endpoint), 400, fmt.Sprintf(denied, "limitk", "selective"))
			request(t, path, "enabled|demo", expr, paramsFor(endpoint), 400, fmt.Sprintf(denied, "limitk", "demo"))
			request(t, "/api/v1/"+endpoint, "demo", expr, paramsFor(endpoint), 200, want)
		})
	}

	t.Run("precedence", func(t *testing.T) {
		const bad = `{"status":"error","errorType":"bad_data","error":"invalid parameter \"query\": `
		const instant = "/prometheus/api/v1/query"
		const ranged = "/prometheus/api/v1/query_range"
		const expression = "limitk(1, binary_float)"
		request(t, instant, "demo", "limit_ratio(0.5, binary_float) + )", paramsFor("query"), 400,
			bad+`1:35: parse error: unexpected right parenthesis ')'"}`)
		request(t, instant, "demo", "limit_ratio(binary_float, binary_float)", paramsFor("query"), 400,
			bad+`1:13: parse error: expected type scalar in aggregation parameter, got instant vector"}`)
		p := paramsFor("query_range")
		p.Set("end", "1704081795")
		p.Set("step", "60")
		request(t, ranged, "demo", expression, p, 400,
			`{"status":"error","errorType":"bad_data","error":"the total query time range exceeds the limit (query length: 4h0m0s, limit: 3h0m0s) (err-mimir-max-total-query-length). To adjust the related per-tenant limit, configure -query-frontend.max-total-query-length, or contact your service administrator."}`)
		request(t, ranged, "demo", expression+" + )", p, 400, bad+`1:28: parse error: unexpected right parenthesis ')'"}`)
		request(t, ranged, "demo", "("+expression+")[1m:15s]", paramsFor("query_range"), 400,
			fmt.Sprintf(denied, "limitk", "demo"))
		request(t, ranged, "enabled", "("+expression+")[1m:15s]", paramsFor("query_range"), 400,
			bad+`query expression produces a range vector, but expression for range queries must produce an instant vector or scalar"}`)
	})

	t.Run("experimental admission precedes selector length", func(t *testing.T) {
		const path = "/prometheus/api/v1/query"
		const expr = "limitk(1, sum_over_time(binary_float[3h]))"
		request(t, path, "demo", expr, paramsFor("query"), 400, fmt.Sprintf(denied, "limitk", "demo"))
		request(t, path, "enabled", expr, paramsFor("query"), 422,
			`{"status":"error","errorType":"execution","error":"the query exceeded the max_query_length limit (limit: 2h0m0s) (err-mimir-max-query-length)"}`)
	})

	t.Run("other routes", func(t *testing.T) {
		prefix := "/prometheus/api/v1/"
		const expr = "limitk(1, binary_float)"
		request(t, prefix+"format_query", "demo", expr, url.Values{}, 200, `{"status":"success","data":"limitk(1, binary_float)"}`)
		request(t, prefix+"query_exemplars", "demo", "info(vector(1))", url.Values{}, 204, "")
		for _, route := range []string{"series", "labels", "label/job/values"} {
			message := `1:7: parse error: unexpected \"(\"`
			if route == "series" {
				message = `invalid parameter \"match[]\": ` + message
			}
			request(t, prefix+route, "demo", "", url.Values{"match[]": {expr}}, 400,
				`{"status":"error","errorType":"bad_data","error":"`+message+`"}`)
		}
	})

	t.Run("ordinary syntax", func(t *testing.T) {
		const path = "/prometheus/api/v1/query"
		for _, expr := range []string{"vector(1) # limitk(1, up)", "vector(1) # info(up)"} {
			request(t, path, "demo", expr, paramsFor("query"), 200, vector)
		}
		request(t, path, "demo", "histogram_quantiles(up, \"q\", 0.1, 0.5)", paramsFor("query"), 400,
			`{"status":"error","errorType":"bad_data","error":"invalid parameter \"query\": 1:1: parse error: unknown function with name \"histogram_quantiles\""}`)
		for _, fn := range []string{"holt_winters", "double_exponential_smoothing"} {
			expr := fmt.Sprintf("%s((vector(1))[1m:15s],0.5,0.5)", fn)
			request(t, path, "demo", expr, paramsFor("query"), 200, vector)
		}
	})
}
