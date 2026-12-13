package promapi

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
)

func TestInstantGroupOrderWithSourceSeries(t *testing.T) {
	const groups = 32
	input := make([]engineFixtureSeries, 0, groups)
	wantLegacy := make([]string, 0, groups)
	for i := range groups {
		persona := fmt.Sprintf("%02d", groups-i-1)
		wantLegacy = append(wantLegacy, persona)
		input = append(input, engineFixtureSeries{
			metric: "deployments",
			labels: []promwire.Label{{Name: "ordinal", Value: fmt.Sprintf("%02d", i)}, {Name: "persona", Value: persona}},
			points: []promwire.Sample{{Timestamp: 11000, Value: float64(i + 1)}},
		})
	}
	// The last chunk contributes metadata for the first active group. Its
	// samples straddle the fetch interval, so it contributes no values.
	var metadata []byte
	for _, label := range []promwire.Label{{Name: "__name__", Value: "deployments"}, {Name: "ordinal", Value: "99"}, {Name: "persona", Value: wantLegacy[0]}} {
		field := fixtureBytes(nil, 1, []byte(label.Name))
		field = fixtureBytes(field, 2, []byte(label.Value))
		metadata = fixtureBytes(metadata, 1, field)
	}
	wantSource := append(slices.Clone(wantLegacy[1:]), wantLegacy[0])

	for _, route := range []struct {
		prefix string
		split  time.Duration
	}{{"", 0}, {"/prometheus", 24 * time.Hour}} {
		t.Run(route.prefix, func(t *testing.T) {
			reader := func(echo bool) *http.ServeMux {
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					wire, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
						return
					}
					window, err := decodeFixtureWindow(wire)
					if err != nil {
						t.Error(err)
						return
					}
					data := encodeEngineFixture(input, wire, window)
					if r.Header.Get("X-Prom-Select-Metadata") == "chunks" {
						data = fixtureBytes(data, 2, metadata)
						if echo {
							w.Header().Set(selectCapabilitiesHeader, "source-series")
						}
					}
					w.Header().Set("Content-Type", promwire.ContentType)
					_, _ = w.Write(data)
				})
				api := demandTestAPI(t, "strict", route.split, handler)
				mux := http.NewServeMux()
				api.RegisterQueries(mux, "")
				return mux
			}
			withSource, legacy := reader(true), reader(false)
			group := strictFixtureRequest(route.prefix, "query", "group by (persona) (deployments)")
			for _, target := range []struct {
				server *http.ServeMux
				want   []string
			}{{withSource, wantSource}, {legacy, wantLegacy}} {
				reply := group.serve(target.server)
				var result struct {
					Data struct {
						Result []struct {
							Metric map[string]string
							Value  []json.RawMessage
						}
					}
				}
				if err := json.Unmarshal(reply.Body.Bytes(), &result); reply.Code != 200 || err != nil {
					t.Fatalf("group status %d, body %s, error %v", reply.Code, reply.Body, err)
				}
				got := make([]string, 0, groups)
				for _, sample := range result.Data.Result {
					got = append(got, sample.Metric["persona"])
					if len(sample.Value) != 2 || string(sample.Value[0]) != "11" || string(sample.Value[1]) != `"1"` {
						t.Fatalf("group sample %s: %s", sample.Metric["persona"], sample.Value)
					}
				}
				if !slices.Equal(got, target.want) {
					t.Fatalf("group order %v, want %v", got, target.want)
				}
			}
			// A global sort consumes values before aggregation. Range responses
			// also retain their existing matrix ordering.
			for _, unchanged := range []engineRouteRequest{
				strictFixtureRequest(route.prefix, "query", "group by (persona) (sort(deployments))"),
				strictFixtureRequest(route.prefix, "query_range", "group by (persona) (deployments)"),
			} {
				got, want := unchanged.serve(withSource), unchanged.serve(legacy)
				if got.Code != 200 || want.Code != got.Code || got.Body.String() != want.Body.String() {
					t.Fatalf("%s %s: source %d %s, legacy %d %s", unchanged.endpoint, unchanged.params.Get("query"), got.Code, got.Body, want.Code, want.Body)
				}
			}
		})
	}
}
