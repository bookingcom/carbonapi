package promapi

import (
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/promql"
)

// The frontend uses the longest positive retention period in a federated
// request. No configured period means the request has no retention cutoff.
func (a *API) retentionCutoff(frontend bool, tenant string, sources []string) time.Time {
	if !frontend || len(a.retentionPeriods) == 0 {
		return time.Time{}
	}
	period := a.retentionPeriods[tenant]
	for _, source := range sources {
		period = max(period, a.retentionPeriods[source])
	}
	if period == 0 {
		return time.Time{}
	}
	return time.UnixMilli(time.Now().Add(-period).UnixMilli()).UTC()
}

func (a *API) queryLookbackCutoff() time.Time {
	if window := a.discovery.MaxQueryLookback; window > 0 {
		return time.Now().Add(-window).Truncate(time.Millisecond)
	}
	return time.Time{}
}

func (a *API) writeExpiredQuery(w http.ResponseWriter, r *http.Request) {
	format := negotiateQueryFormat(strings.Join(r.Header.Values("Accept"), ","))
	a.writeQueryResult(w, &promql.Result{Value: promql.Matrix{}}, "", 0, format, true, false, nil)
}

// A fully expired remote-read subquery passes through unchanged. Unlike the
// PromQL response, the frontend's empty matrix cannot replace its result.
func clampRemoteRead(query *prompb.Query, cutoff int64) {
	if query.EndTimestampMs < cutoff || query.StartTimestampMs >= cutoff {
		return
	}
	query.StartTimestampMs = cutoff
	if hints := query.Hints; hints != nil {
		hints.StartMs = max(hints.StartMs, cutoff)
		hints.EndMs = min(hints.EndMs, query.EndTimestampMs)
	}
}
