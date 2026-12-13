package promapi

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

const tenantLabel = "__tenant_id__"
const originalTenantLabel = "original_" + tenantLabel

// Authorize the complete scope before issuing any reads. An unlisted source
// fails the request even if a selector would prune it.
func (a *API) discoveryTenants(w http.ResponseWriter, r *http.Request) ([]string, bool) {
	if tenant, ok := a.authorizedTenant(r); ok {
		return []string{tenant}, true
	}
	return a.federationTenants(w, r)
}

func (a *API) federationTenants(w http.ResponseWriter, r *http.Request) ([]string, bool) {
	values := r.Header.Values(TenantHeader)
	limit := a.discovery.TenantFederationMaxTenants
	if limit == 0 || len(values) > 1 {
		writeUnauthorized(w)
		return nil, false
	}
	if len(values) == 0 || values[0] == "" {
		writeMissingTenant(w, r)
		return nil, false
	}
	tenants := strings.Split(values[0], "|")
	for _, tenant := range tenants {
		// An empty component counts toward the scope cap, but cannot select
		// data because the allowlist never contains an empty tenant ID.
		switch tenant {
		case "":
			continue
		case ".", "..":
			http.Error(w, "tenant ID is '.' or '..'", http.StatusUnauthorized)
			return nil, false
		}
		if err := ValidateTenantID(tenant); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return nil, false
		}
	}
	slices.Sort(tenants)
	tenants = slices.Compact(tenants)
	if len(tenants) > limit {
		http.Error(w, fmt.Sprintf("too many tenant IDs present in the request. max: %d actual: %d", limit, len(tenants)), http.StatusUnprocessableEntity)
		return nil, false
	}
	for _, tenant := range tenants {
		if _, ok := a.tenants[tenant]; tenant == "" || !ok {
			writeUnauthorized(w)
			return nil, false
		}
	}
	return tenants, true
}

// Match virtual tenant labels before fanout. The original source label is
// independent of tenant eligibility and stays a storage-side predicate.
func federationMatchers(ms []*labels.Matcher) (tenantMatchers, backendMatchers []*labels.Matcher) {
	backendMatchers = make([]*labels.Matcher, 0, len(ms))
	for _, m := range ms {
		switch m.Name {
		case tenantLabel:
			tenantMatchers = append(tenantMatchers, m)
		case originalTenantLabel:
			renamed := *m
			renamed.Name = tenantLabel
			backendMatchers = append(backendMatchers, &renamed)
		default:
			backendMatchers = append(backendMatchers, m)
		}
	}
	return tenantMatchers, backendMatchers
}

func eligibleTenant(tenant string, ms []*labels.Matcher) bool {
	for _, m := range ms {
		if !m.Matches(tenant) {
			return false
		}
	}
	return true
}

func withTenantLabel(ls labels.Labels, tenant string) labels.Labels {
	builder := labels.NewBuilder(ls)
	if ls.Has(tenantLabel) {
		builder.Set(originalTenantLabel, ls.Get(tenantLabel))
	}
	builder.Set(tenantLabel, tenant)
	return builder.Labels()
}

func (q queryable) forTenant(tenant string) queryable {
	q.tenant = tenant
	if limit, ok := q.sourceSeriesLimits[tenant]; ok {
		q.limits.MaxFetchedSeries = limit
	}
	return q
}

// Use the existing physical reader per source so it retains its replica merge,
// bounds, and typed limit errors. Tenant labels must be added before evaluation.
type federatedQuerier struct{ *querier }

func (q federatedQuerier) Select(ctx context.Context, _ bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	return q.selectSources(ctx, hints, matchers, nil)
}

func (q federatedQuerier) SelectParsed(ctx context.Context, hints *storage.SelectHints, alignedStart int64, selector *parser.VectorSelector) storage.SeriesSet {
	return q.selectSources(ctx, hints, selector.LabelMatchers, &alignedStart)
}

// Pushing down PromQL aggregation or a join could evaluate virtual labels
// before they exist. Physical selector bounds and source metadata still apply.
func (federatedQuerier) PrepareSelectDemand(*parser.EvalStmt, int, bool) bool { return false }

func (q federatedQuerier) SelectDemandParsed(ctx context.Context, hints *storage.SelectHints, selector *parser.VectorSelector) storage.SeriesSet {
	return q.selectSources(ctx, hints, selector.LabelMatchers, nil)
}

func (q federatedQuerier) selectSources(ctx context.Context, hints *storage.SelectHints, matchers []*labels.Matcher, alignedStart *int64) storage.SeriesSet {
	tenantMatchers, backendMatchers := federationMatchers(matchers)
	var all []*series
	for _, tenant := range q.sources {
		if err := ctx.Err(); err != nil {
			return storage.ErrSeriesSet(err)
		}
		if !eligibleTenant(tenant, tenantMatchers) {
			continue
		}
		source := *q.querier
		source.queryable = source.queryable.forTenant(tenant)
		set := source.selectSeries(ctx, hints, backendMatchers, alignedStart, nil, nil)
		if err := ctx.Err(); err != nil {
			return storage.ErrSeriesSet(err)
		}
		for set.Next() {
			row := set.At().(*series)
			row.labels = withTenantLabel(row.labels, tenant)
			all = append(all, row)
		}
		if err := set.Err(); err != nil {
			return storage.ErrSeriesSet(federatedSelectError{tenant: tenant, cause: err})
		}
	}
	slices.SortStableFunc(all, func(a, b *series) int { return labels.Compare(a.labels, b.labels) })
	return &seriesSet{series: all}
}

type federatedSelectError struct {
	tenant string
	cause  error
}

func (e federatedSelectError) Error() string {
	return "error querying tenant_id " + e.tenant + ": " + e.cause.Error()
}

func (e federatedSelectError) Unwrap() error { return e.cause }
