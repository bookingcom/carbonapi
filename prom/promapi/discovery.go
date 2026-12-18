package promapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	jsoniter "github.com/json-iterator/go"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

// DiscoveryOptions controls discovery and the shared tenant federation cap.
// Each zero value disables its control.
type DiscoveryOptions struct {
	MaxQueryLookback           time.Duration `mapstructure:"max_query_lookback"`
	MaxSeriesQueryLimit        int           `mapstructure:"max_series_query_limit"`
	TenantFederationMaxTenants int           `mapstructure:"tenant_federation_max_tenants"`
}

func (o DiscoveryOptions) Validate() error {
	switch {
	case o.MaxQueryLookback < 0 || o.MaxQueryLookback%time.Millisecond != 0:
		return errors.New("prometheus.max_query_lookback must be zero or a positive whole number of milliseconds")
	case o.MaxSeriesQueryLimit < 0:
		return errors.New("prometheus.max_series_query_limit must be non-negative")
	case o.TenantFederationMaxTenants < 0:
		return errors.New("prometheus.tenant_federation_max_tenants must be non-negative")
	}
	return nil
}

// These are the boundary timestamps accepted by the Prometheus discovery API.
var (
	discoveryParser           = parser.NewParser(parser.Options{})
	discoveryMinTime          = time.Unix(math.MinInt64/1000+62135596801, 0).UTC()
	discoveryMaxTime          = time.Unix(math.MaxInt64/1000-62135596801, 999999999).UTC()
	discoveryMinTimeFormatted = discoveryMinTime.Format(time.RFC3339Nano)
	discoveryMaxTimeFormatted = discoveryMaxTime.Format(time.RFC3339Nano)
)

const (
	selectPath        = "select"
	labelNamesPath    = "labels"
	labelValuesPath   = "label_values"
	truncationWarning = "results truncated due to limit"
)

type discoveryQuery struct {
	start, end    int64
	selectors     [][]*labels.Matcher
	tenants       []string
	selectorUnion bool
}

// RegisterDiscovery mounts discovery at the direct and Prometheus-prefixed
// paths. Tenant stats belong to the separate, single-tenant intake API.
func (a *API) RegisterDiscovery(mux *http.ServeMux, prefix string) {
	for _, mount := range []string{"", "/prometheus"} {
		base := prefix + mount + "/api/v1/"
		frontend := mount != ""
		for _, route := range []struct {
			pattern, path, label string
		}{
			{"labels", labelNamesPath, "labels"},
			{"label/{name}/values", labelValuesPath, "label_values"},
			{"series", selectPath, "series"},
		} {
			policy := querierPolicy{
				discovery: true, getOnly: route.path == labelValuesPath, frontend: frontend,
				allowDelete: route.path == selectPath && a.frontendOnlyControl,
			}
			a.handle(mux, base+route.pattern, route.label, querierHTTP(func(w http.ResponseWriter, r *http.Request) {
				if policy.allowDelete && r.Method == http.MethodDelete {
					// Sealed inventories cannot delete series. Preserve the reference error.
					if _, ok := a.formatTenantScope(w, r); ok {
						writeError(w, http.StatusInternalServerError, "internal", errors.New("not implemented"))
					}
					return
				}
				a.discover(w, r, route.path, frontend)
			}, policy))
		}
	}
	a.handle(mux, prefix+"/api/v1/user_stats", "user_stats", frontendHTTP(a.userStats, true))
}

func (a *API) discover(w http.ResponseWriter, r *http.Request, path string, frontend bool) {
	allow := "GET, POST"
	if path == labelValuesPath {
		allow = "GET"
	}
	if r.Method != http.MethodGet && (r.Method != http.MethodPost || path == labelValuesPath) {
		w.Header().Set("Allow", allow)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	tenants, ok := a.discoveryTenants(w, r)
	if !ok {
		return
	}
	if err := parseBoundedForm(w, r); err != nil {
		var tooLarge *http.MaxBytesError
		if !frontend && path == selectPath {
			err = fmt.Errorf("error parsing form values: %w", err)
		}
		if frontend || path == selectPath || errors.As(err, &tooLarge) {
			writeError(w, http.StatusBadRequest, "bad_data", err)
			return
		}
		// Native label handlers use valid values from a partially parsed form.
	}

	var name string
	if path == labelValuesPath {
		name = r.PathValue("name")
		if strings.HasPrefix(name, "U__") {
			name = model.UnescapeName(name, model.ValueEncodingEscaping)
		}
		if !model.UTF8Validation.IsValidLabelName(name) {
			writeError(w, http.StatusBadRequest, "bad_data", fmt.Errorf("invalid label name: %q", name))
			return
		}
	}

	values := r.Form["match[]"]
	if path == selectPath && len(values) == 0 {
		writeError(w, http.StatusBadRequest, "bad_data", errors.New("no match[] parameter provided"))
		return
	}
	limit, ok := discoveryResultLimits.read(w, r, frontend)
	if !ok {
		return
	}
	start, err := parseDiscoveryTime(r, "start", discoveryMinTime)
	if err != nil {
		writeInvalidParam(w, "start", err)
		return
	}
	end, err := parseDiscoveryTime(r, "end", discoveryMaxTime)
	if err != nil {
		writeInvalidParam(w, "end", err)
		return
	}
	if frontend && end.Before(start) {
		writeInvalidParam(w, "end", errors.New("end timestamp must not be before start time"))
		return
	}
	selectors, err := discoveryMatchers(values)
	if err != nil {
		if path == selectPath {
			err = invalidParam("match[]", err)
		}
		writeError(w, http.StatusBadRequest, "bad_data", err)
		return
	}

	timeout := a.limits.defaults().Timeout
	if value := r.Form.Get("timeout"); value != "" {
		requested, err := parseDuration(value)
		if err != nil {
			writeInvalidParam(w, "timeout", err)
			return
		}
		timeout = min(timeout, requested)
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	q := discoveryQuery{
		start: start.UnixMilli(), end: end.UnixMilli(), selectors: selectors, tenants: tenants,
		selectorUnion: len(values) > 1,
	}
	if window := a.discovery.MaxQueryLookback; window > 0 {
		q.start = max(q.start, time.Now().Add(-window).UnixMilli())
	}
	if path == selectPath {
		if err := a.limits.validatePartialRange(q.start, q.end, http.StatusUnprocessableEntity); err != nil {
			a.writeEvaluationError(w, err)
			return
		}
		a.writeSeries(w, ctx, q, limit)
	} else {
		a.writeLabels(w, ctx, q, path, name, limit)
	}
}

func parseDiscoveryTime(r *http.Request, param string, fallback time.Time) (time.Time, error) {
	value := r.Form.Get(param)
	switch value {
	case discoveryMinTimeFormatted:
		return discoveryMinTime, nil
	case discoveryMaxTimeFormatted:
		return discoveryMaxTime, nil
	}
	t, err := parseTime(value, fallback)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid time value for '%s': %w", param, err)
	}
	return t, nil
}

func discoveryMatchers(values []string) ([][]*labels.Matcher, error) {
	if len(values) == 0 {
		return [][]*labels.Matcher{nil}, nil
	}
	var out [][]*labels.Matcher
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		matchers, err := discoveryParser.ParseMetricSelector(value)
		if err != nil {
			return nil, err
		}
		out = append(out, matchers)
		seen[value] = struct{}{}
	}
	for _, matchers := range out {
		if !slices.ContainsFunc(matchers, func(m *labels.Matcher) bool { return !m.Matches("") }) {
			return nil, errors.New("match[] must contain at least one non-empty matcher")
		}
	}
	return out, nil
}

type discoveryAdmissionError struct{ error }

func (a *API) forEachDiscoveryRequest(ctx context.Context, q discoveryQuery, visit func(promwire.SelectRequest) error) error {
	if q.start > q.end {
		return nil
	}
	federated := len(q.tenants) > 1
	for _, selector := range q.selectors {
		backendMatchers := selector
		var tenantMatchers []*labels.Matcher
		if federated {
			tenantMatchers, backendMatchers = federationMatchers(selector)
		}
		req := promwire.SelectRequest{
			Start: q.start, End: q.end, Matchers: wireMatchers(backendMatchers), FederatedDiscovery: federated,
		}
		for _, tenant := range q.tenants {
			if !eligibleTenant(tenant, tenantMatchers) {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			req.Tenant = tenant
			// A federated request acquires capacity for each actual tenant.
			// Overlapping federation scopes then use the same tenant cap.
			release, err := a.admission.acquire(ctx, tenant)
			if err != nil {
				return discoveryAdmissionError{err}
			}
			err = func() error {
				defer release()
				return visit(req)
			}()
			if err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (a *API) writeSeries(w http.ResponseWriter, ctx context.Context, q discoveryQuery, limit int) {
	sets := make(map[string]labels.Labels)
	err := a.forEachDiscoveryRequest(ctx, q, func(req promwire.SelectRequest) error {
		req.LabelsOnly = true
		for _, b := range a.backends {
			err := b.selectSeries(ctx, req, func(in promwire.Series) error {
				if len(in.Samples) != 0 {
					return errors.New("select backend returned samples for series discovery")
				}
				ls, err := selectRowLabels(in, selectLabels)
				if err != nil {
					return err
				}
				if req.FederatedDiscovery {
					ls = withTenantLabel(ls, req.Tenant)
				}
				sets[string(ls.Bytes(nil))] = ls
				if maxSeries := a.discovery.MaxSeriesQueryLimit; maxSeries > 0 && len(sets) > maxSeries {
					return seriesLimitError(maxSeries)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		writeDiscoveryError(w, err)
		return
	}
	out := make([]labels.Labels, 0, len(sets))
	for _, ls := range sets {
		out = append(out, ls)
	}
	slices.SortFunc(out, labels.Compare)
	out, truncated := limitDiscovery(out, limit)
	writeDiscoveryData(w, truncated, func(stream *jsoniter.Stream) {
		stream.WriteArrayStart()
		for i, ls := range out {
			if i > 0 {
				stream.WriteMore()
			}
			writeLabelSet(stream, ls)
			if stream.Buffered() >= 32<<10 {
				if err := stream.Flush(); err != nil {
					return
				}
			}
		}
		stream.WriteArrayEnd()
	})
}

func (a *API) writeLabels(w http.ResponseWriter, ctx context.Context, q discoveryQuery, path, name string, limit int) {
	set := make(map[string]struct{})
	var duplicateOriginal bool
	err := a.forEachDiscoveryRequest(ctx, q, func(req promwire.SelectRequest) error {
		var hasTenant, hasOriginal bool
		req.Label = name
		if req.FederatedDiscovery {
			switch name {
			case tenantLabel:
				set[req.Tenant] = struct{}{}
				return nil
			case originalTenantLabel:
				req.Label = tenantLabel
			}
		}
		for _, b := range a.backends {
			err := b.readSelect(ctx, path, req, func(body io.Reader) error {
				return promwire.ReadLabelResponse(body, func(value string) error {
					if req.FederatedDiscovery && path == labelNamesPath {
						switch value {
						case tenantLabel:
							hasTenant = true
							value = originalTenantLabel
						case originalTenantLabel:
							hasOriginal = true
						}
					}
					set[value] = struct{}{}
					return nil
				})
			})
			if err != nil {
				return err
			}
		}
		duplicateOriginal = duplicateOriginal || hasTenant && hasOriginal
		return nil
	})
	if err != nil {
		if failure, ok := historySelectFailure(err); ok {
			// Label discovery reports a raw storage diagnostic as an execution error.
			writeError(w, http.StatusUnprocessableEntity, "execution", failure)
			return
		}
		writeDiscoveryError(w, err)
		return
	}
	if len(q.tenants) > 1 && path == labelNamesPath && q.start <= q.end {
		set[tenantLabel] = struct{}{}
	}
	values := make([]string, 0, len(set))
	for v := range set {
		values = append(values, v)
	}
	if duplicateOriginal && !q.selectorUnion {
		// A single lookup renames the reserved label after collecting the
		// source's names. A union of match[] lookups deduplicates afterwards.
		values = append(values, originalTenantLabel)
	}
	slices.Sort(values)
	values, truncated := limitDiscovery(values, limit)
	writeDiscoveryData(w, truncated, func(stream *jsoniter.Stream) { stream.WriteVal(values) })
}

func limitDiscovery[T any](values []T, limit int) ([]T, bool) {
	if limit > 0 && len(values) > limit {
		return values[:limit], true
	}
	return values, false
}

type seriesLimitError int

func (e seriesLimitError) Error() string {
	return fmt.Sprintf("the query exceeded the max_series_query_limit limit (limit: %d) (err-mimir-max-series-query-limit)", int(e))
}

type labelConsistencyError string

func (e labelConsistencyError) Error() string {
	return "failed to fetch some blocks (err-mimir-store-consistency-check-failed). The failed blocks are: " + string(e)
}

func writeDiscoveryError(w http.ResponseWriter, err error) {
	var admission discoveryAdmissionError
	if errors.As(err, &admission) {
		writeAdmissionError(w, admission.error, false)
		return
	}
	var consistency labelConsistencyError
	var exceeded seriesLimitError
	var seriesLimit fetchedSeriesLimitError
	var gatewayLimit storeGatewayLimitError
	var status *selectHTTPError
	switch {
	case errors.As(err, &consistency):
		writeError(w, http.StatusUnprocessableEntity, "execution", consistency)
	case errors.As(err, &exceeded), errors.As(err, &seriesLimit), errors.As(err, &gatewayLimit):
		writeQueryError(w, err)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeQueryError(w, err)
	case errors.As(err, &status) && status.code == http.StatusGatewayTimeout &&
		status.message == backendQueryTimeout:
		writeQueryError(w, context.DeadlineExceeded)
	case errors.As(err, &status) && (status.code == http.StatusBadRequest || status.code == http.StatusUnprocessableEntity):
		if limit := backendSeriesLimit(status.message); limit > 0 {
			if status.path == selectPath {
				writeQueryError(w, fetchedSeriesError(limit))
			} else {
				writeQueryError(w, errors.New("query rejected by go-carbon: "+status.message))
			}
			return
		}
		writeQueryError(w, promql.ErrStorage{Err: err})
	default:
		writeQueryError(w, promql.ErrStorage{Err: err})
	}
}

// Write series labels in label order and with the Prometheus label JSON escaping.
func writeLabelSet(stream *jsoniter.Stream, ls labels.Labels) {
	stream.WriteObjectStart()
	first := true
	ls.Range(func(l labels.Label) {
		if !first {
			stream.WriteMore()
		}
		first = false
		stream.WriteObjectField(l.Name)
		stream.WriteString(l.Value)
	})
	stream.WriteObjectEnd()
}

func writeDiscoveryData(w http.ResponseWriter, truncated bool, write func(*jsoniter.Stream)) {
	w.Header().Set("Content-Type", "application/json")
	stream := jsoniter.NewStream(jsoniter.ConfigCompatibleWithStandardLibrary, w, 512)
	stream.WriteRaw(`{"status":"success","data":`)
	write(stream)
	if truncated {
		stream.WriteRaw(`,"warnings":[`)
		stream.WriteString(truncationWarning)
		stream.WriteArrayEnd()
	}
	stream.WriteObjectEnd()
	_ = stream.Flush()
}
