package promapi

import (
	"context"
	"io"
	"net/http"
	"net/url"
)

// BackendsReady checks the same origins and TLS clients that serve queries.
// Reads fan out to all of them, so each origin must answer successfully.
func (a *API) BackendsReady(ctx context.Context) bool {
	for _, b := range a.backends {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.url+"/ready", nil)
		if err != nil {
			return false
		}
		resp, err := b.do(req)
		if err != nil {
			return false
		}
		// Read the small health response to reuse the connection and catch
		// cancellations that occur after the response headers arrive.
		_, readErr := io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || readErr != nil {
			return false
		}
	}
	return len(a.backends) != 0 && ctx.Err() == nil
}

// ProbeQuery evaluates a tenant's instant query using the regular query
// implementation. The caller limits background concurrency and supplies a
// deadline. Probes have no foreground admission slot or coalescing entry.
func (a *API) ProbeQuery(ctx context.Context, tenant, query string) bool {
	values := url.Values{"query": {query}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/query?"+values.Encode(), nil)
	if err != nil {
		return false
	}
	req.Header.Set(TenantHeader, tenant)

	probe := *a
	probe.admission = nil
	probe.coalescer = nil
	out := &probeResponse{header: make(http.Header)}
	probe.Query(out, req)
	return out.status == http.StatusOK && ctx.Err() == nil
}

type probeResponse struct {
	header http.Header
	status int
}

func (w *probeResponse) Header() http.Header { return w.header }

func (w *probeResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *probeResponse) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return len(p), nil
}
