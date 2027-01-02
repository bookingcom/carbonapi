package carbonapi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sort"
	"strings"
	"syscall"

	"github.com/bookingcom/carbonapi/pkg/backend"
	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/tldcache"
	"github.com/bookingcom/carbonapi/pkg/types"
	"github.com/dgryski/go-expirecache"
	"go.uber.org/zap"
)

// Find executes find request by checking cache and sending it to the backends.
func Find(cache *expirecache.Cache, TLDPrefixes []tldcache.TopLevelDomainPrefix, NotFoundWhenTLDCacheMiss bool, backends []backend.Backend, ctx context.Context,
	originalQuery string, ms *ZipperPrometheusMetrics, lg *zap.Logger) (types.Matches, error) {
	request := types.NewFindRequest(originalQuery)
	bs, tldCacheMiss := tldcache.FilterBackendByTopLevelDomain(cache, TLDPrefixes, backends, []string{originalQuery})
	if NotFoundWhenTLDCacheMiss && tldCacheMiss {
		return types.Matches{}, types.ErrNotFound(fmt.Sprintf(
			"%s: %s", tldcache.TLDCacheMissErr, originalQuery))
	}
	var filteredByPathCache bool
	bs, filteredByPathCache = backend.Filter(bs, []string{originalQuery})
	request.PathCacheFiltered = filteredByPathCache
	if filteredByPathCache {
		ms.PathCacheFilteredRequests.Inc()
	}
	metrics, errs := backend.Finds(ctx, bs, request, ms.FindOutDuration)
	err := errorsFanIn(errs, len(bs), ms)

	if err != nil {
		var notFound types.ErrNotFound
		if !errors.As(err, &notFound) {
			return metrics, err
		}
	}

	sort.Slice(metrics.Matches, func(i, j int) bool {
		if metrics.Matches[i].Path < metrics.Matches[j].Path {
			return true
		}
		if metrics.Matches[i].Path > metrics.Matches[j].Path {
			return false
		}
		return metrics.Matches[i].Path < metrics.Matches[j].Path
	})

	return metrics, nil
}

// Render executes the render request by checking cache and sending it to the backends.
func Render(cache *expirecache.Cache, TLDPrefixes []tldcache.TopLevelDomainPrefix, NotFoundWhenTLDCacheMiss bool, backends []backend.Backend, mismatchConfig cfg.RenderReplicaMismatchConfig, ctx context.Context,
	target string, from int64, until int64, ms *ZipperPrometheusMetrics, lg *zap.Logger) ([]types.Metric, error) {

	request := types.NewRenderRequest([]string{target}, int32(from), int32(until))
	bs, tldCacheMiss := tldcache.FilterBackendByTopLevelDomain(cache, TLDPrefixes, backends, request.Targets)
	if NotFoundWhenTLDCacheMiss && tldCacheMiss {
		return nil, types.ErrNotFound(fmt.Sprintf(
			"%s: %s", tldcache.TLDCacheMissErr, strings.Join(request.Targets, ",")))
	}
	var filteredByPathCache bool
	bs, filteredByPathCache = backend.Filter(bs, request.Targets)
	request.PathCacheFiltered = filteredByPathCache
	if filteredByPathCache {
		ms.PathCacheFilteredRequests.Inc()
	}
	request.FinalReplica = finalRenderAttempt(backends, bs)
	metrics, stats, errs := backend.Renders(ctx, bs, request, mismatchConfig, lg)
	replies := []backend.GroupedRenderReply{{Metrics: metrics, Stats: stats, Errors: errs}}
	recoverRoutedRenders(ctx, backends, [][]backend.Backend{bs}, []types.RenderRequest{request}, replies, mismatchConfig, lg)
	metrics, stats, errs = replies[0].Metrics, replies[0].Stats, replies[0].Errors
	ms.Renders.Add(float64(stats.DataPointCount))
	ms.RenderMismatches.Add(float64(stats.MismatchCount))
	ms.RenderFixedMismatches.Add(float64(stats.FixedMismatchCount))
	err := renderErrorsFanIn(metrics, errs, len(bs), ms)
	if err != nil {
		return metrics, err
	}

	if stats.MismatchCount > stats.FixedMismatchCount {
		ms.RenderMismatchedResponses.Inc()
	}

	return metrics, err
}

// Info executes the info request by checking cache and sending it to the backends.
func Info(cache *expirecache.Cache, TLDPrefixes []tldcache.TopLevelDomainPrefix, NotFoundWhenTLDCacheMiss bool, backends []backend.Backend, ctx context.Context,
	target string, ms *ZipperPrometheusMetrics, lg *zap.Logger) ([]types.Info, error) {
	request := types.NewInfoRequest(target)

	bs, tldCacheMiss := tldcache.FilterBackendByTopLevelDomain(cache, TLDPrefixes, backends, []string{target})
	if NotFoundWhenTLDCacheMiss && tldCacheMiss {
		return nil, types.ErrNotFound(fmt.Sprintf(
			"%s: %s", tldcache.TLDCacheMissErr, target))
	}
	var filteredByPathCache bool
	bs, filteredByPathCache = backend.Filter(bs, []string{target})
	if filteredByPathCache {
		ms.PathCacheFilteredRequests.Inc()
	}

	infos, errs := backend.Infos(ctx, bs, request)
	err := errorsFanIn(errs, len(bs), ms)

	return infos, err
}

// Backend fan-in has already recovered errors within answered replica groups.
// Remaining real errors need data to recover; an unrelated empty reply is
// insufficient. Not-found answers may cover unreachable backends in errorsFanIn.
func renderErrorsFanIn(metrics []types.Metric, errs []error, nBackends int, ms *ZipperPrometheusMetrics) error {
	if len(metrics) == 0 {
		if rejection, ok := renderBadRequest(errs); ok {
			return rejection
		}
		nBackends = len(errs)
	}
	return errorsFanIn(errs, nBackends, ms)
}

func renderBadRequest(errs []error) (types.ErrRenderBadRequest, bool) {
	for _, err := range errs {
		var rejection types.ErrRenderBadRequest
		if errors.As(err, &rejection) {
			return rejection, true
		}
	}
	return "", false
}

// backendUnreachable recognizes transport failures before any HTTP response.
// Client.Do wraps these in url.Error. A timeout counts only when the dial
// failed. A timeout while writing a request or waiting for a response leaves
// the store's answer unknown.
func backendUnreachable(err error) bool {
	var transport *url.Error
	if !errors.As(err, &transport) || errors.Is(err, context.Canceled) {
		return false
	}
	var op *net.OpError
	if errors.As(transport, &op) && op.Op == "dial" {
		var timeout net.Error
		if errors.Is(op.Err, context.DeadlineExceeded) || (errors.As(op.Err, &timeout) && timeout.Timeout()) {
			return true
		}
	}
	if transport.Timeout() || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(transport, syscall.EINVAL) {
		// A blackhole route can reject connect with EINVAL. Only connection
		// setup means no backend answered; EINVAL during I/O stays a failure.
		if op != nil {
			return op.Op == "dial"
		}
		var call *os.SyscallError
		return errors.As(transport, &call) && call.Syscall == "connect"
	}
	return errors.Is(transport, syscall.ECONNREFUSED) ||
		errors.Is(transport, syscall.ECONNRESET) ||
		errors.Is(transport, syscall.EHOSTUNREACH) ||
		errors.Is(transport, syscall.ENETUNREACH)
}

func errorsFanIn(errs []error, nBackends int, ms *ZipperPrometheusMetrics) error {
	nErrs := len(errs)
	var counts = make(map[string]int)
	switch {
	case (nErrs == 0):
		return nil
	case (nErrs < nBackends):
		return nil
	case (nErrs > nBackends):
		return errors.New("got more errors than there are backends. Probably something is broken")
	default:
		// everything failed, nErrs == nBackends
		nNotFound, nUnreachable := 0, 0
		for _, e := range errs {
			counts[e.Error()] += 1
			var notFound types.ErrNotFound
			switch {
			case errors.As(e, &notFound):
				nNotFound++
			case backendUnreachable(e):
				nUnreachable++
			}
		}

		// An unreachable backend gave no answer. At least one real not-found
		// answer is required, and any remaining real error still fails the request.
		if nNotFound > 0 && nNotFound+nUnreachable == nErrs {
			if ms != nil {
				ms.UnreachableBackendsIgnored.Add(float64(nUnreachable))
			}
			return types.ErrNotFound(fmt.Sprintf(
				"all answering backends returned not found. %d not found, %d unreachable backends ignored",
				nNotFound, nUnreachable))
		}
		message := fmt.Sprintf("all backends failed with mixed errors: %+v", counts)
		return errors.New(message)
	}
}
