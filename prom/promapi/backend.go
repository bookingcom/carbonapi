package promapi

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/promql"
)

type backend struct {
	url           string
	client        *http.Client
	capabilities  *atomic.Uint32
	rangeKey      *atomic.Pointer[[ed25519.PublicKeySize]byte]
	cacheIndex    int
	kind          string
	selectMetrics *selectMetrics
}

func newBackend(address string, client *http.Client, cacheIndex int) backend {
	return backend{
		url: strings.TrimRight(address, "/"), client: client, cacheIndex: cacheIndex, kind: "http",
		capabilities: new(atomic.Uint32), rangeKey: new(atomic.Pointer[[ed25519.PublicKeySize]byte]),
	}
}

func (b backend) selectSeries(ctx context.Context, req promwire.SelectRequest, visit func(promwire.Series) error) error {
	return b.readSelectWithCapabilities(ctx, selectPath, req, selectDecoder(req, visit), selectRangeCapabilities, 0, nil)
}

// Only query consumers that can iterate owned floats opt in to this body.
type selectFloatRows interface {
	ReadSelectFloatRows(func(SelectRow) error) error
}

func selectQueryDecoder(req promwire.SelectRequest, visit func(promwire.Series) error, localFloats bool) func(io.Reader) error {
	decode := selectDecoder(req, visit)
	if !localFloats {
		return decode
	}
	return func(body io.Reader) error {
		if rows, ok := body.(selectFloatRows); ok {
			return rows.ReadSelectFloatRows(visit)
		}
		return decode(body)
	}
}

func selectDecoder(req promwire.SelectRequest, visit func(promwire.Series) error) func(io.Reader) error {
	return func(body io.Reader) error {
		if rows, ok := body.(SelectRows); ok {
			return rows.ReadSelectRows(visit)
		}
		if req.AcceptXOR {
			return promwire.ReadChunkSelectResponse(body, visit)
		}
		return promwire.ReadSelectResponse(body, visit)
	}
}

const (
	selectChunkBytesHeader    = "X-Prom-Select-Chunk-Bytes"
	selectXORSourceSeriesMode = "xor-source-series"
)

func (b backend) selectWithChunkBytes(ctx context.Context, req promwire.SelectRequest, remaining *int64, visit func(promwire.Series) error) error {
	return b.readSelectWithCapabilities(ctx, selectPath, req, selectDecoder(req, visit), 0, 0, func(header http.Header) error {
		return chargeSelectChunkBytes(header, req.MaxChunkBytes, remaining)
	})
}

func chargeSelectChunkBytes(header http.Header, limit int64, remaining *int64) error {
	if limit == 0 {
		return nil
	}
	values := header.Values(selectChunkBytesHeader)
	if len(values) != 1 {
		return errors.New("select backend did not confirm source chunk byte accounting")
	}
	n, err := strconv.ParseInt(values[0], 10, 64)
	if err != nil || n < 0 {
		return errors.New("invalid select source chunk byte count")
	}
	if n > *remaining {
		return fetchedChunkBytesLimitError{limit: limit}
	}
	*remaining -= n
	return nil
}

const selectCapabilitiesHeader = "X-Prom-Select-Capabilities"

type selectCapabilities uint32

const (
	selectAlignedBounds selectCapabilities = 1 << iota
	selectSourceSeries
	selectRangePushdown
	selectRangeGroups
	selectRangeRateInfo

	selectRangeCapabilities = selectRangePushdown | selectRangeGroups | selectRangeRateInfo
	selectAllCapabilities   = selectAlignedBounds | selectSourceSeries | selectRangeCapabilities
)

var errSelectCapabilityDeclined = errors.New("select backend did not confirm the requested capabilities")

func advertisedSelectCapabilities(header http.Header) selectCapabilities {
	var caps selectCapabilities
	for _, field := range header.Values(selectCapabilitiesHeader) {
		for token := range strings.SplitSeq(field, ",") {
			switch strings.TrimSpace(token) {
			case "aligned-bounds":
				caps |= selectAlignedBounds
			case "source-series":
				caps |= selectSourceSeries
			case "range-pushdown":
				caps |= selectRangePushdown
			case "range-groups":
				caps |= selectRangeGroups
			case "range-rate-info":
				caps |= selectRangeRateInfo
			}
		}
	}
	return caps
}

func (b backend) selectCapabilities() selectCapabilities {
	if b.capabilities == nil {
		return 0
	}
	return selectCapabilities(b.capabilities.Load())
}

func (b backend) learnSelectCapabilities(advertised, mask selectCapabilities) {
	if mask == selectAllCapabilities {
		b.capabilities.Store(uint32(advertised))
		return
	}
	for old := b.capabilities.Load(); ; old = b.capabilities.Load() {
		next := old&^uint32(mask) | uint32(advertised&mask)
		if old == next || b.capabilities.CompareAndSwap(old, next) {
			return
		}
	}
}

// Learn capabilities from ordinary select responses. A rolling downgrade or a
// mixed upstream can decline the enhanced request before any series is consumed.
func (b backend) applySelectCapabilities(legacy promwire.SelectRequest, alignedStart int64) (promwire.SelectRequest, selectCapabilities) {
	req := legacy
	caps := b.selectCapabilities()
	var required selectCapabilities
	if caps&selectAlignedBounds != 0 && alignedStart > legacy.Start {
		req.Start = alignedStart
		required |= selectAlignedBounds
	}
	if caps&selectSourceSeries != 0 {
		req.KeepSourceSeries = true
		required |= selectSourceSeries
	}
	return req, required
}

func (b backend) selectWithDemand(ctx context.Context, legacy promwire.SelectRequest, alignedStart int64, declinedRange selectCapabilities, visit func(promwire.Series, bool) error, localFloats bool) error {
	read := func(req promwire.SelectRequest, required selectCapabilities) error {
		req.AcceptXORSourceSeries = req.AcceptXOR && req.KeepSourceSeries
		req.AcceptXOR = req.AcceptXOR && !req.KeepSourceSeries
		var keepSourceSeries bool
		decodeReq := req
		decode := func(body io.Reader) error {
			return selectQueryDecoder(decodeReq, func(series promwire.Series) error {
				return visit(series, keepSourceSeries)
			}, localFloats)(body)
		}
		learn := selectAllCapabilities &^ declinedRange
		if legacy.KeepSourceSeries {
			// Instant aggregation can observe sample-less inputs on the
			// first fetch. The echo confirms this request, not future ones.
			learn &^= selectSourceSeries
			required &^= selectSourceSeries
		}
		return b.readSelectWithCapabilities(ctx, selectPath, req, decode, learn, required, func(header http.Header) error {
			keepSourceSeries = req.KeepSourceSeries && advertisedSelectCapabilities(header)&selectSourceSeries != 0
			if req.AcceptXORSourceSeries {
				// Old peers ignore this offer and return the same sample body.
				decodeReq.AcceptXOR = keepSourceSeries &&
					header.Get(prom.SelectChunksHeader) == selectXORSourceSeriesMode
			}
			return nil
		})
	}
	if declinedRange != 0 {
		// Use raw bounds and leave the range capability unchanged by
		// this fallback response.
		return read(legacy, 0)
	}
	req, required := b.applySelectCapabilities(legacy, alignedStart)
	if err := read(req, required); !errors.Is(err, errSelectCapabilityDeclined) {
		return err
	}
	return read(legacy, 0)
}

// Only an in-process response body can carry a typed history failure.
type selectHistoryError struct{ cause error }

func (e selectHistoryError) Error() string { return e.cause.Error() }

type selectHistoryErrorResponse interface {
	SelectHistoryError() error
}

func historySelectFailure(err error) (selectHistoryError, bool) {
	var failure selectHistoryError
	if errors.As(err, &failure) {
		return failure, true
	}
	// The engine's storage wrapper has no Unwrap method.
	var storageErr promql.ErrStorage
	if errors.As(err, &storageErr) && errors.As(storageErr.Err, &failure) {
		return failure, true
	}
	return selectHistoryError{}, false
}

type selectHTTPError struct {
	code    int
	path    string
	message string
}

func (e *selectHTTPError) Error() string {
	return fmt.Sprintf("select backend returned HTTP %d", e.code)
}

func (b backend) readSelect(ctx context.Context, path string, req promwire.SelectRequest, read func(io.Reader) error) error {
	return b.readSelectWithCapabilities(ctx, path, req, read, 0, 0, nil)
}

func (b backend) readSelectWithCapabilities(ctx context.Context, path string, req promwire.SelectRequest, read func(io.Reader) error, learn, required selectCapabilities, inspect func(http.Header) error) error {
	err := b.readSelectResponse(ctx, path, req, read, learn, required, inspect)
	if b.selectMetrics != nil && path == selectPath {
		b.selectMetrics.observe(err)
	}
	return err
}

func (b backend) readSelectResponse(ctx context.Context, path string, req promwire.SelectRequest, read func(io.Reader) error, learn, required selectCapabilities, inspect func(http.Header) error) (readErr error) {
	body := promwire.EncodeSelectRequest(req)
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, b.url+"/prom/v1/"+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	r.Header.Set("Content-Type", promwire.ContentType)
	r.Header.Set(TenantHeader, req.Tenant)
	if req.MaxChunkBytes > 0 {
		r.Header.Set(selectChunkBytesHeader, strconv.FormatInt(req.MaxChunkBytes, 10))
	}
	if req.KeepSourceSeries {
		r.Header.Set("X-Prom-Select-Metadata", "chunks")
	}
	if req.SampleRemoteRead {
		r.Header.Set("X-Prom-Select-Remote-Read", "1")
	}
	if req.MimirQueryEngine {
		r.Header.Set("X-Prom-Select-Query-Engine", "mimir")
	}
	if b.kind == "in_process" && req.AcceptHistory {
		r.Header.Set(prom.SelectSamplesHeader, prom.SelectHistoryChunksMode)
	}
	if req.AcceptSourceChunks {
		r.Header.Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
	} else if req.AcceptXORSourceSeries {
		r.Header.Set(prom.SelectChunksHeader, selectXORSourceSeriesMode)
	} else if req.AcceptXOR {
		r.Header.Set(prom.SelectChunksHeader, "xor")
	}
	if req.Range.Function != "" {
		r.Header.Set(selectAggregateHeader, selectRangeMode)
	} else if req.Aggregate.Op != promwire.AggregateNone {
		r.Header.Set(selectAggregateHeader, "2")
	}
	// Let the transport retry a stale reused connection before it receives a
	// response. A nil header value marks the read as idempotent on this side.
	r.Header["Idempotency-Key"] = nil
	reads, _ := ctx.Value(cacheReadContextKey{}).(*cacheReadCollector)
	var version string
	if reads != nil && path == selectPath {
		versioned := req.End <= reads.through
		if versioned {
			r.Header.Set(cacheReadHeader, reads.mode)
		}
		defer func() {
			if readErr != nil {
				version = ""
			}
			reads.record(b.cacheIndex, req, version)
		}()
	}
	resp, err := b.do(r)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusInternalServerError {
		if typed, ok := resp.Body.(selectHistoryErrorResponse); ok {
			return selectHistoryError{cause: typed.SelectHistoryError()}
		}
	}
	var advertised selectCapabilities
	if learn != 0 && b.capabilities != nil {
		advertised = advertisedSelectCapabilities(resp.Header)
		if advertised&required != required {
			b.learnSelectCapabilities(advertised, learn)
			return errSelectCapabilityDeclined
		}
	}
	if resp.StatusCode != http.StatusOK {
		// Keep the diagnostic bounded and accept only recognized query-limit
		// responses from Select. Backend error pages stay private.
		query := path == selectPath
		limitStatus := resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnprocessableEntity
		if query && limitStatus {
			if typed, ok := resp.Body.(selectLimitResponse); ok {
				reason, limit := typed.SelectLimit()
				if err := storeFetchLimit(reason, limit, req.MaxChunkBytes, resp.Header); err != nil {
					return err
				}
			}
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4097))
		var message string
		if readErr == nil && len(body) <= 4096 {
			message = strings.TrimSuffix(string(body), "\n")
		}
		if limitStatus && path == labelNamesPath && backendSeriesLimit(message) > 0 {
			if blocks := resp.Header.Get("X-Prom-Label-Limit-Blocks"); blocks != "" {
				return labelConsistencyError(blocks)
			}
		}
		if query {
			if limitStatus {
				reason, limit := parseStoreFetchLimit(message)
				if err := storeFetchLimit(reason, limit, req.MaxChunkBytes, resp.Header); err != nil {
					return err
				}
			}
			if message != backendQueryTimeout {
				message = ""
			}
		}
		return &selectHTTPError{code: resp.StatusCode, path: path, message: message}
	}
	contentType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || contentType != promwire.ContentType {
		return errors.New("unexpected select response content type")
	}
	if learn != 0 && b.capabilities != nil {
		if learn&selectRangeRateInfo != 0 && advertised&selectRangeRateInfo != 0 {
			keys := resp.Header.Values(selectRangePublicKeyHeader)
			var key [ed25519.PublicKeySize]byte
			if b.rangeKey == nil || len(keys) != 1 || len(keys[0]) != hex.EncodedLen(len(key)) {
				advertised &^= selectRangeRateInfo
			} else if _, err := hex.Decode(key[:], []byte(keys[0])); err != nil {
				advertised &^= selectRangeRateInfo
			} else {
				b.rangeKey.Store(&key)
			}
		}
		b.learnSelectCapabilities(advertised, learn)
	}
	if inspect != nil {
		if err := inspect(resp.Header); err != nil {
			return err
		}
	}
	if r.Header.Get(cacheReadHeader) != "" {
		if versions := resp.Header.Values(cacheVersionHeader); len(versions) == 1 {
			version = versions[0]
		}
	}
	return read(resp.Body)
}
