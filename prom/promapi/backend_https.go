package promapi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const defaultBackendResponseBytes = 512 << 20

var (
	errBackendRequest   = errors.New("HTTPS backend request failed")
	errBackendRedirect  = errors.New("HTTPS backend redirected the request")
	errBackendOversize  = errors.New("HTTPS backend response exceeds the byte limit")
	errBackendBody      = errors.New("HTTPS backend response could not be read")
	errBackendNotListed = errors.New("HTTPS backend origin is outside its configured group")
)

// HTTPSBackendOptions configures the transport shared by a group of HTTPS readers.
type HTTPSBackendOptions struct {
	CAFile           string `mapstructure:"ca_file"`
	CertFile         string `mapstructure:"cert_file"`
	KeyFile          string `mapstructure:"key_file"`
	MaxResponseBytes int64  `mapstructure:"max_response_bytes"`
}

// HTTPSBackendGroup connects only to its configured origins.
type HTTPSBackendGroup struct {
	addresses []string
	client    *http.Client
}

// NewHTTPSBackendGroup builds a TLS-verifying client for explicit HTTPS origins.
// A CA file, when set, replaces the system trust roots for this group.
func NewHTTPSBackendGroup(addresses []string, options HTTPSBackendOptions) (*HTTPSBackendGroup, error) {
	if len(addresses) == 0 {
		return nil, errors.New("backends must list at least one HTTPS origin")
	}
	canonical := make([]string, 0, len(addresses))
	hosts := make(map[string]struct{}, len(addresses))
	for _, address := range addresses {
		host, err := httpsBackendHost(address)
		if err != nil {
			return nil, err
		}
		if _, exists := hosts[host]; exists {
			return nil, errors.New("duplicate HTTPS backend origin")
		}
		hosts[host] = struct{}{}
		canonical = append(canonical, "https://"+host)
	}
	if options.MaxResponseBytes < 0 {
		return nil, errors.New("max_response_bytes must be positive when set")
	}
	if options.MaxResponseBytes == 0 {
		options.MaxResponseBytes = defaultBackendResponseBytes
	}
	tlsConfig, err := options.tlsConfig()
	if err != nil {
		return nil, err
	}
	wire := &http.Transport{
		DialContext:            (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           100,
		MaxIdleConnsPerHost:    10,
		IdleConnTimeout:        90 * time.Second,
		TLSHandshakeTimeout:    10 * time.Second,
		MaxResponseHeaderBytes: 1 << 20,
		TLSClientConfig:        tlsConfig,
	}
	return &HTTPSBackendGroup{
		addresses: canonical,
		client: &http.Client{
			Transport:     &httpsBackendTransport{Transport: wire, hosts: hosts, maxBytes: options.MaxResponseBytes},
			CheckRedirect: rejectBackendRedirect,
		},
	}, nil
}

func (g *HTTPSBackendGroup) Backends() []string { return append([]string(nil), g.addresses...) }

func (g *HTTPSBackendGroup) PrometheusHTTPClient() *http.Client { return g.client }

func (g *HTTPSBackendGroup) CloseIdleConnections() { g.client.CloseIdleConnections() }

func httpsBackendHost(address string) (string, error) {
	invalid := errors.New("backend must be an HTTPS origin without credentials, path, query or fragment")
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.Opaque != "" || u.User != nil || u.Hostname() == "" ||
		u.Path != "" && u.Path != "/" || u.RawPath != "" || u.ForceQuery || u.RawQuery != "" ||
		strings.Contains(address, "#") || strings.HasSuffix(u.Host, ":") {
		return "", invalid
	}
	host := strings.ToLower(u.Hostname())
	if strings.Contains(host, ":") {
		ip, err := netip.ParseAddr(host)
		if err != nil || ip.Zone() != "" {
			return "", invalid
		}
		host = ip.String()
	}
	port := u.Port()
	if port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return "", invalid
		}
		if n != 443 {
			return net.JoinHostPort(host, strconv.FormatUint(n, 10)), nil
		}
	}
	if strings.Contains(host, ":") {
		return "[" + host + "]", nil
	}
	return host, nil
}

func (o HTTPSBackendOptions) tlsConfig() (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if o.CAFile != "" {
		ca, err := os.ReadFile(o.CAFile)
		if err != nil {
			return nil, errors.New("cannot read backend ca_file")
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(ca) {
			return nil, errors.New("backend ca_file contains no PEM certificates")
		}
	}
	if (o.CertFile == "") != (o.KeyFile == "") {
		return nil, errors.New("backend cert_file and key_file must be set together")
	}
	if o.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(o.CertFile, o.KeyFile)
		if err != nil {
			return nil, errors.New("cannot load backend client certificate and key")
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

type httpsBackendTransport struct {
	*http.Transport
	hosts    map[string]struct{}
	maxBytes int64
}

func (t *httpsBackendTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	_, listed := t.hosts[req.URL.Host]
	if !listed || req.URL.Scheme != "https" || req.URL.User != nil || req.URL.Opaque != "" ||
		(req.Host != "" && req.Host != req.URL.Host) {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, errBackendNotListed
	}
	resp, err := t.Transport.RoundTrip(req)
	if err != nil {
		if ctxErr := req.Context().Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, errBackendRequest
	}
	switch {
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		resp.Body.Close()
		return nil, errBackendRedirect
	case resp.ContentLength > t.maxBytes:
		// Prepared Select callers can inspect the snapshot and reject a
		// known oversized body before decoding, including identity replies.
		if prepared, _ := req.Context().Value(preparedSelectKey{}).(bool); !prepared ||
			resp.StatusCode != http.StatusOK || preparedSelectSize(resp.Header) <= t.maxBytes {
			resp.Body.Close()
			return nil, errBackendOversize
		}
	}
	resp.Body = &boundedBackendBody{ReadCloser: resp.Body, ctx: req.Context(), remaining: t.maxBytes}
	return resp, nil
}

// Only a single valid size from a prepared Select can trigger recovery.
const selectDecodedBytesHeader = "X-Prom-Select-Decoded-Bytes"

type preparedSelectKey struct{}

func preparedSelectSize(header http.Header) int64 {
	if values := header.Values(selectDecodedBytesHeader); len(values) == 1 {
		size, err := strconv.ParseUint(values[0], 10, 63)
		if err == nil {
			return int64(size)
		}
	}
	return 0
}

type boundedBackendBody struct {
	io.ReadCloser
	ctx       context.Context
	remaining int64
}

func (b *boundedBackendBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.remaining == 0 {
		var extra [1]byte
		n, err := b.ReadCloser.Read(extra[:])
		if n != 0 {
			return 0, errBackendOversize
		}
		return 0, b.safeError(err)
	}
	n, err := b.ReadCloser.Read(p[:min(int64(len(p)), b.remaining)])
	b.remaining -= int64(n)
	return n, b.safeError(err)
}

func (b *boundedBackendBody) safeError(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	if ctxErr := b.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return errBackendBody
}
