package promapi

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
)

func writeBackendPEM(t *testing.T, name, kind string, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func backendTestCA(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	return writeBackendPEM(t, "roots.pem", "CERTIFICATE", srv.Certificate().Raw)
}

func newTestHTTPSGroup(t *testing.T, addresses []string, options HTTPSBackendOptions) *HTTPSBackendGroup {
	t.Helper()
	group, err := NewHTTPSBackendGroup(addresses, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(group.CloseIdleConnections)
	return group
}

func newHTTPSFixtureAPI(t *testing.T, srv *httptest.Server, options HTTPSBackendOptions, split time.Duration, frontend FrontendOptions) *API {
	t.Helper()
	if options.CAFile == "" {
		options.CAFile = backendTestCA(t, srv)
	}
	group := newTestHTTPSGroup(t, []string{srv.URL}, options)
	a, err := NewWithFrontendOptions(group.Backends(), []string{"demo"}, []BackendGroup{group}, split, DiscoveryOptions{}, QueryLimits{}, frontend)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestHTTPSBackendGroupRejectsInvalidOrigins(t *testing.T) {
	for _, address := range []string{
		"http://example.invalid", "https:", "https://:443", "https://example.invalid:0", "https://example.invalid:65536",
		"https://example.invalid:", "https://example.invalid/path", "https://example.invalid/?",
		"https://example.invalid/#", "https://secret:secret@example.invalid", "https://example.invalid?secret",
		"https://example.invalid/%2f", "https://bad%20secret.invalid",
	} {
		group, err := NewHTTPSBackendGroup([]string{address}, HTTPSBackendOptions{})
		if err == nil || group != nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("unexpected result for invalid address %q: group=%v error=%v", address, group, err)
		}
	}
	_, err := NewHTTPSBackendGroup([]string{"https://EXAMPLE.INVALID/", "https://example.invalid:443"}, HTTPSBackendOptions{})
	if err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("canonical duplicate: %v", err)
	}
	for _, cfg := range []HTTPSBackendOptions{
		{CAFile: filepath.Join(t.TempDir(), "secret-ca")},
		{CertFile: "secret-cert"},
		{CertFile: "secret-cert", KeyFile: "secret-key"},
		{MaxResponseBytes: -1},
	} {
		_, err := NewHTTPSBackendGroup([]string{"https://example.invalid"}, cfg)
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("invalid options should fail with a redacted error: %v", err)
		}
	}
}

func TestHTTPSBackendAllowlistAndRedirect(t *testing.T) {
	var sourceCalls, destinationCalls atomic.Int32
	destination := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		destinationCalls.Add(1)
	}))
	t.Cleanup(destination.Close)
	source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sourceCalls.Add(1)
		if r.Header.Get(TenantHeader) != "demo" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("backend request contained unexpected credentials")
		}
		w.Header().Set("Location", destination.URL+"/secret-location")
		w.WriteHeader(http.StatusTemporaryRedirect)
		_, _ = io.WriteString(w, "secret-body")
	}))
	t.Cleanup(source.Close)
	a := newHTTPSFixtureAPI(t, source, HTTPSBackendOptions{}, 0, FrontendOptions{})
	group := newTestHTTPSGroup(t, []string{source.URL}, HTTPSBackendOptions{CAFile: backendTestCA(t, source)})
	if _, err := New([]string{destination.URL + "/secret-selection"}, []string{"demo"}, []BackendGroup{group}); err == nil || strings.Contains(err.Error(), "secret-selection") {
		t.Fatalf("unexpected unlisted backend error: %v", err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, destination.URL+"/secret-request", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := group.PrometheusHTTPClient().Transport.RoundTrip(req); !errors.Is(err, errBackendNotListed) {
		t.Fatalf("unexpected unlisted origin error: %v", err)
	}

	mux := http.NewServeMux()
	a.RegisterQueries(mux, "")
	for _, prefix := range []string{"", "/prometheus"} {
		for _, tc := range []struct {
			tenant string
			code   int
		}{{"other", http.StatusUnauthorized}, {"demo", http.StatusInternalServerError}} {
			r := httptest.NewRequest(http.MethodGet, prefix+"/api/v1/query?query=metric&time=1", nil)
			r.Header.Set(TenantHeader, tc.tenant)
			r.Header.Set("Authorization", "Bearer secret-bearer")
			r.Header.Set("Cookie", "session=secret-cookie")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != tc.code || strings.Contains(w.Body.String(), "secret") ||
				strings.Contains(w.Body.String(), source.URL) || strings.Contains(w.Body.String(), destination.URL) ||
				(tc.tenant == "demo" && !strings.Contains(w.Body.String(), errBackendRedirect.Error())) {
				t.Fatalf("tenant %s: %d %s", tc.tenant, w.Code, w.Body)
			}
		}
	}
	if sourceCalls.Load() != 2 || destinationCalls.Load() != 0 {
		t.Fatalf("requests to source=%d destination=%d", sourceCalls.Load(), destinationCalls.Load())
	}
}

func TestHTTPSBackendTrust(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", promwire.ContentType)
		_, _ = w.Write([]byte{8, 1}) // Valid, empty Select response.
	}))
	t.Cleanup(srv.Close)
	ca := backendTestCA(t, srv)
	for _, tc := range []struct {
		name, address, ca string
		want              bool
	}{
		{"unknown CA", srv.URL, "", false},
		{"wrong name", "https://private-name.invalid", ca, false},
		{"trusted", srv.URL, ca, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := newTestHTTPSGroup(t, []string{tc.address}, HTTPSBackendOptions{CAFile: tc.ca})
			// Keep every attempt on loopback, including the intentional hostname mismatch.
			wire := group.client.Transport.(*httpsBackendTransport).Transport
			wire.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
			}
			a, err := New(group.Backends(), []string{"demo"}, []BackendGroup{group})
			if err != nil {
				t.Fatal(err)
			}
			w := request(a, http.MethodGet, map[string]string{"query": "metric", "time": "1"}, "demo")
			if tc.want && w.Code != http.StatusOK ||
				!tc.want && (w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), errBackendRequest.Error())) ||
				strings.Contains(w.Body.String(), tc.address) {
				t.Fatalf("query returned %d %s", w.Code, w.Body)
			}
		})
	}
	if calls.Load() != 1 {
		t.Fatalf("the backend received %d HTTP requests", calls.Load())
	}
}

func TestHTTPSBackendClientCertificate(t *testing.T) {
	now := time.Now()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-frontend"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	rawCert, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	rawKey, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := x509.ParseCertificate(rawCert)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(identity)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.VerifiedChains) == 0 || !r.TLS.VerifiedChains[0][0].Equal(identity) {
			t.Error("backend did not verify the configured client certificate")
		}
		w.Header().Set("Content-Type", promwire.ContentType)
		_, _ = w.Write([]byte{8, 1})
	}))
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	a := newHTTPSFixtureAPI(t, srv, HTTPSBackendOptions{
		CertFile: writeBackendPEM(t, "cert.pem", "CERTIFICATE", rawCert),
		KeyFile:  writeBackendPEM(t, "key.pem", "EC PRIVATE KEY", rawKey),
	}, 0, FrontendOptions{})
	w := request(a, http.MethodGet, map[string]string{"query": "metric", "time": "1"}, "demo")
	if w.Code != http.StatusOK {
		t.Fatalf("mTLS query returned %d %s", w.Code, w.Body)
	}
}

func TestHTTPSBackendResponseBound(t *testing.T) {
	data := mustHex(t, scalarResponseHex)
	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	_, _ = zw.Write(data)
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"length", "chunked", "gzip"} {
		t.Run(mode, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", promwire.ContentType)
				switch mode {
				case "length":
					w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				case "chunked":
					_ = http.NewResponseController(w).Flush()
				case "gzip":
					w.Header().Set("Content-Encoding", "gzip")
					_, _ = w.Write(compressed.Bytes())
					return
				}
				_, _ = w.Write(data)
			}))
			t.Cleanup(srv.Close)
			ca := backendTestCA(t, srv)
			for _, limit := range []int{len(data) - 1, len(data)} {
				a := newHTTPSFixtureAPI(t, srv, HTTPSBackendOptions{CAFile: ca, MaxResponseBytes: int64(limit)}, 0, FrontendOptions{})
				w := request(a, http.MethodGet, map[string]string{"query": "demo_temperature_celsius", "time": "1000.12"}, "demo")
				if limit == len(data) && w.Code != http.StatusOK ||
					limit < len(data) && (w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), errBackendOversize.Error())) {
					t.Fatalf("limit %d for %d bytes: %d %s", limit, len(data), w.Code, w.Body)
				}
			}
		})
	}
}
