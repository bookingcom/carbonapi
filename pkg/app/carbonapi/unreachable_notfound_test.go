package carbonapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"syscall"
	"testing"

	"github.com/bookingcom/carbonapi/pkg/backend"
	bnet "github.com/bookingcom/carbonapi/pkg/backend/net"
	"github.com/bookingcom/carbonapi/pkg/carbonapipb"
	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/types"
	dto "github.com/prometheus/client_model/go"
	"go.uber.org/zap"
)

func TestUnreachableNotFoundFanIn(t *testing.T) {
	transport := func(op string, err error) error {
		return fmt.Errorf("backend: %w", &url.Error{Op: "Get", URL: "http://backend.invalid/render", Err: &net.OpError{Op: op, Net: "tcp", Err: os.NewSyscallError(op, err)}})
	}
	for _, tc := range []struct {
		name     string
		err      error
		notFound bool
	}{
		{"refused", transport("dial", syscall.ECONNREFUSED), true},
		{"reset_before_response", transport("read", syscall.ECONNRESET), true},
		{"host_unreachable", transport("dial", syscall.EHOSTUNREACH), true},
		{"network_unreachable", transport("dial", syscall.ENETUNREACH), true},
		{"dial_timeout", transport("dial", syscall.ETIMEDOUT), true},
		{"dial_deadline", transport("dial", context.DeadlineExceeded), true},
		{"wrapped_dial_timeout", transport("dial", fmt.Errorf("dial budget: %w", os.ErrDeadlineExceeded)), true},
		{"dial_canceled", transport("dial", context.Canceled), false},
		{"read_timeout", transport("read", syscall.ETIMEDOUT), false},
		{"write_timeout", transport("write", syscall.ETIMEDOUT), false},
		{"transport_deadline", &url.Error{Op: "Get", URL: "http://backend.invalid", Err: context.DeadlineExceeded}, false},
		{"invalid_dial_argument", transport("dial", syscall.EINVAL), true},
		{"invalid_connect_argument", &url.Error{Op: "Get", URL: "http://backend.invalid", Err: os.NewSyscallError("connect", syscall.EINVAL)}, true},
		{"invalid_read_argument", transport("read", syscall.EINVAL), false},
		{"invalid_write_argument", transport("write", syscall.EINVAL), false},
		{"invalid_read_with_connect_syscall", &url.Error{Op: "Get", URL: "http://backend.invalid", Err: &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("connect", syscall.EINVAL)}}, false},
		{"invalid_transport_argument", &url.Error{Op: "Get", URL: "http://backend.invalid", Err: syscall.EINVAL}, false},
		{"invalid_argument", syscall.EINVAL, false},
		{"deadline", context.DeadlineExceeded, false},
		{"canceled", context.Canceled, false},
		{"http_500", bnet.ErrHTTPCode(500), false},
		{"http_503", bnet.ErrHTTPCode(503), false},
		{"body_reset", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, false},
		{"eof", &url.Error{Op: "Get", URL: "http://backend.invalid", Err: io.EOF}, false},
		{"decode", errors.New("invalid response"), false},
		{"text_only", errors.New("connection refused"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := []error{types.ErrMetricsNotFound, tc.err, types.ErrMatchesNotFound}
			ms := NewZipperPrometheusMetrics(cfg.DefaultZipperConfig())
			err := errorsFanIn(errs, len(errs), ms)
			var nf types.ErrNotFound
			if err == nil || errors.As(err, &nf) != tc.notFound {
				t.Fatalf("got %v; want not found=%v", err, tc.notFound)
			}
			wantIgnored := 0.0
			if tc.notFound {
				wantIgnored = 1
			}
			metric := new(dto.Metric)
			if err := ms.UnreachableBackendsIgnored.Write(metric); err != nil {
				t.Fatal(err)
			}
			if got := metric.GetCounter().GetValue(); got != wantIgnored {
				t.Fatalf("ignored count %v, want %v", got, wantIgnored)
			}
			if err := errorsFanIn([]error{tc.err}, 1, ms); err == nil || errors.As(err, &nf) {
				t.Fatalf("no answer must remain an error: %v", err)
			}
			if !tc.notFound {
				mixed := append(append([]error{}, errs...), refusedAt("third.invalid"))
				err = errorsFanIn(mixed, len(mixed), ms)
				if err == nil || errors.As(err, &nf) {
					t.Fatalf("real error masked by refusal: %v", err)
				}
			}
		})
	}
}

func TestUnreachableNotFoundHandlers(t *testing.T) {
	// Exercise final fan-in without inheriting a retry window from app setup.
	backend.SetConnectRetry(backend.ConnectRetry{})
	t.Cleanup(func() { backend.SetConnectRetry(backend.ConnectRetry{}) })
	// Separate clusters leave a whole cluster unreachable, with no replica
	// recovery to hide the connection error before application fan-in.
	for _, failure := range []struct {
		name string
		err  error
	}{
		{"refused", syscall.ECONNREFUSED},
		{"invalid_dial_argument", syscall.EINVAL},
	} {
		for _, allUnreachable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/all_unreachable_%v", failure.name, allUnreachable), func(t *testing.T) {
				answer := error(types.ErrMetricsNotFound)
				if allUnreachable {
					answer = refusedAt("second.invalid")
				}
				app := partialRenderApp(t,
					&partialRenderBackend{path: "m.missing", cluster: "first", dc: "one", err: &url.Error{Op: "Get", URL: "http://first.invalid/render", Err: &net.OpError{Op: "dial", Net: "tcp", Err: failure.err}}},
					&partialRenderBackend{path: "m.missing", cluster: "second", dc: "two", err: answer})
				w := partialRenderRequest(app, "sum(transformNull(aliasByNode(m.missing, 1), 0))")
				want := http.StatusOK
				if allUnreachable {
					want = http.StatusInternalServerError
				}
				if w.Code != want || (!allUnreachable && w.Body.String() != "[]") {
					t.Fatalf("render: %d %s", w.Code, w.Body.String())
				}
				replies := sendGroupedRenderRequests(app, context.Background(), []string{"m.missing"}, 1, 2, &carbonapipb.AccessLogDetails{}, zap.NewNop())
				var nf types.ErrNotFound
				if replies[0].error == nil || errors.As(replies[0].error, &nf) == allUnreachable {
					t.Fatalf("grouped render: %v", replies[0].error)
				}
			})
		}
	}
	for _, handler := range []string{"find", "info", "expand"} {
		t.Run(handler, func(t *testing.T) {
			app := partialRenderAppOf(t,
				&lookupStore{addr: "first.invalid", cluster: "first", dc: "one", err: refusedAt("first.invalid")},
				&lookupStore{addr: "second.invalid", cluster: "second", dc: "two"})
			w := httptest.NewRecorder()
			path := "/metrics/" + handler + "?format=json&query=m.missing"
			if handler == "info" {
				path = "/info?format=json&target=m.missing"
			}
			req := httptest.NewRequest(http.MethodGet, path, nil)
			switch handler {
			case "find":
				app.findHandler(w, req, zap.NewNop())
			case "info":
				app.infoHandler(w, req, zap.NewNop())
			case "expand":
				app.expandHandler(w, req, zap.NewNop())
			}
			want := http.StatusOK
			if handler == "info" {
				want = http.StatusNotFound
			}
			if w.Code != want {
				t.Fatalf("HTTP %d, want %d: %s", w.Code, want, w.Body.String())
			}
		})
	}
}
